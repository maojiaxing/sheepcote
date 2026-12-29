"""Linux SC6 probe. Stage the private E2 test in a disposable, locked ewe tree."""
import argparse
from contextlib import contextmanager
import ctypes
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import tempfile
import tomllib


HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
TEST_MODULE = 'sheepcote::exec_v1::control::sc6'


def require(ok, message):
    if not ok:
        raise SystemExit(message)


def revision(repo):
    if not (repo / '.git').exists():
        return 'source-copy'

    def git(*args):
        return subprocess.check_output(['git', '-C', repo, *args], text=True).strip()
    return git('rev-parse', 'HEAD') + ('+dirty' if git('status', '--porcelain') else '')


def profile_for(pi, evidence):
    if not pi:
        node = shutil.which('node')
        require(node, 'fixture requires Node')
        return dict(binary=node, args=[str(REPO / 'crates/sheepcote-runtime/tests/fixtures/managed_acp.cjs')],
                    managed_execution=True, max_access='read_only', access_args={'read_only': ['--read-only']},
                    env={'FIXTURE_ROOT': str(evidence), 'FIXTURE_STAGE': 'sc6'})
    try:
        profile = tomllib.loads(pi.read_text())
    except (OSError, ValueError):
        raise SystemExit('Cannot load the operator-provided Pi profile') from None
    launcher = Path(profile.get('binary', ''))
    flags = profile.get('access_args', {}).get('read_only')
    require(profile.get('preset') == 'pi' and profile.get('managed_execution') is True
            and profile.get('max_access') == 'read_only' and launcher.is_absolute()
            and launcher.is_file() and os.access(launcher, os.X_OK)
            and isinstance(flags, list) and any(isinstance(f, str) and f.strip() for f in flags),
            'Pi requires an audited absolute launcher and explicit enforced read-only profile')
    profile.setdefault('env', {})['SC6_TRACE_DIR'] = str(evidence)
    return profile


@contextmanager
def audit_workspace(cwd):
    # The workspace starts empty. Any nested change requires a top-level mutation first.
    require(not any(cwd.iterdir()), 'audit requires an empty workspace')
    libc = ctypes.CDLL(None, use_errno=True)
    fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
    require(fd >= 0, 'inotify unavailable')
    try:
        # MODIFY, ATTRIB, CLOSE_WRITE, MOVE, CREATE, DELETE, DELETE_SELF, MOVE_SELF.
        require(libc.inotify_add_watch(fd, os.fsencode(cwd), 0x0fce) >= 0, 'workspace watch unavailable')
        # Prove transient writes are observable before handing off to the Worker.
        canary = cwd / '.audit-check'
        canary.touch(exist_ok=False)
        canary.unlink()
        require(os.read(fd, 65536), 'workspace audit self-check failed')
        yield
        try:
            os.read(fd, 65536)
        except BlockingIOError:
            return
        raise SystemExit('workspace mutated or audit lost events')
    finally:
        os.close(fd)


def check_evidence(root, pi, crash):
    evidence = root / 'evidence'
    trace = [json.loads(line) for line in (evidence / 'trace').read_text().splitlines()]
    prompts = [e for e in trace if e['kind'] == 'prompt']
    slots = ['A', 'B']
    require([p['slot'] for p in prompts] == slots, 'expected one backend prompt per run, in order')
    require(all(p['sid'] for p in prompts) and len({p['sid'] for p in prompts}) == (2 if crash else 1)
            and len({p['pid'] for p in prompts}) == len(slots), 'native session or launcher mismatch')
    if not pi:
        require(sum(e['kind'] == 'spawn' for e in trace) == len(slots), 'unexpected ACP launch')
        require(sum(e['kind'] == 'session/cancel' for e in trace) == (0 if crash else 1), 'unexpected ACP cancel')
    if crash:
        mcp = [e['pid'] for e in trace if e['kind'] == 'mcp_initialize']
        require(len(mcp) == 1 and mcp == [e['pid'] for e in trace if e['kind'] == 'orphan'],
                'missing or duplicated orphan MCP child')
    for p in prompts:
        require(type(p['pid']) is int and p['pid'] > 1, 'invalid process group')
        try:
            os.killpg(p['pid'], 0)
        except ProcessLookupError:
            continue
        raise SystemExit('ACP process group still alive')
    require(not any((root / 'cwd').iterdir()), 'unexpected workspace changes')
    if pi:
        backend, version = prompts[0]['backend'], prompts[0]['version']
        require(backend in ('pi-acp', 'tachikoma-acp') and isinstance(version, str) and version.strip()
                and all((p['backend'], p['version']) == (backend, version) for p in prompts),
                'missing or inconsistent Pi identity')
        require(json.loads((evidence / 'audit.json').read_text()) == {'writes': 0, 'complete': True},
                'missing or failed external workspace write audit')
    else:
        require(not (evidence / 'writes').exists(), 'fixture performed a write')
    print('prompts=A:1,B:1 writes=0 groups=gone native_session=' + ('new' if crash else 'same'), flush=True)


def run(ewe, pi, root):
    copy = root / 'ewe'
    copy.mkdir()
    for name in ('Cargo.toml', 'Cargo.lock', 'docs/designs/turn_execution_v1_cases.json'):
        (copy / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ewe / name, copy / name)
    for name in ('crates', 'src', '.agents/bots'):
        shutil.copytree(ewe / name, copy / name, copy_function=shutil.copy)
    digest = hashlib.sha256()
    for path in sorted(p for p in copy.rglob('*') if p.is_file()):
        digest.update(str(path.relative_to(copy)).encode() + b'\0')
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    print('ewe staged sha256=', digest.hexdigest(), flush=True)
    module = copy / 'crates/ewe-bridges/src/sheepcote/exec_v1/control'
    shutil.copy(HERE / 'sc6.rs', module / 'sc6.rs')
    with module.with_suffix('.rs').open('a') as f:
        f.write('\n#[cfg(test)] mod sc6;\n')

    print('mode=', 'operator-pi-probe' if pi else 'fixture', platform.system(), platform.release(), platform.machine(),
          'sheepcote=', revision(REPO), 'ewe=', revision(ewe), flush=True)
    target = Path(os.environ.get('CARGO_TARGET_DIR', REPO / 'target')).resolve()
    env = dict(os.environ, CARGO_TARGET_DIR=str(target))
    subprocess.run(['cargo', 'build', '--offline', '--locked', '-p', 'sheepcote', '--bin', 'sheepcote-runtime'],
                   env=env, cwd=REPO, check=True)
    worker = target / 'debug/sheepcote-runtime'
    with worker.open('rb') as f:
        print('worker sha256=', hashlib.file_digest(f, 'sha256').hexdigest(), flush=True)
    subprocess.run([worker, '--version'], check=True)
    for mode in (('pi',) if pi else ('cancel', 'complete', 'crash')):
        case = root / mode
        evidence = case / 'evidence'
        evidence.mkdir(parents=True)
        (case / 'cwd').mkdir()
        profile = profile_for(pi, evidence)
        if mode == 'crash':
            profile['allowed_session_mcp_names'] = ['probe']
        if mode == 'complete':
            profile['env']['FIXTURE_CANCEL_REASON'] = 'end_turn'
        (case / 'profile.json').write_text(json.dumps(profile))
        env.update(SC6_ROOT=str(case), SC6_WORKER=str(worker), SC6_MODE=mode)
        test = 'worker_crash' if mode == 'crash' else 'stop_then_continue'
        print('case=', mode, flush=True)
        with audit_workspace(case / 'cwd'):
            subprocess.run(['cargo', 'test', '--offline', '--locked', '-p', 'ewe-bridges', '--lib', '--',
                            '--exact', f'{TEST_MODULE}::{test}', '--nocapture'], env=env, cwd=copy, check=True)
            require((case / 'finished').exists(), 'SC6 did not run')
            try:
                check_evidence(case, pi, mode == 'crash')
            except (OSError, ValueError, TypeError, KeyError):
                raise SystemExit('Missing or invalid backend evidence') from None
        print('workspace audit: no mutations', flush=True)
    print('Pi probe only: review independent evidence before acceptance.' if pi else 'Fixture passed. Not Pi acceptance.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--ewe', type=Path, default=REPO.parent / 'ewe')
    parser.add_argument('--pi-profile', type=Path, help='operator only: audited Pi launcher profile (no fixture fallback)')
    args = parser.parse_args()
    require(platform.system() == 'Linux', 'SC6 probe requires Linux')
    require(all(shutil.which(tool, path='/usr/bin:/bin') for tool in ('unshare', 'mount', 'setpriv')),
            'SC6 requires util-linux in the system PATH')
    try:
        with tempfile.TemporaryDirectory(prefix='sc6-') as tmp:
            run(args.ewe.resolve(), args.pi_profile, Path(tmp).resolve())
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.returncode) from None
