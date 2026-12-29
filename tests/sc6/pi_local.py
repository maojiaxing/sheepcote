"""Operator-only Linux Worker → pi-tachikoma probe with a local streaming model."""
import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile
from threading import Thread

from run import REPO, audit_workspace, require


class Loopback(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass  # Never log prompts or HTTP headers.

    def do_POST(self):
        if (self.path != '/v1/chat/completions'
                or self.headers.get('Authorization') != 'Bearer ' + self.server.key):
            return self.send_error(403)
        size = int(self.headers.get('Content-Length', '0'))
        if not 0 < size <= 4 * 1024 * 1024:
            return self.send_error(400)
        messages = json.loads(self.rfile.read(size))['messages']
        text = next(m['content'] for m in reversed(messages) if m['role'] == 'user')
        if isinstance(text, list):
            text = ''.join(block.get('text', '') for block in text)
        slot = text if text in ('A', 'B') else '?'
        self.server.slots.append(slot)
        self.send_response(200)
        self.send_header('Content-Type', 'text/event-stream')
        self.end_headers()

        def chunk(delta, finish=None):
            frame = dict(id='local', object='chat.completion.chunk', created=1, model='test',
                         choices=[dict(index=0, delta=delta, finish_reason=finish)])
            self.wfile.write(f'data: {json.dumps(frame)}\n\n'.encode())

        chunk(dict(role='assistant', content='HOLD' if slot == 'A' else 'OK'))
        if slot == 'A':
            # Leave A in flight until the real ACP cancellation closes the stream.
            self.connection.settimeout(20)
            try:
                self.server.aborted = self.connection.recv(1) == b''
            except ConnectionResetError:
                self.server.aborted = True
            return
        chunk({}, 'stop')
        self.wfile.write(b'data: [DONE]\n\n')


def test_binary():
    result = subprocess.run(['cargo', 'test', '--offline', '--locked', '-p', 'sheepcote-runtime',
                             '--test', 'managed_acp', '--no-run', '--message-format=json-render-diagnostics'],
                            cwd=REPO, stdout=subprocess.PIPE, text=True, check=True)
    return next(m['executable'] for m in map(json.loads, result.stdout.splitlines())
                if m.get('executable') and m['target']['name'] == 'managed_acp')


def probe(root, package, pi, node, test):
    cwd, agent = root / 'cwd', root / 'agent'
    cwd.mkdir()
    agent.mkdir()
    with ThreadingHTTPServer(('127.0.0.1', 0), Loopback) as server:
        server.slots, server.aborted, server.key = [], False, secrets.token_hex(16)
        model = dict(baseUrl=f'http://127.0.0.1:{server.server_port}/v1', apiKey=server.key,
                     api='openai-completions', models=[dict(id='test', name='Local test', reasoning=False)])
        (agent / 'models.json').write_text(json.dumps({'providers': {'local': model}}))
        (agent / 'settings.json').write_text(json.dumps(dict(defaultProvider='local', defaultModel='test',
                                                            quietStartup=True, packages=[str(package)])))
        env = dict(PATH=f'{node.parent}:/usr/bin:/bin', HOME=str(root), TMPDIR=str(root),
                   SC6_PI_ROOT=str(root), PI_CODING_AGENT_DIR=str(agent), PI_ACP_PI_COMMAND=str(pi),
                   PI_OFFLINE='1', npm_config_offline='true')
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            with audit_workspace(cwd):
                subprocess.run([test, '--ignored', '--exact', 'real_pi_acp_stop_then_continue', '--nocapture'],
                               env=env, cwd=root, check=True, timeout=90)
                require((root / 'finished').is_file(), 'Pi test did not run')
        finally:
            server.shutdown()
        require(server.slots == ['A', 'B'] and server.aborted, 'unexpected model requests or A not aborted')
    sessions = json.loads((agent / 'acp/session-map.json').read_text())['sessions']
    require(len(sessions) == 1 and next(iter(sessions.values()))['cwd'] == str(cwd), 'native session changed')
    groups = [int(pid) for pid in (root / 'groups').read_text().splitlines()]
    require(len(groups) == len(set(groups)) == 2 and min(groups) > 1, 'expected two cold launches')
    for pid in groups:
        try:
            os.killpg(pid, 0)
        except ProcessLookupError:
            continue
        raise SystemExit('Pi process group still alive')
    print('Worker + pi-tachikoma: local model A:1 aborted, B:1 completed, same session, writes=0, groups=gone')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('package', type=Path, help='trusted local pi-tachikoma package directory')
    args = parser.parse_args()
    require(not os.getenv('PI_CODING_AGENT') and not os.getenv('PI_SESSION_ID'), 'Run outside Pi in a terminal')
    package = args.package.resolve()
    require((package / 'extensions/acp.ts').is_file() and (package / 'dist/acp/server.mjs').is_file()
            and json.loads((package / 'package.json').read_text())['name'] == 'pi-tachikoma', 'Invalid pi-tachikoma package')
    require(os.uname().sysname == 'Linux', 'This probe requires Linux')
    pi, node = shutil.which('pi'), shutil.which('node')
    require(pi and node, 'Pi and Node are required')
    with tempfile.TemporaryDirectory(prefix='sc6-pi-') as tmp:
        probe(Path(tmp).resolve(), package, Path(pi).absolute(), Path(node).absolute(), test_binary())
