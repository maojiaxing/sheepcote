//! Resolve on a blocking thread. All domains and both start paths must share one gate.
use serde::{Deserialize, Serialize};
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct WriteScope {
    roots: Vec<Root>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Root {
    dir: PathBuf,
    git: Option<Git>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Git {
    // Linked worktrees have distinct gitdirs even when they share a commondir.
    gitdir: PathBuf,
    common: PathBuf,
}

impl WriteScope {
    /// An empty root list conservatively covers all writes, including unknown recovery state.
    pub(crate) fn all() -> Self {
        Self { roots: Vec::new() }
    }

    pub(crate) fn resolve(cwd: &Path, extra_dirs: &[PathBuf]) -> io::Result<Self> {
        let cwd = canonical_dir(cwd)?;
        let mut roots = vec![Root {
            git: Git::discover(&cwd)?,
            dir: cwd.clone(),
        }];
        for extra in extra_dirs {
            let dir = canonical_dir(&cwd.join(extra))?;
            roots.push(Root {
                git: Git::discover(&dir)?,
                dir,
            });
        }
        Ok(Self { roots })
    }

    pub(crate) fn legacy(mut self) -> Self {
        // Legacy launchers do not isolate refs/objects across worktrees.
        for i in 0..self.roots.len() {
            if let Some(git) = &self.roots[i].git {
                self.roots.push(Root {
                    dir: git.common.clone(),
                    git: None,
                });
            }
        }
        self
    }

    fn overlaps(&self, other: &Self) -> bool {
        self.roots.is_empty()
            || other.roots.is_empty()
            || self.roots.iter().any(|a| {
                other.roots.iter().any(|b| {
                    a.dir.starts_with(&b.dir)
                        || b.dir.starts_with(&a.dir)
                        || a.touches_git(b)
                        || b.touches_git(a)
                })
            })
    }
}

impl Root {
    fn touches_git(&self, other: &Self) -> bool {
        let Some(git) = &other.git else {
            return false;
        };
        if self.dir.starts_with(&git.gitdir) || self.dir.starts_with(&git.common) {
            return true;
        }
        if let Some(own) = &self.git {
            if own.gitdir == git.gitdir {
                return true;
            }
            // The main checkout encloses .git, but ordinary checkout writes don't claim it.
            if own.common == git.common {
                return false;
            }
        }
        git.gitdir.starts_with(&self.dir) || git.common.starts_with(&self.dir)
    }
}

impl Git {
    fn discover(dir: &Path) -> io::Result<Option<Self>> {
        for root in dir.ancestors() {
            let marker = root.join(".git");
            let Some(meta) = marker_metadata(&marker)? else {
                continue;
            };
            let gitdir = if meta.is_dir() {
                canonical_dir(&marker)?
            } else {
                read_pointer(&marker, meta, "gitdir: ")?
            };
            let pointer = gitdir.join("commondir");
            let common = match marker_metadata(&pointer)? {
                Some(meta) => read_pointer(&pointer, meta, "")?,
                None => gitdir.clone(),
            };
            return Ok(Some(Self { gitdir, common }));
        }
        Ok(None)
    }
}

fn canonical_dir(path: &Path) -> io::Result<PathBuf> {
    let dir = path.canonicalize()?;
    if !dir.metadata()?.is_dir() {
        return Err(io::ErrorKind::NotADirectory.into());
    }
    Ok(dir)
}

// Only a missing marker means "not a repository". Broken symlinks must fail closed.
fn marker_metadata(path: &Path) -> io::Result<Option<fs::Metadata>> {
    match path.symlink_metadata() {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Ok(meta) if meta.is_symlink() => path.metadata().map(Some),
        result => result.map(Some),
    }
}

fn read_pointer(path: &Path, meta: fs::Metadata, prefix: &str) -> io::Result<PathBuf> {
    const LIMIT: u64 = 64 * 1024;
    if !meta.is_file() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut text = String::new();
    fs::File::open(path)?
        .take(LIMIT + 1)
        .read_to_string(&mut text)?;
    let target = text
        .trim_end_matches(['\r', '\n'])
        .strip_prefix(prefix)
        .filter(|s| text.len() <= LIMIT as usize && !s.is_empty() && !s.contains(['\r', '\n']))
        .ok_or(io::ErrorKind::InvalidData)?;
    canonical_dir(&path.with_file_name(target))
}

#[derive(Clone, Default)]
pub(crate) struct WorkspaceGate(Arc<Mutex<Vec<Arc<Lease>>>>);

struct Lease {
    scope: WriteScope,
    quarantined: AtomicBool,
}

/// The last external owner releases a confirmed claim without taking the gate lock.
#[must_use]
#[derive(Clone)]
pub(crate) struct WorkspaceClaim {
    lease: Arc<Lease>,
}

impl WorkspaceClaim {
    pub(crate) fn scope(&self) -> &WriteScope {
        &self.lease.scope
    }

    // Only the gate and this owner may remain before transferring or spawning a writer.
    pub(crate) fn exclusive(&self) -> bool {
        Arc::strong_count(&self.lease) == 2 && !self.lease.quarantined.load(Ordering::Acquire)
    }

    pub(crate) fn quarantine(&self) {
        self.lease.quarantined.store(true, Ordering::Release);
    }
}

impl WorkspaceGate {
    pub(crate) fn shared() -> Self {
        static GATE: std::sync::OnceLock<WorkspaceGate> = std::sync::OnceLock::new();
        GATE.get_or_init(Self::default).clone()
    }

    pub(crate) fn try_claim(&self, scope: WriteScope) -> Option<WorkspaceClaim> {
        let mut active = self.0.lock().unwrap();
        active
            .retain(|held| Arc::strong_count(held) > 1 || held.quarantined.load(Ordering::Acquire));
        if active.iter().any(|held| scope.overlaps(&held.scope)) {
            return None;
        }
        let lease = Arc::new(Lease {
            scope,
            quarantined: AtomicBool::new(false),
        });
        active.push(lease.clone());
        Some(WorkspaceClaim { lease })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mkdir(path: PathBuf) -> PathBuf {
        fs::create_dir_all(&path).unwrap();
        path
    }

    fn scope(path: &Path) -> WriteScope {
        WriteScope::resolve(path, &[]).unwrap()
    }

    #[test]
    fn shared_gate_claims_all_roots_atomically_and_releases_on_drop() {
        let tmp = tempfile::tempdir().unwrap();
        let a = mkdir(tmp.path().join("a"));
        let sub = mkdir(a.join("sub"));
        let ab = mkdir(tmp.path().join("ab"));
        let gate = WorkspaceGate::default();
        let other_domain = gate.clone();
        let held = gate.try_claim(scope(&sub)).unwrap();
        let both = WriteScope::resolve(&ab, &["../a".into()]).unwrap();
        assert!(other_domain.try_claim(both.clone()).is_none());
        assert!(other_domain.try_claim(scope(&ab)).is_some());
        drop(held);
        let restored = serde_json::from_slice(&serde_json::to_vec(&both).unwrap()).unwrap();
        let _held = other_domain.try_claim(restored).unwrap();
        assert!(gate.try_claim(scope(&sub)).is_none());
    }

    #[test]
    fn unknown_legacy_exit_keeps_both_paths_closed() {
        let tmp = tempfile::tempdir().unwrap();
        let gate = WorkspaceGate::default();
        let legacy = gate.try_claim(scope(tmp.path()).legacy()).unwrap();
        legacy.quarantine();
        drop(legacy);
        assert!(gate.try_claim(scope(tmp.path())).is_none());
        assert!(gate.try_claim(scope(tmp.path()).legacy()).is_none());
    }

    #[cfg(unix)]
    #[test]
    fn symlinks_do_not_partition_claims() {
        let tmp = tempfile::tempdir().unwrap();
        let real = mkdir(tmp.path().join("real"));
        let alias = tmp.path().join("alias");
        std::os::unix::fs::symlink(&real, &alias).unwrap();
        let gate = WorkspaceGate::default();
        let _held = gate.try_claim(scope(&alias)).unwrap();
        assert!(gate.try_claim(scope(&real)).is_none());
    }

    #[test]
    fn worktree_identity_is_private_but_explicit_metadata_writes_are_not() {
        let tmp = tempfile::tempdir().unwrap();
        let main = mkdir(tmp.path().join("main"));
        let common = mkdir(main.join(".git"));
        let refs = mkdir(common.join("refs"));
        let gitdir = mkdir(common.join("worktrees/linked"));
        fs::write(gitdir.join("commondir"), "../..\n").unwrap();
        let linked = mkdir(tmp.path().join("linked"));
        fs::write(
            linked.join(".git"),
            "gitdir: ../main/.git/worktrees/linked\n",
        )
        .unwrap();
        let a = mkdir(linked.join("a"));
        let b = mkdir(linked.join("b"));
        let gate = WorkspaceGate::shared();
        let _held = WorkspaceGate::shared().try_claim(scope(&a)).unwrap();
        assert!(gate.try_claim(scope(&main).legacy()).is_none());
        assert!(gate.try_claim(scope(&b)).is_none());
        assert!(gate.try_claim(scope(&main)).is_some());
        for path in [common, refs, gitdir] {
            let explicit = WriteScope::resolve(&main, &[path]).unwrap();
            assert!(gate.try_claim(explicit).is_none());
        }
    }

    #[test]
    fn separate_gitdir_and_external_common_are_canonicalized() {
        let tmp = tempfile::tempdir().unwrap();
        let gitdir = mkdir(tmp.path().join("admin"));
        let common = mkdir(tmp.path().join("shared/objects"));
        fs::write(gitdir.join("commondir"), "../shared\n").unwrap();
        let tree = mkdir(tmp.path().join("tree"));
        fs::write(tree.join(".git"), format!("gitdir: {}\n", gitdir.display())).unwrap();
        let alias = mkdir(tmp.path().join("alias"));
        fs::write(alias.join(".git"), "gitdir: ../admin\n").unwrap();
        let gate = WorkspaceGate::default();
        for path in [gitdir, common, alias] {
            let _held = gate.try_claim(scope(&path)).unwrap();
            assert!(gate.try_claim(scope(&tree)).is_none());
        }
    }

    #[test]
    fn legacy_claim_blocks_all_overlapping_writers_until_last_owner_exits() {
        let tmp = tempfile::tempdir().unwrap();
        let scope = scope(tmp.path());
        let gate = WorkspaceGate::default();
        let a = gate.try_claim(scope.clone().legacy()).unwrap();
        let warm = a.clone();
        assert!(!a.exclusive());
        drop(a);
        assert!(warm.exclusive());
        assert!(gate.try_claim(scope.clone().legacy()).is_none());
        assert!(gate.try_claim(scope.clone()).is_none());
        drop(warm);
        let _managed = gate.try_claim(WriteScope::all()).unwrap();
        assert!(gate.try_claim(scope.legacy()).is_none());
    }

    #[test]
    fn invalid_roots_and_broken_git_pointers_fail_closed() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let marker = dir.join(".git");
        assert!(WriteScope::resolve(dir, std::slice::from_ref(&marker)).is_err());
        fs::write(&marker, "not a gitfile").unwrap();
        assert!(WriteScope::resolve(&marker, &[]).is_err());
        assert!(WriteScope::resolve(dir, &[]).is_err());
        fs::write(&marker, "gitdir: admin\n").unwrap();
        assert!(WriteScope::resolve(dir, &[]).is_err());
        let admin = mkdir(dir.join("admin"));
        fs::write(admin.join("commondir"), "\n").unwrap();
        assert!(WriteScope::resolve(dir, &[]).is_err());
    }
}
