//! Background deletion of trashed checkouts.
//!
//! [`crate::worktree::remove`] only *renames* a checkout into the trash
//! directory (O(1)). The [`Reaper`] deletes what is there with bounded
//! concurrency, and [`Reaper::sweep_existing`] resumes after a crash.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Weak};

use parking_lot::Mutex;
use tokio::sync::Notify;

/// Counters for a [`Reaper`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReaperStats {
    /// Entries waiting for a worker.
    pub queued: usize,
    /// Entries being deleted right now.
    pub active: usize,
    /// Entries deleted successfully.
    pub deleted_total: u64,
    /// Deletions that failed (a later sweep retries them).
    pub failed_total: u64,
}

#[derive(Debug, Default)]
struct State {
    queue: VecDeque<PathBuf>,
    /// Queued or in progress; prevents double-queueing.
    known: HashSet<PathBuf>,
    workers: usize,
    active: usize,
}

#[derive(Debug)]
struct Inner {
    trash_dir: PathBuf,
    concurrency: usize,
    state: Mutex<State>,
    idle: Notify,
    deleted: AtomicU64,
    failed: AtomicU64,
}

/// Deletes trash entries in the background. Cheap to clone; must be used
/// from within a tokio runtime.
#[derive(Debug, Clone)]
pub struct Reaper {
    inner: Arc<Inner>,
}

impl Reaper {
    /// A reaper for `trash_dir` that deletes at most `concurrency` entries
    /// at once. Nothing runs until entries are enqueued or swept.
    #[must_use]
    pub fn new(trash_dir: impl Into<PathBuf>, concurrency: usize) -> Self {
        Self {
            inner: Arc::new(Inner {
                trash_dir: trash_dir.into(),
                concurrency: concurrency.max(1),
                state: Mutex::new(State::default()),
                idle: Notify::new(),
                deleted: AtomicU64::new(0),
                failed: AtomicU64::new(0),
            }),
        }
    }

    /// The one reaper of `trash_dir` in this process: every caller asking for
    /// the same directory gets a handle on the same queue, `known` set and
    /// worker pool. Two independent reapers on one directory would both
    /// delete (and both sweep) the same entries and double the I/O
    /// concurrency. `concurrency` applies when the first handle is created;
    /// later requests for a live reaper get it as it is. The registry holds
    /// only weak references, so a reaper (and its directory entry) goes away
    /// once every handle is dropped.
    #[must_use]
    pub fn shared(trash_dir: impl Into<PathBuf>, concurrency: usize) -> Self {
        static REGISTRY: LazyLock<Mutex<HashMap<PathBuf, Weak<Inner>>>> =
            LazyLock::new(|| Mutex::new(HashMap::new()));
        let trash_dir = trash_dir.into();
        let mut registry = REGISTRY.lock();
        registry.retain(|_, weak| weak.strong_count() > 0);
        if let Some(inner) = registry.get(&trash_dir).and_then(Weak::upgrade) {
            return Self { inner };
        }
        let reaper = Self::new(trash_dir.clone(), concurrency);
        registry.insert(trash_dir, Arc::downgrade(&reaper.inner));
        reaper
    }

    /// The directory this reaper owns.
    #[must_use]
    pub fn trash_dir(&self) -> &Path {
        &self.inner.trash_dir
    }

    /// Queues one trash entry (a direct child of the trash directory).
    /// Anything else is refused: the reaper only ever deletes inside its own
    /// trash. Returns whether the entry was newly queued.
    pub fn enqueue(&self, entry: PathBuf) -> bool {
        if entry.parent() != Some(self.inner.trash_dir.as_path()) {
            tracing::warn!(entry = %entry.display(), "refusing to reap a path outside the trash directory");
            return false;
        }
        let spawn_worker = {
            let mut st = self.inner.state.lock();
            if !st.known.insert(entry.clone()) {
                return false;
            }
            st.queue.push_back(entry);
            if st.workers < self.inner.concurrency {
                st.workers += 1;
                true
            } else {
                false
            }
        };
        if spawn_worker {
            tokio::spawn(worker(Arc::clone(&self.inner)));
        }
        true
    }

    /// Queues everything already in the trash directory (crash recovery).
    /// Returns how many entries were newly queued.
    pub async fn sweep_existing(&self) -> io::Result<usize> {
        let mut dir = match tokio::fs::read_dir(&self.inner.trash_dir).await {
            Ok(d) => d,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(e),
        };
        let mut queued = 0;
        while let Some(entry) = dir.next_entry().await? {
            queued += usize::from(self.enqueue(entry.path()));
        }
        Ok(queued)
    }

    /// Completes when nothing is queued or being deleted.
    pub async fn wait_idle(&self) {
        loop {
            let notified = self.inner.idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let st = self.inner.state.lock();
                if st.queue.is_empty() && st.active == 0 {
                    return;
                }
            }
            notified.await;
        }
    }

    /// Current counters.
    #[must_use]
    pub fn stats(&self) -> ReaperStats {
        let st = self.inner.state.lock();
        ReaperStats {
            queued: st.queue.len(),
            active: st.active,
            deleted_total: self.inner.deleted.load(Ordering::Relaxed),
            failed_total: self.inner.failed.load(Ordering::Relaxed),
        }
    }
}

async fn worker(inner: Arc<Inner>) {
    loop {
        let next = {
            let mut st = inner.state.lock();
            if let Some(p) = st.queue.pop_front() {
                st.active += 1;
                Some(p)
            } else {
                st.workers -= 1;
                None
            }
        };
        let Some(path) = next else { return };
        let target = path.clone();
        let result = tokio::task::spawn_blocking(move || remove_dir_all_repairing(&target)).await;
        match result {
            Ok(Ok(())) => {
                inner.deleted.fetch_add(1, Ordering::Relaxed);
            }
            Ok(Err(e)) => {
                inner.failed.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(path = %path.display(), error = %e, "failed to delete trash entry; a later sweep retries");
            }
            Err(join) => {
                inner.failed.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(path = %path.display(), error = %join, "trash deletion task failed");
            }
        }
        let idle = {
            let mut st = inner.state.lock();
            st.known.remove(&path);
            st.active -= 1;
            st.queue.is_empty() && st.active == 0
        };
        if idle {
            inner.idle.notify_waiters();
        }
    }
}

/// `remove_dir_all` that, on `EACCES`, restores owner rwx on every directory
/// in the tree and retries once. A missing path counts as success.
pub(crate) fn remove_dir_all_repairing(path: &Path) -> io::Result<()> {
    match std::fs::remove_dir_all(path) {
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
            make_tree_writable(path);
            std::fs::remove_dir_all(path)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

#[cfg(unix)]
fn make_tree_writable(root: &Path) {
    use std::os::unix::fs::PermissionsExt as _;
    let mut stack = vec![root.to_owned()];
    while let Some(dir) = stack.pop() {
        let Ok(meta) = std::fs::symlink_metadata(&dir) else {
            continue;
        };
        if !meta.is_dir() {
            continue;
        }
        let mode = meta.permissions().mode();
        if mode & 0o700 != 0o700 {
            let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(mode | 0o700));
        }
        let Ok(rd) = std::fs::read_dir(&dir) else {
            continue;
        };
        stack.extend(rd.flatten().map(|e| e.path()));
    }
}

#[cfg(not(unix))]
fn make_tree_writable(root: &Path) {
    let mut stack = vec![root.to_owned()];
    while let Some(p) = stack.pop() {
        let Ok(meta) = std::fs::symlink_metadata(&p) else {
            continue;
        };
        let mut perm = meta.permissions();
        if perm.readonly() {
            #[expect(
                clippy::permissions_set_readonly_false,
                reason = "non-unix repair path"
            )]
            perm.set_readonly(false);
            let _ = std::fs::set_permissions(&p, perm);
        }
        if meta.is_dir()
            && let Ok(rd) = std::fs::read_dir(&p)
        {
            stack.extend(rd.flatten().map(|e| e.path()));
        }
    }
}

#[cfg(test)]
#[cfg(unix)]
mod tests {

    use std::os::unix::fs::PermissionsExt as _;

    use super::*;

    fn build_tree(root: &Path) {
        std::fs::create_dir_all(root.join("a/b")).unwrap();
        std::fs::write(root.join("a/b/f"), b"x").unwrap();
        std::fs::write(root.join("g"), b"y").unwrap();
    }

    #[tokio::test]
    async fn deletes_entries_and_goes_idle() {
        let tmp = tempfile::tempdir().unwrap();
        let trash = tmp.path().join("trash");
        for i in 0..10 {
            build_tree(&trash.join(format!("e{i}")));
        }
        let reaper = Reaper::new(&trash, 2);
        assert_eq!(reaper.sweep_existing().await.unwrap(), 10);
        reaper.wait_idle().await;
        assert_eq!(std::fs::read_dir(&trash).unwrap().count(), 0);
        let s = reaper.stats();
        assert_eq!(
            (s.deleted_total, s.failed_total, s.queued, s.active),
            (10, 0, 0, 0)
        );
    }

    #[tokio::test]
    async fn repairs_unwritable_directories() {
        let tmp = tempfile::tempdir().unwrap();
        let trash = tmp.path().join("trash");
        let entry = trash.join("sealed");
        build_tree(&entry);
        std::fs::set_permissions(entry.join("a/b"), std::fs::Permissions::from_mode(0o500))
            .unwrap();
        std::fs::set_permissions(entry.join("a"), std::fs::Permissions::from_mode(0o000)).unwrap();
        let reaper = Reaper::new(&trash, 2);
        assert!(reaper.enqueue(entry.clone()));
        reaper.wait_idle().await;
        assert!(!entry.exists());
        assert_eq!(reaper.stats().failed_total, 0);
    }

    #[tokio::test]
    async fn refuses_paths_outside_trash_and_dedups() {
        let tmp = tempfile::tempdir().unwrap();
        let trash = tmp.path().join("trash");
        std::fs::create_dir_all(&trash).unwrap();
        let outside = tmp.path().join("precious");
        std::fs::create_dir_all(&outside).unwrap();
        let reaper = Reaper::new(&trash, 1);
        assert!(!reaper.enqueue(outside.clone()));
        assert!(!reaper.enqueue(trash.join("x").join("y")));
        assert!(outside.exists());
        let entry = trash.join("e");
        build_tree(&entry);
        assert!(reaper.enqueue(entry.clone()));
        assert!(!reaper.enqueue(entry));
        reaper.wait_idle().await;
    }

    #[tokio::test]
    async fn missing_trash_dir_sweeps_to_zero() {
        let tmp = tempfile::tempdir().unwrap();
        let reaper = Reaper::new(tmp.path().join("nope"), 2);
        assert_eq!(reaper.sweep_existing().await.unwrap(), 0);
        reaper.wait_idle().await;
    }
}
