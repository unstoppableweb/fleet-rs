//! Background deletion of trashed checkouts.
//!
//! [`crate::worktree::remove`] only *renames* a checkout into the trash
//! directory (O(1)). The [`Reaper`] deletes what is there with bounded
//! concurrency, and [`Reaper::sweep_existing`] resumes after a crash.

#[cfg(not(windows))]
use std::collections::HashMap;
use std::collections::{HashSet, VecDeque};
#[cfg(unix)]
use std::ffi::OsStr;
#[cfg(windows)]
use std::ffi::OsString;
use std::io;
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Path, PathBuf};
#[cfg(not(windows))]
use std::sync::Weak;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use compact_str::CompactString;
use parking_lot::Mutex;
use tokio::sync::Notify;

const MAX_ENTRIES: usize = 4096;
#[cfg(windows)]
const MAX_OPEN_DIRS: usize = 128;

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
    sweeping: bool,
    rescan: bool,
}

#[cfg(unix)]
type Scan = (Option<rustix::fs::Dir>, VecDeque<rustix::fs::DirEntry>);

#[cfg(unix)]
type TrashRoot = tokio::sync::OnceCell<Arc<std::fs::File>>;

#[cfg(windows)]
#[derive(Debug, Clone)]
struct PinnedTrash {
    dir: Arc<std::fs::File>,
    id: fleet_core::win_fs::StableFileId,
    case_sensitive: bool,
}

#[cfg(windows)]
#[derive(Debug)]
struct TrashRoot {
    cell: tokio::sync::OnceCell<PinnedTrash>,
    expected_id: std::sync::OnceLock<fleet_core::win_fs::StableFileId>,
}

#[cfg(windows)]
impl TrashRoot {
    fn new(expected_id: Option<fleet_core::win_fs::StableFileId>) -> Self {
        Self {
            cell: tokio::sync::OnceCell::new(),
            expected_id: expected_id
                .map_or_else(std::sync::OnceLock::new, std::sync::OnceLock::from),
        }
    }

    fn get(&self) -> Option<&PinnedTrash> {
        self.cell.get()
    }

    fn bind_expected(&self, id: fleet_core::win_fs::StableFileId) {
        let _ = self.expected_id.set(id);
    }
}

#[cfg(windows)]
type Scan = (Option<std::fs::File>, bool, VecDeque<OsString>);

#[cfg(not(any(unix, windows)))]
type Scan = tokio::fs::ReadDir;

#[derive(Debug)]
struct Inner {
    trash_dir: PathBuf,
    #[cfg(any(unix, windows))]
    root: Arc<TrashRoot>,
    concurrency: usize,
    state: Mutex<State>,
    idle: Notify,
    space: Notify,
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
    #[cfg(windows)]
    fn with_root(trash_dir: PathBuf, root: Arc<TrashRoot>, concurrency: usize) -> Self {
        Self {
            inner: Arc::new(Inner {
                root,
                trash_dir,
                concurrency: concurrency.max(1),
                state: Mutex::new(State::default()),
                idle: Notify::new(),
                space: Notify::new(),
                deleted: AtomicU64::new(0),
                failed: AtomicU64::new(0),
            }),
        }
    }

    /// A reaper for `trash_dir` that deletes at most `concurrency` entries
    /// at once. Nothing runs until entries are enqueued or swept.
    #[must_use]
    pub fn new(trash_dir: impl Into<PathBuf>, concurrency: usize) -> Self {
        let trash_dir = trash_dir.into();
        #[cfg(windows)]
        {
            let root = shared_root_lexical(&trash_dir);
            Self::with_root(trash_dir, root, concurrency)
        }
        #[cfg(not(windows))]
        Self {
            inner: Arc::new(Inner {
                #[cfg(unix)]
                root: shared_root(&trash_dir),
                trash_dir,
                concurrency: concurrency.max(1),
                state: Mutex::new(State::default()),
                idle: Notify::new(),
                space: Notify::new(),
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
        #[cfg(windows)]
        {
            static REGISTRY: LazyLock<Mutex<win_reaper::WinDirRegistry<Inner>>> =
                LazyLock::new(|| Mutex::new(win_reaper::WinDirRegistry::new()));
            let trash_dir = trash_dir.into();
            let probe = win_reaper::probe_dir_identity(&trash_dir);
            let verified = win_reaper::verified_pending_paths(&REGISTRY, &probe);
            let mut registry = REGISTRY.lock();
            if let Some(inner) = registry.get(
                &probe,
                &verified,
                |inner| inner.root.get(),
                |inner, id| inner.root.bind_expected(id),
            ) {
                return Self { inner };
            }
            let root = shared_root_for_probe(&probe);
            let reaper = Self::with_root(trash_dir, root, concurrency);
            registry.insert(probe, Arc::downgrade(&reaper.inner));
            reaper
        }
        #[cfg(not(windows))]
        {
            static REGISTRY: LazyLock<Mutex<HashMap<PathBuf, Weak<Inner>>>> =
                LazyLock::new(|| Mutex::new(HashMap::new()));
            let trash_dir = trash_dir.into();
            let key = crate::path_key(&trash_dir);
            let mut registry = REGISTRY.lock();
            registry.retain(|_, weak| weak.strong_count() > 0);
            if let Some(inner) = registry.get(&key).and_then(Weak::upgrade) {
                return Self { inner };
            }
            let reaper = Self::new(trash_dir, concurrency);
            registry.insert(key, Arc::downgrade(&reaper.inner));
            reaper
        }
    }

    /// Async counterpart to [`Self::shared`] that runs directory identity
    /// probes on a blocking thread on Windows so async callers never open
    /// filesystem handles on a Tokio worker thread.
    #[must_use]
    pub async fn shared_async(trash_dir: impl Into<PathBuf>, concurrency: usize) -> Self {
        #[cfg(windows)]
        {
            let trash_dir = trash_dir.into();
            let dir_for_probe = trash_dir.clone();
            tokio::task::spawn_blocking(move || Self::shared(dir_for_probe, concurrency))
                .await
                .unwrap_or_else(|_| Self::new(trash_dir, concurrency))
        }
        #[cfg(not(windows))]
        {
            std::future::ready(Self::shared(trash_dir, concurrency)).await
        }
    }

    /// The directory this reaper owns.
    #[must_use]
    pub fn trash_dir(&self) -> &Path {
        &self.inner.trash_dir
    }

    /// Queues one trash entry (a direct child of the trash directory).
    /// Anything else is refused: the reaper only ever deletes inside its own
    /// trash. Returns whether the entry was newly queued. If the reaper
    /// is full, a background sweep resumes when capacity returns.
    #[cfg_attr(
        not(any(unix, windows)),
        expect(
            clippy::unused_async,
            clippy::unused_async_trait_impl,
            reason = "Unix and Windows await open_trash; other targets share the async signature"
        )
    )]
    pub async fn enqueue(&self, entry: PathBuf) -> bool {
        #[cfg(windows)]
        {
            let Some(name) = win_reaper::direct_child_name(&entry) else {
                tracing::warn!("refusing to reap a path outside the trash directory");
                return false;
            };
            let Some(parent) = entry.parent() else {
                tracing::warn!("refusing to reap a path outside the trash directory");
                return false;
            };
            let exact_parent = parent == self.inner.trash_dir.as_path();
            let trash = match open_trash(&self.inner.root, self.trash_dir()).await {
                Ok(t) => t,
                Err(error) => {
                    tracing::warn!(kind = ?error.kind(), "could not open trash directory");
                    return false;
                }
            };
            if !exact_parent {
                let parent_owned = parent.to_owned();
                let root_id = trash.id;
                let same_dir = tokio::task::spawn_blocking(move || {
                    win_reaper::same_dir_handle_identity(&parent_owned, root_id)
                })
                .await
                .unwrap_or(false);
                if !same_dir {
                    tracing::warn!("refusing to reap a path outside the trash directory");
                    return false;
                }
            }
            let entry = self.inner.trash_dir.join(name);
            self.try_enqueue(entry).unwrap_or_else(|_| {
                self.defer_sweep(None);
                false
            })
        }
        #[cfg(not(windows))]
        {
            let inside_trash = entry.file_name().is_some()
                && entry.parent() == Some(self.inner.trash_dir.as_path());
            if !inside_trash {
                tracing::warn!("refusing to reap a path outside the trash directory");
                return false;
            }
            #[cfg(unix)]
            if let Err(error) = open_trash(&self.inner.root, self.trash_dir()).await {
                tracing::warn!(kind = ?error.kind(), "could not open trash directory");
                return false;
            }
            self.try_enqueue(entry).unwrap_or_else(|_| {
                self.defer_sweep(None);
                false
            })
        }
    }

    fn try_enqueue(&self, entry: PathBuf) -> Result<bool, PathBuf> {
        let spawn_worker = {
            let mut st = self.inner.state.lock();
            let key = entry_known_key(&self.inner, &entry);
            if st.known.len() >= MAX_ENTRIES && !st.known.contains(&key) {
                static WARN: std::sync::Once = std::sync::Once::new();
                drop(st);
                WARN.call_once(|| tracing::warn!("trash queue full; background sweep will retry"));
                return Err(entry);
            }
            if !st.known.insert(key) {
                return Ok(false);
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
        Ok(true)
    }

    async fn scan(&self) -> io::Result<Scan> {
        #[cfg(test)]
        if tests::FAIL_SCAN.take() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        #[cfg(not(any(unix, windows)))]
        {
            tokio::fs::read_dir(self.trash_dir()).await
        }
        #[cfg(windows)]
        {
            let root = open_trash(&self.inner.root, self.trash_dir()).await?;
            tokio::task::spawn_blocking(move || {
                let dir = fleet_core::win_fs::reopen_dir_handle_no_follow(
                    root.dir.as_ref(),
                    fleet_core::win_fs::DIR_READ_ACCESS,
                    fleet_core::win_fs::SHARE_ALL,
                )?;
                Ok((Some(dir), false, VecDeque::new()))
            })
            .await?
        }
        #[cfg(unix)]
        {
            let root = open_trash(&self.inner.root, self.trash_dir()).await?;
            tokio::task::spawn_blocking(move || {
                let dir = rustix::fs::Dir::read_from(root.as_ref())?;
                Ok((Some(dir), VecDeque::new()))
            })
            .await?
        }
    }

    async fn next_path(&self, scan: &mut Scan) -> io::Result<Option<PathBuf>> {
        #[cfg(not(any(unix, windows)))]
        {
            let entry = scan.next_entry().await?;
            Ok(entry.map(|entry| self.trash_dir().join(entry.file_name())))
        }
        #[cfg(windows)]
        {
            let (cursor, started, entries) = scan;
            if entries.is_empty() {
                let Some(dir) = cursor.take() else {
                    return Ok(None);
                };
                let restart = !*started;
                let (dir, batch) = tokio::task::spawn_blocking(move || {
                    let batch = win_reaper::read_dir_names_batch(&dir, restart)?;
                    io::Result::Ok((dir, batch))
                })
                .await??;
                *started = true;
                if batch.is_empty() {
                    return Ok(None);
                }
                *cursor = Some(dir);
                *entries = batch;
            }
            Ok(entries.pop_front().map(|name| self.trash_dir().join(name)))
        }
        #[cfg(unix)]
        loop {
            let (cursor, entries) = scan;
            if entries.is_empty() {
                let mut dir = cursor.take().ok_or(io::ErrorKind::InvalidInput)?;
                (*cursor, *entries) = tokio::task::spawn_blocking(move || {
                    let batch = dir.by_ref().take(32).collect::<rustix::io::Result<_>>()?;
                    io::Result::Ok((Some(dir), batch))
                })
                .await??;
            }
            let Some(entry) = entries.pop_front() else {
                return Ok(None);
            };
            let name = entry.file_name().to_bytes();
            if !matches!(name, b"." | b"..") {
                return Ok(Some(self.trash_dir().join(OsStr::from_bytes(name))));
            }
        }
    }

    /// Queues existing trash entries up to capacity (crash recovery).
    /// Returns how many entries were newly queued.
    pub async fn sweep_existing(&self) -> io::Result<usize> {
        let mut dir = match self.scan().await {
            Ok(d) => d,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(e),
        };
        let mut queued = 0;
        while let Some(entry) = self.next_path(&mut dir).await? {
            match self.try_enqueue(entry) {
                Ok(added) => queued += usize::from(added),
                Err(path) => {
                    self.defer_sweep(Some((dir, path)));
                    break;
                }
            }
        }
        Ok(queued)
    }

    fn defer_sweep(&self, mut cursor: Option<(Scan, PathBuf)>) {
        let mut state = self.inner.state.lock();
        if state.sweeping {
            state.rescan = true;
            return;
        }
        state.sweeping = true;
        let reaper = self.clone();
        tokio::spawn(async move {
            let mut delay = std::time::Duration::from_millis(100);
            loop {
                while reaper.inner.state.lock().known.len() >= MAX_ENTRIES {
                    reaper.inner.space.notified().await;
                }
                if cursor.is_none() {
                    reaper.inner.state.lock().rescan = false;
                }
                if let Err(error) = reaper.refill(cursor.take()).await {
                    tracing::warn!(kind = ?error.kind(), "could not resume trash sweep");
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(std::time::Duration::from_secs(30));
                    continue;
                }
                let mut state = reaper.inner.state.lock();
                if !state.rescan {
                    state.sweeping = false;
                    reaper.inner.idle.notify_waiters();
                    return;
                }
            }
        });
    }

    async fn refill(&self, cursor: Option<(Scan, PathBuf)>) -> io::Result<()> {
        let mut dir = match cursor {
            Some((dir, path)) => {
                self.queue_when_ready(path).await;
                dir
            }
            None => self.scan().await?,
        };
        while let Some(entry) = self.next_path(&mut dir).await? {
            self.queue_when_ready(entry).await;
        }
        Ok(())
    }

    async fn queue_when_ready(&self, mut path: PathBuf) {
        while let Err(pending) = self.try_enqueue(path) {
            path = pending;
            self.inner.space.notified().await;
        }
    }

    /// Completes when the queue, workers and deferred sweep are idle.
    pub async fn wait_idle(&self) {
        loop {
            let notified = self.inner.idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let st = self.inner.state.lock();
                if st.queue.is_empty() && st.active == 0 && !st.sweeping {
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

fn entry_known_key(inner: &Inner, entry: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        if inner.root.get().is_some_and(|t| t.case_sensitive) {
            return crate::win_path::path_key_exact(entry);
        }
    }
    #[cfg(not(windows))]
    let _ = inner;
    crate::path_key(entry)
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
        #[cfg(any(unix, windows))]
        let remove = {
            let owner = Arc::clone(&inner);
            move || remove_trash_entry(&owner, &target)
        };
        #[cfg(not(any(unix, windows)))]
        let remove = move || remove_dir_all_repairing(&target);
        let result = tokio::task::spawn_blocking(remove).await;
        match result {
            Ok(Ok(())) => {
                inner.deleted.fetch_add(1, Ordering::Relaxed);
            }
            Ok(Err(e)) => {
                inner.failed.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(kind = ?e.kind(), "failed to delete trash entry; a later sweep retries");
            }
            Err(join) => {
                inner.failed.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(panic = join.is_panic(), "trash deletion task failed");
            }
        }
        let idle = {
            let mut st = inner.state.lock();
            if st.known.len() == MAX_ENTRIES {
                inner.space.notify_one();
            }
            st.known.remove(&entry_known_key(&inner, &path));
            st.active -= 1;
            st.queue.is_empty() && st.active == 0
        };
        if idle {
            inner.idle.notify_waiters();
        }
    }
}

#[cfg(unix)]
fn remove_trash_entry(inner: &Inner, entry: &Path) -> io::Result<()> {
    let name = entry.file_name().ok_or(io::ErrorKind::InvalidInput)?;
    let root = inner.root.get().ok_or(io::ErrorKind::InvalidInput)?;
    remove_at(root, name, None)
}

#[cfg(windows)]
fn remove_trash_entry(inner: &Inner, entry: &Path) -> io::Result<()> {
    let name = entry.file_name().ok_or(io::ErrorKind::InvalidInput)?;
    let trash = inner.root.get().ok_or(io::ErrorKind::InvalidInput)?;
    win_reaper::remove_at(trash.dir.as_ref(), name, trash.case_sensitive, None)
}

#[cfg(unix)]
fn pin_root(path: &Path) -> io::Result<std::fs::File> {
    #[cfg(test)]
    assert!(!tests::ON_WORKER.get(), "root open on the async worker");
    fleet_core::attachment::paths::open_directory(&path.canonicalize()?)
}

#[cfg(windows)]
fn pin_root(path: &Path) -> io::Result<std::fs::File> {
    #[cfg(test)]
    assert!(!tests::ON_WORKER.get(), "root open on the async worker");
    fleet_core::win_fs::open_dir_walk_no_follow(&path.canonicalize()?)
}

#[cfg(unix)]
fn shared_root(path: &Path) -> Arc<TrashRoot> {
    static ROOTS: LazyLock<Mutex<HashMap<PathBuf, Weak<TrashRoot>>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));
    let key = path.to_owned();
    let mut roots = ROOTS.lock();
    if let Some(root) = roots.get(&key).and_then(Weak::upgrade) {
        return root;
    }
    roots.retain(|_, weak| weak.strong_count() > 0);
    let root = Arc::new(TrashRoot::new());
    roots.insert(key, Arc::downgrade(&root));
    root
}

#[cfg(windows)]
fn win_roots() -> &'static Mutex<win_reaper::WinDirRegistry<TrashRoot>> {
    static ROOTS: LazyLock<Mutex<win_reaper::WinDirRegistry<TrashRoot>>> =
        LazyLock::new(|| Mutex::new(win_reaper::WinDirRegistry::new()));
    &ROOTS
}

#[cfg(windows)]
fn shared_root_lexical(path: &Path) -> Arc<TrashRoot> {
    let lexical_exact = crate::win_path::path_key_exact(path);
    let mut roots = win_roots().lock();
    if let Some(root) = roots.get_by_lexical_exact(&lexical_exact, |_| true) {
        return root;
    }
    let root = Arc::new(TrashRoot::new(None));
    roots.insert(
        win_reaper::DirIdentityProbe::lexical_only(path),
        Arc::downgrade(&root),
    );
    root
}

#[cfg(windows)]
fn shared_root_for_probe(probe: &win_reaper::DirIdentityProbe) -> Arc<TrashRoot> {
    let verified = win_reaper::verified_pending_paths(win_roots(), probe);
    let mut roots = win_roots().lock();
    if let Some(root) = roots.get(probe, &verified, TrashRoot::get, TrashRoot::bind_expected) {
        return root;
    }
    let root = Arc::new(TrashRoot::new(probe.exact_id()));
    roots.insert(probe.clone(), Arc::downgrade(&root));
    root
}

#[cfg(windows)]
async fn shared_root_async(path: &Path) -> io::Result<Arc<TrashRoot>> {
    let lexical_exact = crate::win_path::path_key_exact(path);
    if let Some(root) = win_roots()
        .lock()
        .get_by_lexical_exact(&lexical_exact, |r| r.get().is_some())
    {
        return Ok(root);
    }
    let path_owned = path.to_owned();
    tokio::task::spawn_blocking(move || {
        let probe = win_reaper::probe_dir_identity(&path_owned);
        shared_root_for_probe(&probe)
    })
    .await
    .map_err(io::Error::other)
}

#[cfg(unix)]
async fn open_trash(root: &TrashRoot, path: &Path) -> io::Result<Arc<std::fs::File>> {
    root.get_or_try_init(|| async {
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || pin_root(&path).map(Arc::new)).await?
    })
    .await
    .cloned()
}

#[cfg(windows)]
async fn open_trash(root: &TrashRoot, path: &Path) -> io::Result<PinnedTrash> {
    root.cell
        .get_or_try_init(|| async {
            let expected_id = root.expected_id.get().copied();
            let path = path.to_owned();
            tokio::task::spawn_blocking(move || {
                let dir = pin_root(&path)?;
                let id = fleet_core::win_fs::file_identity(&dir)?.stable_id()?;
                if let Some(expected) = expected_id
                    && id != expected
                {
                    return Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        "trash directory identity changed before pin",
                    ));
                }
                let case_sensitive = crate::win_path::dir_is_case_sensitive(&dir).unwrap_or(false);
                Ok(PinnedTrash {
                    dir: Arc::new(dir),
                    id,
                    case_sensitive,
                })
            })
            .await?
        })
        .await
        .cloned()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectoryPin {
    pub(crate) handle: Arc<same_file::Handle>,
    worktree_lock: Option<PathBuf>,
    /// The ignored files that may go with the checkout.
    pub(crate) keep: Vec<CompactString>,
    #[cfg(windows)]
    id: fleet_core::win_fs::StableFileId,
}

impl DirectoryPin {
    pub async fn open(path: &Path) -> io::Result<Self> {
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || Self::read(&path)).await?
    }

    pub fn read(path: &Path) -> io::Result<Self> {
        #[cfg(unix)]
        let file = fleet_core::attachment::paths::open_directory(path)?;
        #[cfg(windows)]
        let file = fleet_core::win_fs::open_dir_walk_no_follow(path)?;
        Ok(Self {
            #[cfg(windows)]
            id: fleet_core::win_fs::file_identity(&file)?.stable_id()?,
            handle: Arc::new(same_file::Handle::from_file(file)?),
            worktree_lock: None,
            keep: Vec::new(),
        })
    }

    #[must_use]
    pub fn require_unlocked(mut self, admin: &Path, keep: Vec<CompactString>) -> Self {
        self.worktree_lock = Some(admin.join("locked"));
        self.keep = keep;
        self
    }

    pub(crate) fn worktree_admin(&self) -> Option<&Path> {
        self.worktree_lock.as_deref()?.parent()
    }

    fn check_unlocked(&self) -> io::Result<()> {
        let Some(lock) = &self.worktree_lock else {
            return Ok(());
        };
        match lock.symlink_metadata() {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
            Ok(_) => Err(io::Error::other("Git worktree is locked")),
        }
    }

    #[cfg(unix)]
    fn verify(&self, parent: &std::fs::File, name: &OsStr) -> io::Result<()> {
        let held = rustix::fs::fstat(self.handle.as_file())?;
        let now = rustix::fs::statat(parent, name, rustix::fs::AtFlags::SYMLINK_NOFOLLOW)?;
        if (held.st_dev, held.st_ino) != (now.st_dev, now.st_ino) {
            return Err(io::Error::other("directory identity changed"));
        }
        Ok(())
    }
}

pub async fn rename_into_trash(src: &Path, dst: &Path) -> io::Result<()> {
    rename_checked(src, dst, None).await
}

pub(crate) async fn rename_checked(
    src: &Path,
    dst: &Path,
    pin: Option<DirectoryPin>,
) -> io::Result<()> {
    #[cfg(test)]
    if tests::MISS_DESTINATION.take() {
        return Err(io::ErrorKind::NotFound.into());
    }
    #[cfg(not(any(unix, windows)))]
    {
        tokio::fs::rename(src, dst).await
    }
    #[cfg(windows)]
    {
        let parent = dst.parent().ok_or(io::ErrorKind::InvalidInput)?;
        let name = win_reaper::direct_child_name(dst).ok_or(io::ErrorKind::InvalidInput)?;
        let slot = shared_root_async(parent).await?;
        let trash = open_trash(&slot, parent).await?;
        let source = src.to_owned();
        tokio::task::spawn_blocking(move || {
            win_reaper::rename_into_pinned(&source, trash.dir.as_ref(), &name, pin.as_ref())
        })
        .await?
    }
    #[cfg(unix)]
    {
        let parent = dst.parent().ok_or(io::ErrorKind::InvalidInput)?;
        let name = dst.file_name().ok_or(io::ErrorKind::InvalidInput)?;
        let slot = shared_root(parent);
        let root = open_trash(&slot, parent).await?;
        let (source, name) = (src.to_owned(), name.to_owned());
        tokio::task::spawn_blocking(move || {
            use std::os::unix::fs::MetadataExt as _;
            if root.metadata()?.nlink() == 0 {
                return Err(rustix::io::Errno::STALE.into());
            }
            if let Some(pin) = pin {
                let parent = source.parent().ok_or(io::ErrorKind::InvalidInput)?;
                let dir = fleet_core::attachment::paths::open_directory(parent)?;
                let leaf = source.file_name().ok_or(io::ErrorKind::InvalidInput)?;
                pin.check_unlocked()?;
                pin.verify(&dir, leaf)?;
                return rustix::fs::renameat(&dir, leaf, root.as_ref(), name).map_err(Into::into);
            }
            rustix::fs::renameat(rustix::fs::CWD, source, root.as_ref(), name).map_err(Into::into)
        })
        .await?
    }
}

pub(crate) fn delete_pinned(path: &Path, pin: &DirectoryPin) -> io::Result<()> {
    pin.check_unlocked()?;
    let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    let parent = DirectoryPin::read(parent)?;
    let dir = parent.handle.as_file();
    #[cfg(unix)]
    {
        let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
        remove_at(dir, name, Some(pin))
    }
    #[cfg(windows)]
    {
        let name = win_reaper::direct_child_name(path).ok_or(io::ErrorKind::InvalidInput)?;
        let sensitive = crate::win_path::dir_is_case_sensitive(dir)?;
        win_reaper::remove_at(dir, &name, sensitive, Some(pin.id))
    }
}

/// `remove_dir_all` that, on `PermissionDenied`, updates owner permissions on
/// the tree and retries (plus bounded Windows sharing-violation retries). A
/// missing path counts as success.
#[cfg(windows)]
pub(crate) fn remove_dir_all_repairing(root: &Path) -> io::Result<()> {
    let name = win_reaper::direct_child_name(root).ok_or(io::ErrorKind::InvalidInput)?;
    let parent = root
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    match pin_root(parent) {
        Ok(dir) => {
            let case_sensitive = crate::win_path::dir_is_case_sensitive(&dir).unwrap_or(false);
            win_reaper::remove_at(&dir, &name, case_sensitive, None)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// `remove_dir_all` that, on `PermissionDenied`, updates owner permissions on
/// the tree and retries. A missing path counts as success.
#[cfg(not(any(unix, windows)))]
pub(crate) fn remove_dir_all_repairing(path: &Path) -> io::Result<()> {
    match std::fs::remove_dir_all(path) {
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
            let _ = make_tree_writable(path);
            std::fs::remove_dir_all(path)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

#[cfg(unix)]
fn open_directory(
    parent: std::os::fd::BorrowedFd<'_>,
    name: &std::ffi::OsStr,
    repair: bool,
) -> rustix::io::Result<rustix::fs::Dir> {
    use rustix::fs::{Dir, Mode, OFlags, fchmod, fstat, openat};
    let flags = OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::RDONLY;
    if !repair {
        return Dir::new(openat(parent, name, flags, Mode::empty())?);
    }
    #[cfg(test)]
    if tests::FAIL_REPAIR.take() {
        return Err(rustix::io::Errno::ACCESS);
    }
    let fd = match openat(parent, name, flags, Mode::empty()) {
        #[cfg(target_os = "linux")]
        Err(rustix::io::Errno::ACCESS) => {
            use std::os::fd::AsRawFd as _;
            let pinned = openat(parent, name, flags | OFlags::PATH, Mode::empty())?;
            let mode = Mode::from_raw_mode(fstat(&pinned)?.st_mode);
            rustix::fs::chmod(
                format!("/proc/self/fd/{}", pinned.as_raw_fd()),
                mode | Mode::RWXU,
            )?;
            openat(&pinned, c".", flags, Mode::empty())?
        }
        #[cfg(target_os = "macos")]
        Err(rustix::io::Errno::ACCESS) => {
            use rustix::fs::{AtFlags, FileType, chmodat, statat};
            let nofollow = AtFlags::SYMLINK_NOFOLLOW;
            let stat = statat(parent, name, nofollow)?;
            if FileType::from_raw_mode(stat.st_mode) != FileType::Directory {
                return Err(rustix::io::Errno::NOTDIR);
            }
            let mode = Mode::from_raw_mode(stat.st_mode);
            chmodat(parent, name, mode | Mode::RWXU, nofollow)?;
            openat(parent, name, flags, Mode::empty())?
        }
        result => result?,
    };
    let mode = Mode::from_raw_mode(fstat(&fd)?.st_mode);
    if !mode.contains(Mode::RWXU) {
        #[cfg(test)]
        tests::swap_before_chmod();
        #[cfg(test)]
        let fchmod = |fd: &std::os::fd::OwnedFd, mode| {
            if name == "empty" && tests::DENY_CHMOD.take() {
                return Err(rustix::io::Errno::PERM);
            }
            fchmod(fd, mode)
        };
        let _ = fchmod(&fd, mode | Mode::RWXU);
    }
    Dir::new(fd)
}

#[cfg(unix)]
pub(crate) fn remove_dir_all_repairing(root: &Path) -> io::Result<()> {
    let name = root.file_name().ok_or(io::ErrorKind::InvalidInput)?;
    let parent = root
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    match pin_root(parent) {
        Ok(dir) => remove_at(&dir, name, None),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

#[cfg(unix)]
fn remove_at(parent: &std::fs::File, name: &OsStr, pin: Option<&DirectoryPin>) -> io::Result<()> {
    let walk = |repair| {
        let Some(pin) = pin else {
            return walk_at(parent, name, repair);
        };
        pin.verify(parent, name)?;
        let file = pin.handle.as_file();
        if repair {
            use rustix::fs::{Mode, fchmod, fstat};
            let mode = Mode::from_raw_mode(fstat(file)?.st_mode);
            let _ = fchmod(file, mode | Mode::RWXU);
        }
        let root = rustix::fs::Dir::read_from(file)?;
        walk_open(parent, name, repair, root, Some(pin))
    };
    let delete = || walk(false);
    #[cfg(test)]
    let first = tests::first_delete(name).and_then(|()| delete());
    #[cfg(not(test))]
    let first = delete();
    match first {
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => {
            let _ = walk(true);
            delete()
        }
        other => other,
    }
}

#[cfg(unix)]
fn unlinkat(
    dir: impl std::os::fd::AsFd,
    name: impl rustix::path::Arg,
    flags: rustix::fs::AtFlags,
) -> rustix::io::Result<()> {
    match rustix::fs::unlinkat(dir, name, flags) {
        Err(rustix::io::Errno::NOENT) => Ok(()),
        result => result,
    }
}

#[cfg(unix)]
fn walk_at(parent: &std::fs::File, name: &OsStr, repair: bool) -> io::Result<()> {
    use rustix::fs::{AtFlags, FileType, statat};
    use rustix::io::Errno;
    use std::os::fd::AsFd as _;
    let stat = match statat(parent, name, AtFlags::SYMLINK_NOFOLLOW) {
        Err(Errno::NOENT) => return Ok(()),
        result => result?,
    };
    if !repair && FileType::from_raw_mode(stat.st_mode) == FileType::Symlink {
        return unlinkat(parent, name, AtFlags::empty()).map_err(Into::into);
    }
    let root = match open_directory(parent.as_fd(), name, repair) {
        Err(Errno::NOENT) => return Ok(()),
        result => result?,
    };
    walk_open(parent, name, repair, root, None)
}

#[cfg(unix)]
fn walk_open(
    parent: &std::fs::File,
    name: &OsStr,
    repair: bool,
    root: rustix::fs::Dir,
    pin: Option<&DirectoryPin>,
) -> io::Result<()> {
    use rustix::fs::{AtFlags, FileType, statat};
    use rustix::io::Errno;
    use std::os::fd::AsFd as _;
    let limit = 1024;
    #[cfg(test)]
    let limit = if name == "at-limit" { 1 } else { limit };
    let mut stack = vec![(root, name.to_owned())];
    while !stack.is_empty() {
        let depth = stack.len();
        let dir = &mut stack[depth - 1].0;
        let Some(entry) = dir.next() else {
            if let Some((_, child)) = stack.pop()
                && !repair
            {
                if let Some(pin) = pin.filter(|_| stack.is_empty()) {
                    pin.verify(parent, name)?;
                }
                let base = match stack.last() {
                    Some((dir, _)) => dir.fd()?,
                    None => parent.as_fd(),
                };
                #[cfg(test)]
                if tests::REMOVE_FIRST.take() {
                    rustix::fs::unlinkat(base, &child, AtFlags::REMOVEDIR)?;
                }
                unlinkat(base, &child, AtFlags::REMOVEDIR)?;
            }
            continue;
        };
        let entry = entry?;
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        let kind = entry.file_type();
        #[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
        let kind = if limit == 1 { FileType::Unknown } else { kind };
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if !matches!(kind, FileType::Directory | FileType::Unknown) {
            if !repair {
                unlinkat(dir.fd()?, entry.file_name(), AtFlags::empty())?;
            }
            continue;
        }
        let name = entry.file_name().to_bytes();
        if matches!(name, b"." | b"..") {
            continue;
        }
        let name = OsStr::from_bytes(name);
        if depth >= limit {
            match statat(dir.fd()?, name, AtFlags::SYMLINK_NOFOLLOW) {
                Err(Errno::NOENT) => continue,
                Err(error) => return Err(error.into()),
                Ok(stat) if FileType::from_raw_mode(stat.st_mode) == FileType::Directory => {
                    return Err(io::Error::other("directory cleanup depth exceeded"));
                }
                Ok(_) if !repair => unlinkat(dir.fd()?, name, AtFlags::empty())?,
                Ok(_) => {}
            }
            continue;
        }
        match open_directory(dir.fd()?, name, repair) {
            Err(Errno::NOTDIR | Errno::LOOP) if !repair => {
                unlinkat(dir.fd()?, name, AtFlags::empty())?;
            }
            Err(Errno::NOTDIR | Errno::LOOP | Errno::NOENT) => {}
            Err(error) => return Err(error.into()),
            Ok(child) => stack.push((child, name.to_owned())),
        }
    }
    Ok(())
}

#[cfg(windows)]
#[expect(
    unsafe_code,
    reason = "Win32/NT handle-relative open, directory enumeration, and file attribute/status FFI"
)]
mod win_reaper {
    use std::collections::VecDeque;
    use std::ffi::{OsStr, OsString, c_void};
    use std::fs::File;
    use std::io;
    use std::mem::{align_of, offset_of, size_of};
    use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};
    use std::os::windows::fs::OpenOptionsExt as _;
    use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _};
    use std::path::{Component, Path, PathBuf};
    use std::ptr::{self, null_mut};
    use std::sync::{Arc, Weak};

    use fleet_core::win_fs::{
        DELETE, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT, FILE_LIST_DIRECTORY,
        FILE_READ_ATTRIBUTES, FILE_TRAVERSE, FileIdentity, SHARE_ALL, SHARE_NO_DELETE, SYNCHRONIZE,
        StableFileId, delete_handle, file_identity, is_reserved_device_name,
        open_dir_walk_no_follow, rename_handle_to, reopen_dir_handle_no_follow,
    };

    use super::{MAX_ENTRIES, MAX_OPEN_DIRS};

    type H = *mut c_void;
    type Iosb = [usize; 2];

    const INVALID_H: H = ptr::without_provenance_mut(usize::MAX);
    const FILE_WRITE_ATTRIBUTES: u32 = 0x0000_0100;
    const FILE_ATTRIBUTE_READONLY: u32 = 0x0000_0001;
    const FILE_ATTRIBUTE_NORMAL: u32 = 0x0000_0080;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    const FILE_OPEN: u32 = 1;
    const FILE_SYNCHRONOUS_IO_NONALERT: u32 = 0x0000_0020;
    const OBJ_CASE_INSENSITIVE: u32 = 0x0000_0040;
    const FILE_BASIC_INFO_CLASS: i32 = 0;
    const FILE_STANDARD_INFO_CLASS: i32 = 1;
    const NT_FILE_FULL_DIRECTORY_INFORMATION: u32 = 2;
    const STATUS_NO_MORE_FILES: u32 = 0x8000_0006;
    const STATUS_NO_SUCH_FILE: u32 = 0xC000_000F;
    const STATUS_BUFFER_OVERFLOW: u32 = 0x8000_0005;
    const STATUS_INFO_LENGTH_MISMATCH: u32 = 0xC000_0004;
    const STATUS_DELETE_PENDING: u32 = 0xC000_0056;
    const STATUS_DIRECTORY_NOT_EMPTY: u32 = 0xC000_0101;
    const ERROR_DIR_NOT_EMPTY: i32 = 145;
    const DIR_WALK_ACCESS: u32 =
        FILE_LIST_DIRECTORY | FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    const DIR_DELETE_ACCESS: u32 = DIR_WALK_ACCESS | DELETE;

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct PendingDirKey {
        ancestor: StableFileId,
        tail: Vec<Vec<u16>>,
    }

    #[derive(Debug, Clone)]
    pub(super) struct DirIdentityProbe {
        orig_path: PathBuf,
        lexical_exact: PathBuf,
        lexical_ci: PathBuf,
        exact_id: Option<StableFileId>,
        parent_case_sensitive: bool,
        pending_chain: Vec<PendingDirKey>,
    }

    impl DirIdentityProbe {
        pub(super) fn lexical_only(path: &Path) -> Self {
            Self {
                orig_path: std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf()),
                lexical_exact: crate::win_path::path_key_exact(path),
                lexical_ci: crate::path_key(path),
                exact_id: None,
                parent_case_sensitive: false,
                pending_chain: Vec::new(),
            }
        }

        pub(super) const fn exact_id(&self) -> Option<StableFileId> {
            self.exact_id
        }
    }

    struct WinDirEntry<T> {
        orig_path: PathBuf,
        lexical_exact: Option<PathBuf>,
        lexical_ci: PathBuf,
        exact_id: Option<StableFileId>,
        pending: Option<PendingDirKey>,
        value: Weak<T>,
    }

    impl<T> WinDirEntry<T> {
        fn matches_lexical(&self, probe: &DirIdentityProbe) -> bool {
            self.lexical_exact.as_deref() == Some(probe.lexical_exact.as_path())
                || (!probe.parent_case_sensitive && self.lexical_ci == probe.lexical_ci)
        }

        fn matches_pending(&self, probe: &DirIdentityProbe) -> bool {
            self.exact_id.is_none()
                && self
                    .pending
                    .as_ref()
                    .is_some_and(|p| probe.pending_chain.contains(p))
        }
    }

    pub(super) struct WinDirRegistry<T> {
        entries: Vec<WinDirEntry<T>>,
    }

    impl<T> WinDirRegistry<T> {
        pub(super) const fn new() -> Self {
            Self {
                entries: Vec::new(),
            }
        }

        pub(super) fn get_by_lexical_exact(
            &mut self,
            lexical_exact: &Path,
            predicate: impl Fn(&T) -> bool,
        ) -> Option<Arc<T>> {
            self.entries.retain(|e| e.value.strong_count() > 0);
            self.entries.iter().find_map(|e| {
                (e.lexical_exact.as_deref() == Some(lexical_exact))
                    .then(|| e.value.upgrade())
                    .flatten()
                    .filter(|val| predicate(val))
            })
        }

        fn pending_candidates(&self, probe: &DirIdentityProbe) -> Vec<PathBuf> {
            self.entries
                .iter()
                .filter(|e| {
                    e.value.strong_count() > 0
                        && (e.matches_pending(probe)
                            || (probe.exact_id.is_some()
                                && e.exact_id.is_none()
                                && e.pending.is_none()
                                && e.matches_lexical(probe)))
                })
                .map(|e| e.orig_path.clone())
                .collect()
        }

        pub(super) fn get(
            &mut self,
            probe: &DirIdentityProbe,
            verified_pending: &[PathBuf],
            pinned: impl Fn(&T) -> Option<&super::PinnedTrash>,
            on_promote: impl Fn(&T, StableFileId),
        ) -> Option<Arc<T>> {
            self.entries.retain(|e| e.value.strong_count() > 0);
            for entry in &mut self.entries {
                if let Some(val) = entry.value.upgrade()
                    && let Some(pin) = pinned(&val)
                {
                    entry.exact_id = Some(pin.id);
                    entry.pending = None;
                    if entry.exact_id != probe.exact_id
                        && entry.lexical_exact.is_some()
                        && entry.matches_lexical(probe)
                        && is_handle_deleted(&pin.dir).unwrap_or(true)
                    {
                        return Some(val);
                    }
                }
                if let Some(probe_id) = probe.exact_id
                    && entry.exact_id.is_some_and(|eid| eid != probe_id)
                    && entry.matches_lexical(probe)
                {
                    entry.lexical_exact = None;
                }
            }
            if let Some(id) = probe.exact_id {
                if let Some(val) = self
                    .entries
                    .iter()
                    .find(|e| e.exact_id == Some(id))
                    .and_then(|e| e.value.upgrade())
                {
                    return Some(val);
                }
                if let Some(entry) = self.entries.iter_mut().find(|e| {
                    e.matches_pending(probe) && verified_pending.iter().any(|p| p == &e.orig_path)
                }) && let Some(val) = entry.value.upgrade()
                {
                    entry.exact_id = Some(id);
                    entry.pending = None;
                    on_promote(&val, id);
                    return Some(val);
                }
                if let Some(entry) = self.entries.iter_mut().find(|e| {
                    e.exact_id.is_none()
                        && e.pending.is_none()
                        && e.matches_lexical(probe)
                        && verified_pending.iter().any(|p| p == &e.orig_path)
                }) && let Some(val) = entry.value.upgrade()
                {
                    entry.exact_id = Some(id);
                    on_promote(&val, id);
                    return Some(val);
                }
                return None;
            }
            if !probe.pending_chain.is_empty() {
                if let Some(entry) = self.entries.iter_mut().find(|e| {
                    e.matches_pending(probe) && verified_pending.iter().any(|p| p == &e.orig_path)
                }) && let Some(val) = entry.value.upgrade()
                {
                    entry.pending = probe.pending_chain.first().cloned();
                    return Some(val);
                }
                return None;
            }
            self.entries
                .iter()
                .find(|e| {
                    e.exact_id.is_none() && e.pending.is_none() && e.lexical_ci == probe.lexical_ci
                })
                .and_then(|e| e.value.upgrade())
        }

        pub(super) fn insert(&mut self, probe: DirIdentityProbe, value: Weak<T>) {
            if let Some(new_id) = probe.exact_id {
                for entry in &mut self.entries {
                    if entry.exact_id != Some(new_id) && entry.matches_lexical(&probe) {
                        entry.lexical_exact = None;
                    }
                }
            }
            self.entries.push(WinDirEntry {
                orig_path: probe.orig_path,
                lexical_exact: Some(probe.lexical_exact),
                lexical_ci: probe.lexical_ci,
                exact_id: probe.exact_id,
                pending: probe.pending_chain.into_iter().next(),
                value,
            });
        }
    }

    pub(super) fn verified_pending_paths<T>(
        registry: &parking_lot::Mutex<WinDirRegistry<T>>,
        probe: &DirIdentityProbe,
    ) -> Vec<PathBuf> {
        let candidates = registry.lock().pending_candidates(probe);
        if let Some(id) = probe.exact_id {
            return candidates
                .into_iter()
                .filter(|p| probe_exact_dir_id(p) == Some(id))
                .collect();
        }
        let Some(nearest) = probe.pending_chain.first() else {
            return Vec::new();
        };
        candidates
            .into_iter()
            .filter(|p| {
                probe_exact_dir_id(p).is_none() && probe_pending_chain(p).0.first() == Some(nearest)
            })
            .collect()
    }

    fn probe_exact_dir_id(path: &Path) -> Option<StableFileId> {
        #[cfg(test)]
        assert!(
            !super::tests::ON_WORKER.get(),
            "dir identity probe on the async worker"
        );
        open_dir_read_attrs(path)
            .and_then(|f| file_identity(&f))
            .and_then(|id| id.stable_id())
            .ok()
    }

    fn open_dir_read_attrs(path: &Path) -> io::Result<File> {
        std::fs::OpenOptions::new()
            .access_mode(FILE_READ_ATTRIBUTES)
            .share_mode(SHARE_ALL)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)
    }

    fn probe_pending_chain(path: &Path) -> (Vec<PendingDirKey>, bool) {
        let Ok(abs) = std::path::absolute(path) else {
            return (Vec::new(), false);
        };
        let mut chain = Vec::new();
        let mut parent_case_sensitive = false;
        let mut tail_rev: Vec<OsString> = Vec::new();
        let mut cur = abs.as_path();
        while let Some(name) = cur.file_name() {
            tail_rev.push(name.to_os_string());
            let Some(parent) = cur.parent() else {
                break;
            };
            if !parent.as_os_str().is_empty()
                && let Ok(anc_file) = open_dir_read_attrs(parent)
                && let Ok(anc_id) = file_identity(&anc_file).and_then(|id| id.stable_id())
            {
                let case_sensitive =
                    crate::win_path::dir_is_case_sensitive(&anc_file).unwrap_or(false);
                if chain.is_empty() {
                    parent_case_sensitive = case_sensitive;
                }
                let tail = tail_rev
                    .iter()
                    .rev()
                    .map(|part| {
                        if case_sensitive {
                            part.encode_wide().collect()
                        } else {
                            crate::win_path::fold_ordinal_wide(part)
                        }
                    })
                    .collect();
                chain.push(PendingDirKey {
                    ancestor: anc_id,
                    tail,
                });
            }
            cur = parent;
        }
        (chain, parent_case_sensitive)
    }

    pub(super) fn probe_dir_identity(path: &Path) -> DirIdentityProbe {
        let exact_id = probe_exact_dir_id(path);
        let (pending_chain, parent_case_sensitive) = probe_pending_chain(path);
        DirIdentityProbe {
            orig_path: std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf()),
            lexical_exact: crate::win_path::path_key_exact(path),
            lexical_ci: crate::path_key(path),
            exact_id,
            parent_case_sensitive,
            pending_chain,
        }
    }

    #[repr(C)]
    struct UnicodeString {
        length: u16,
        maximum_length: u16,
        buffer: *mut u16,
    }

    #[repr(C)]
    struct ObjectAttributes {
        length: u32,
        root_directory: H,
        object_name: *mut UnicodeString,
        attributes: u32,
        security_descriptor: H,
        security_quality_of_service: H,
    }

    #[repr(C)]
    #[derive(Default)]
    struct FileStandardInfo {
        allocation_size: i64,
        end_of_file: i64,
        number_of_links: u32,
        delete_pending: u8,
        directory: u8,
    }

    const _: () = assert!(
        size_of::<FileStandardInfo>() == 24
            && offset_of!(FileStandardInfo, number_of_links) == 16
            && offset_of!(FileStandardInfo, delete_pending) == 20
    );

    #[repr(C)]
    struct FileFullDirInfo {
        next_entry_offset: u32,
        file_index: u32,
        creation_time: i64,
        last_access_time: i64,
        last_write_time: i64,
        change_time: i64,
        end_of_file: i64,
        allocation_size: i64,
        file_attributes: u32,
        file_name_length: u32,
        ea_size: u32,
        file_name: [u16; 1],
    }

    const _: () = assert!(
        offset_of!(FileFullDirInfo, file_attributes) == 56
            && offset_of!(FileFullDirInfo, file_name_length) == 60
            && offset_of!(FileFullDirInfo, file_name) == 68
    );

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetFileInformationByHandleEx(f: H, class: i32, buf: H, len: u32) -> i32;
        fn SetFileInformationByHandle(f: H, class: i32, buf: *const c_void, len: u32) -> i32;
    }

    #[link(name = "ntdll")]
    unsafe extern "system" {
        fn NtCreateFile(
            h: *mut H,
            acc: u32,
            oa: *mut ObjectAttributes,
            io: *mut Iosb,
            al: *mut i64,
            at: u32,
            sh: u32,
            dp: u32,
            op: u32,
            ea: H,
            el: u32,
        ) -> i32;
        fn NtQueryDirectoryFile(
            file_handle: H,
            event: H,
            apc_routine: H,
            apc_context: H,
            io_status_block: *mut Iosb,
            file_information: H,
            length: u32,
            file_information_class: u32,
            return_single_entry: u8,
            file_name: H,
            restart_scan: u8,
        ) -> i32;
        fn RtlNtStatusToDosError(status: i32) -> u32;
    }

    fn ntstatus_to_io_error(status: i32) -> io::Error {
        match status.cast_unsigned() {
            0xC000_0034 | 0xC000_003A => io::Error::from(io::ErrorKind::NotFound),
            0xC000_0035 => io::Error::from(io::ErrorKind::AlreadyExists),
            0xC000_0022 => io::Error::from_raw_os_error(5),
            0xC000_0043 => io::Error::from_raw_os_error(32),
            0xC000_0054 | 0xC000_0055 => io::Error::from_raw_os_error(33),
            STATUS_DELETE_PENDING => io::Error::from_raw_os_error(status),
            0xC000_0103 => io::Error::from(io::ErrorKind::NotADirectory),
            0xC000_00BA => io::Error::from(io::ErrorKind::IsADirectory),
            0xC000_0033 | 0xC000_000D => io::Error::from(io::ErrorKind::InvalidInput),
            _ => {
                // SAFETY: `RtlNtStatusToDosError` is a pure status mapping call.
                let dos = unsafe { RtlNtStatusToDosError(status) };
                if dos == 317 {
                    io::Error::other(format!("NTSTATUS 0x{:08x}", status.cast_unsigned()))
                } else {
                    io::Error::from_raw_os_error(i32::try_from(dos).unwrap_or(0))
                }
            }
        }
    }

    fn is_delete_pending(err: &io::Error) -> bool {
        err.raw_os_error() == Some(STATUS_DELETE_PENDING.cast_signed())
    }

    fn is_dir_not_empty(err: &io::Error) -> bool {
        err.kind() == io::ErrorKind::DirectoryNotEmpty
            || err.raw_os_error() == Some(ERROR_DIR_NOT_EMPTY)
            || err.raw_os_error() == Some(STATUS_DIRECTORY_NOT_EMPTY.cast_signed())
    }

    pub(super) fn direct_child_name(path: &Path) -> Option<OsString> {
        if !matches!(path.components().next_back(), Some(Component::Normal(_))) {
            return None;
        }
        let name = path.file_name()?;
        let units: Vec<u16> = name.encode_wide().collect();
        if units.is_empty()
            || units == [u16::from(b'.')]
            || units == [u16::from(b'.'), u16::from(b'.')]
            || matches!(units.last(), Some(0x20 | 0x2E))
            || units.iter().any(|&u| matches!(u, 0 | 0x2F | 0x3A | 0x5C))
            || is_reserved_device_name(&name.to_string_lossy())
        {
            return None;
        }
        Some(name.to_os_string())
    }

    pub(super) fn same_dir_handle_identity(parent: &Path, root_id: StableFileId) -> bool {
        let Ok(canon) = parent.canonicalize() else {
            return false;
        };
        let Ok(opened) = open_dir_walk_no_follow(&canon) else {
            return false;
        };
        file_identity(&opened)
            .and_then(|id| id.stable_id())
            .is_ok_and(|id| id == root_id)
    }

    fn is_handle_deleted(dir: &File) -> io::Result<bool> {
        let mut info = FileStandardInfo::default();
        let len = u32::try_from(size_of::<FileStandardInfo>()).unwrap_or(0);
        // SAFETY: `dir` owns a valid handle and `info` matches `FILE_STANDARD_INFO` (24 bytes).
        let ok = unsafe {
            GetFileInformationByHandleEx(
                dir.as_raw_handle(),
                FILE_STANDARD_INFO_CLASS,
                (&raw mut info).cast(),
                len,
            )
        };
        #[cfg(test)]
        let ok = if super::tests::FAIL_DEL.take() { 0 } else { ok };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(info.number_of_links == 0 || info.delete_pending != 0)
    }

    pub(super) fn rename_into_pinned(
        source: &Path,
        root: &File,
        name: &OsStr,
        pin: Option<&super::DirectoryPin>,
    ) -> io::Result<()> {
        if is_handle_deleted(root)? {
            return Err(io::Error::other(
                "trash directory was deleted. Restart Fleet to use the new trash folder.",
            ));
        }
        let src_file = std::fs::OpenOptions::new()
            .access_mode(DELETE | FILE_READ_ATTRIBUTES | SYNCHRONIZE)
            .share_mode(SHARE_ALL)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(source)?;
        if let Some(pin) = pin {
            let current = file_identity(&src_file)?;
            if current.is_reparse_point() || current.stable_id()? != pin.id {
                return Err(io::Error::other("directory identity changed"));
            }
            pin.check_unlocked()?;
        }
        rename_handle_to(&src_file, root, name, false)
    }

    fn nt_open_child(
        dir: &File,
        name: &OsStr,
        access: u32,
        share: u32,
        case_sensitive: bool,
    ) -> io::Result<File> {
        let mut wide: Vec<u16> = name.encode_wide().collect();
        if wide.is_empty()
            || wide == [u16::from(b'.')]
            || wide == [u16::from(b'.'), u16::from(b'.')]
            || wide.iter().any(|&u| matches!(u, 0 | 0x2F | 0x5C))
        {
            return Err(io::Error::from(io::ErrorKind::InvalidInput));
        }
        let byte_len = u16::try_from(wide.len().saturating_mul(2))
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        let mut us = UnicodeString {
            length: byte_len,
            maximum_length: byte_len,
            buffer: wide.as_mut_ptr(),
        };
        let mut oa = ObjectAttributes {
            length: u32::try_from(size_of::<ObjectAttributes>()).unwrap_or(0),
            root_directory: dir.as_raw_handle(),
            object_name: &raw mut us,
            attributes: if case_sensitive {
                0
            } else {
                OBJ_CASE_INSENSITIVE
            },
            security_descriptor: null_mut(),
            security_quality_of_service: null_mut(),
        };
        let mut iosb: Iosb = [0; 2];
        let mut raw: H = null_mut();
        let desired = access | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
        let opts = FILE_FLAG_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT;
        // SAFETY: `dir`, `oa`, and `us` remain alive for the duration of `NtCreateFile`.
        let status = unsafe {
            NtCreateFile(
                &raw mut raw,
                desired,
                &raw mut oa,
                &raw mut iosb,
                null_mut(),
                0,
                share,
                FILE_OPEN,
                opts,
                null_mut(),
                0,
            )
        };
        if status < 0 {
            return Err(ntstatus_to_io_error(status));
        }
        if raw.is_null() || raw == INVALID_H {
            return Err(io::Error::other("NtCreateFile returned invalid handle"));
        }
        // SAFETY: `NtCreateFile` succeeded and returned a fresh owned kernel handle.
        Ok(unsafe { File::from_raw_handle(raw) })
    }

    fn read_dir_entries(
        dir: &File,
        mut restart: bool,
        single: bool,
    ) -> io::Result<VecDeque<(OsString, u32)>> {
        let head = offset_of!(FileFullDirInfo, file_name);
        let entry_min = size_of::<FileFullDirInfo>();
        let align = align_of::<FileFullDirInfo>().max(8);
        let mut buf = vec![0u64; if single { 128 } else { 512 }];
        loop {
            let bytes = buf.len() * size_of::<u64>();
            let cap = u32::try_from(bytes).unwrap_or(u32::MAX);
            let mut iosb: Iosb = [0; 2];
            // SAFETY: `dir` owns a valid directory handle; `buf` is 8-byte aligned for `cap` bytes.
            let status = unsafe {
                NtQueryDirectoryFile(
                    dir.as_raw_handle(),
                    null_mut(),
                    null_mut(),
                    null_mut(),
                    &raw mut iosb,
                    buf.as_mut_ptr().cast(),
                    cap,
                    NT_FILE_FULL_DIRECTORY_INFORMATION,
                    u8::from(single),
                    null_mut(),
                    u8::from(restart),
                )
            };
            let code = status.cast_unsigned();
            if matches!(code, STATUS_NO_MORE_FILES | STATUS_NO_SUCH_FILE) {
                return Ok(VecDeque::new());
            }
            if matches!(code, STATUS_BUFFER_OVERFLOW | STATUS_INFO_LENGTH_MISMATCH)
                && buf.len() < 65_536
            {
                buf.resize(buf.len().saturating_mul(2), 0);
                continue;
            }
            if status < 0 {
                return Err(ntstatus_to_io_error(status));
            }
            restart = false;
            let mut out = VecDeque::new();
            let mut off = 0usize;
            loop {
                if off.saturating_add(entry_min) > bytes || !off.is_multiple_of(align) {
                    return Err(io::Error::other("invalid directory entry alignment"));
                }
                // SAFETY: `off` is 8-byte aligned and `off + size_of::<FileFullDirInfo>() <= bytes`.
                let (next, attrs, nlen) = unsafe {
                    let e = &*buf.as_ptr().add(off / 8).cast::<FileFullDirInfo>();
                    (
                        usize::try_from(e.next_entry_offset).unwrap_or(usize::MAX),
                        e.file_attributes,
                        usize::try_from(e.file_name_length).unwrap_or(usize::MAX),
                    )
                };
                let start = off.saturating_add(head);
                if nlen == 0 || ((nlen | start) & 1) != 0 || start.saturating_add(nlen) > bytes {
                    return Err(io::Error::other("invalid directory entry name"));
                }
                // SAFETY: `start` is 2-byte aligned and `start + nlen <= bytes`.
                let wide = unsafe {
                    std::slice::from_raw_parts(buf.as_ptr().cast::<u16>().add(start / 2), nlen / 2)
                };
                if wide != [u16::from(b'.')] && wide != [u16::from(b'.'), u16::from(b'.')] {
                    out.push_back((OsString::from_wide(wide), attrs));
                }
                if next == 0 {
                    break;
                }
                off = off
                    .checked_add(next)
                    .filter(|&n| n > off && n < bytes)
                    .ok_or_else(|| io::Error::other("invalid directory entry offset"))?;
            }
            if !out.is_empty() {
                return Ok(out);
            }
        }
    }

    pub(super) fn read_dir_names_batch(
        dir: &File,
        restart: bool,
    ) -> io::Result<VecDeque<OsString>> {
        Ok(read_dir_entries(dir, restart, false)?
            .into_iter()
            .map(|(name, _)| name)
            .collect())
    }

    fn clear_readonly_by_handle(file: &File, current_attrs: u32) -> io::Result<()> {
        let next_attrs = current_attrs & !FILE_ATTRIBUTE_READONLY;
        let info = crate::win_job::FileBasicInfo {
            creation_time: 0,
            last_access_time: 0,
            last_write_time: 0,
            change_time: 0,
            file_attributes: if next_attrs == 0 {
                FILE_ATTRIBUTE_NORMAL
            } else {
                next_attrs
            },
        };
        let len = u32::try_from(size_of::<crate::win_job::FileBasicInfo>()).unwrap_or(40);
        // SAFETY: `file` owns a valid handle with `FILE_WRITE_ATTRIBUTES` and `info` matches `FILE_BASIC_INFO`.
        let ok = unsafe {
            SetFileInformationByHandle(
                file.as_raw_handle(),
                FILE_BASIC_INFO_CLASS,
                (&raw const info).cast(),
                len,
            )
        };
        if ok != 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    fn unlink_handle(file: &File) -> io::Result<()> {
        match crate::win_job::unlink_readonly_file(file) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) if matches!(e.raw_os_error().map(i32::cast_unsigned), Some(1 | 50 | 87)) => {
                match delete_handle(file) {
                    Err(e2) if e2.kind() == io::ErrorKind::NotFound => Ok(()),
                    other => other,
                }
            }
            Err(e) => Err(e),
        }
    }

    fn read_dir_single(dir: &File, started: &mut bool) -> io::Result<Option<(OsString, u32)>> {
        let restart = !*started;
        let mut entries = read_dir_entries(dir, restart, true)?;
        *started = true;
        Ok(entries.pop_front())
    }

    #[cfg(test)]
    pub(super) fn mark_legacy_delete_pending(file: &File) -> io::Result<()> {
        let flag = 1u8;
        // SAFETY: `file` owns a valid handle with `DELETE`; class `4` is `FILE_DISPOSITION_INFO` (1 byte).
        let ok = unsafe {
            SetFileInformationByHandle(file.as_raw_handle(), 4, (&raw const flag).cast(), 1)
        };
        if ok != 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    fn unlink_dir_handle(dir: &File, retry_not_empty: bool) -> io::Result<()> {
        let attempts = if retry_not_empty { 10 } else { 1 };
        for attempt in 0..attempts {
            match unlink_handle(dir) {
                Ok(()) => return Ok(()),
                Err(e) if attempt + 1 < attempts && is_dir_not_empty(&e) => {
                    std::thread::sleep(std::time::Duration::from_millis(15));
                }
                Err(e) => return Err(e),
            }
        }
        Err(io::Error::other("directory unlink retries exhausted"))
    }

    struct DirFrame {
        dir: File,
        started: bool,
        saw_delete_pending: bool,
        pending: VecDeque<(OsString, u32)>,
    }

    fn pending_budget() -> usize {
        #[cfg(test)]
        if let Some(budget) = super::tests::PENDING_BUDGET.get() {
            return budget;
        }
        MAX_ENTRIES
    }

    fn next_frame_entry(
        frame: &mut DirFrame,
        total_pending: &mut usize,
        limit_err: &'static str,
    ) -> io::Result<Option<(OsString, u32)>> {
        if frame.pending.is_empty() {
            let restart = !frame.started;
            frame.started = true;
            let batch = read_dir_entries(&frame.dir, restart, false)?;
            if total_pending.saturating_add(batch.len()) > pending_budget() {
                return Err(io::Error::other(limit_err));
            }
            *total_pending += batch.len();
            frame.pending = batch;
        }
        let item = frame.pending.pop_front();
        if item.is_some() {
            *total_pending = total_pending.saturating_sub(1);
        }
        Ok(item)
    }

    fn descend_into_dir(stack: &mut Vec<DirFrame>, total_pending: &mut usize, child: File) {
        if let Some(parent) = stack.last_mut() {
            *total_pending = total_pending.saturating_sub(parent.pending.len());
            parent.pending.clear();
            parent.started = false;
        }
        stack.push(DirFrame {
            dir: child,
            started: false,
            saw_delete_pending: false,
            pending: VecDeque::new(),
        });
    }

    #[derive(Debug)]
    struct AttemptAbort(&'static str);
    impl std::fmt::Display for AttemptAbort {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }
    impl std::error::Error for AttemptAbort {}
    fn abort_err(kind: io::ErrorKind, msg: &'static str) -> io::Error {
        io::Error::new(kind, AttemptAbort(msg))
    }
    fn is_attempt_abort(err: &io::Error) -> bool {
        matches!(err.get_ref(), Some(e) if e.is::<AttemptAbort>())
    }
    fn pin_root_id(root_id: &mut Option<StableFileId>, sid: StableFileId) -> io::Result<()> {
        if *root_id.get_or_insert(sid) != sid {
            return Err(abort_err(io::ErrorKind::Other, "root identity changed"));
        }
        Ok(())
    }
    fn checked_file_identity(file: &File) -> io::Result<(FileIdentity, StableFileId)> {
        let id = file_identity(file).map_err(|e| abort_err(e.kind(), "file identity failed"))?;
        #[cfg(test)]
        let id = super::tests::override_id(id);
        let sid = id
            .stable_id()
            .map_err(|_| abort_err(io::ErrorKind::PermissionDenied, "missing file id"))?;
        Ok((id, sid))
    }

    enum DeleteOpen {
        Missing,
        DeletePending,
        Dir(File, StableFileId),
        Leaf(File, StableFileId),
    }

    fn open_dir_for_delete(
        parent: &File,
        name: &OsStr,
        case_sensitive: bool,
        root_id: Option<&mut Option<StableFileId>>,
    ) -> io::Result<DeleteOpen> {
        let opened = match nt_open_child(
            parent,
            name,
            DIR_DELETE_ACCESS,
            SHARE_NO_DELETE,
            case_sensitive,
        ) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(DeleteOpen::Missing),
            Err(e) if is_delete_pending(&e) => return Ok(DeleteOpen::DeletePending),
            Err(orig_err) if orig_err.kind() == io::ErrorKind::PermissionDenied => {
                let fb = match nt_open_child(
                    parent,
                    name,
                    DELETE | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                    SHARE_NO_DELETE,
                    case_sensitive,
                ) {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        return Ok(DeleteOpen::Missing);
                    }
                    Err(e) if is_delete_pending(&e) => return Ok(DeleteOpen::DeletePending),
                    result => result?,
                };
                let (id, stable_id) = checked_file_identity(&fb)?;
                if let Some(slot) = root_id {
                    pin_root_id(slot, stable_id)?;
                }
                if id.is_reparse_point() || !id.is_dir() {
                    return Ok(DeleteOpen::Leaf(fb, stable_id));
                }
                return Err(orig_err);
            }
            result => result?,
        };
        let (id, stable_id) = checked_file_identity(&opened)?;
        if let Some(slot) = root_id {
            pin_root_id(slot, stable_id)?;
        }
        if id.is_reparse_point() || !id.is_dir() {
            Ok(DeleteOpen::Leaf(opened, stable_id))
        } else {
            Ok(DeleteOpen::Dir(opened, stable_id))
        }
    }

    pub(super) fn delete_at(
        parent: &File,
        name: &OsStr,
        case_sensitive: bool,
        root_id: &mut Option<StableFileId>,
    ) -> io::Result<()> {
        let root_dir = match open_dir_for_delete(parent, name, case_sensitive, Some(root_id))? {
            DeleteOpen::Missing => return Ok(()),
            DeleteOpen::DeletePending => {
                return Err(io::Error::from_raw_os_error(
                    STATUS_DELETE_PENDING.cast_signed(),
                ));
            }
            DeleteOpen::Leaf(entry, _) => {
                if checked_file_identity(&entry)?.0.is_reparse_point() {
                    return unlink_handle(&entry);
                }
                return Err(io::Error::from(io::ErrorKind::NotADirectory));
            }
            DeleteOpen::Dir(dir, _) => dir,
        };

        let limit = MAX_OPEN_DIRS;
        #[cfg(test)]
        let limit = if name == "at-limit" { 1 } else { limit };
        let mut stack = vec![DirFrame {
            dir: root_dir,
            started: false,
            saw_delete_pending: false,
            pending: VecDeque::new(),
        }];
        let mut total_pending = 0usize;

        while !stack.is_empty() {
            let depth = stack.len();
            let next = next_frame_entry(
                &mut stack[depth - 1],
                &mut total_pending,
                "directory cleanup pending queue full",
            )?;
            let Some((child_name, attrs)) = next else {
                if let Some(frame) = stack.pop() {
                    unlink_dir_handle(&frame.dir, frame.saw_delete_pending)?;
                }
                continue;
            };
            let is_dir_hint = (attrs & FILE_ATTRIBUTE_DIRECTORY) != 0
                && (attrs & FILE_ATTRIBUTE_REPARSE_POINT) == 0;
            if !is_dir_hint {
                #[cfg(test)]
                super::tests::swap_file_to_dir();
                #[cfg(test)]
                if super::tests::REMOVE_FIRST.take()
                    && let Ok(vanished) = nt_open_child(
                        &stack[depth - 1].dir,
                        &child_name,
                        DELETE | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                        SHARE_ALL,
                        true,
                    )
                {
                    let _ = unlink_handle(&vanished);
                }
                let child = match nt_open_child(
                    &stack[depth - 1].dir,
                    &child_name,
                    DELETE | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                    SHARE_NO_DELETE,
                    true,
                ) {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                    Err(e) if is_delete_pending(&e) => {
                        stack[depth - 1].saw_delete_pending = true;
                        continue;
                    }
                    result => result?,
                };
                let (cid, first_id) = checked_file_identity(&child)?;
                if cid.is_reparse_point() || !cid.is_dir() {
                    unlink_handle(&child)?;
                    continue;
                }
                if depth >= limit {
                    return Err(io::Error::other("directory cleanup depth exceeded"));
                }
                drop(child);
                #[cfg(test)]
                let reopened = super::tests::swap_on_reopen().map_or_else(
                    || open_dir_for_delete(&stack[depth - 1].dir, &child_name, true, None),
                    Err,
                );
                #[cfg(not(test))]
                let reopened = open_dir_for_delete(&stack[depth - 1].dir, &child_name, true, None);
                match reopened {
                    Ok(DeleteOpen::Leaf(leaf, lid)) if lid == first_id => unlink_handle(&leaf)?,
                    Ok(DeleteOpen::Dir(sub, did)) if did == first_id => {
                        descend_into_dir(&mut stack, &mut total_pending, sub);
                    }
                    Ok(_) => return Err(abort_err(io::ErrorKind::Other, "entry identity changed")),
                    Err(e) if is_attempt_abort(&e) => return Err(e),
                    Err(e) => return Err(abort_err(e.kind(), "entry check failed")),
                }
                continue;
            }
            if depth >= limit {
                let child = match nt_open_child(
                    &stack[depth - 1].dir,
                    &child_name,
                    DELETE | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                    SHARE_NO_DELETE,
                    true,
                ) {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                    Err(e) if is_delete_pending(&e) => {
                        stack[depth - 1].saw_delete_pending = true;
                        continue;
                    }
                    result => result?,
                };
                let (cid, _) = checked_file_identity(&child)?;
                if cid.is_dir() && !cid.is_reparse_point() {
                    return Err(io::Error::other("directory cleanup depth exceeded"));
                }
                unlink_handle(&child)?;
                continue;
            }
            match open_dir_for_delete(&stack[depth - 1].dir, &child_name, true, None)? {
                DeleteOpen::Missing => {}
                DeleteOpen::DeletePending => stack[depth - 1].saw_delete_pending = true,
                DeleteOpen::Leaf(child, _) => unlink_handle(&child)?,
                DeleteOpen::Dir(child, _) => {
                    #[cfg(test)]
                    super::tests::try_move_open_dir();
                    descend_into_dir(&mut stack, &mut total_pending, child);
                }
            }
        }
        Ok(())
    }

    fn repair_readonly_file(parent: &File, name: &OsStr, case_sensitive: bool) -> io::Result<()> {
        let opened = nt_open_child(
            parent,
            name,
            DELETE | FILE_READ_ATTRIBUTES | FILE_WRITE_ATTRIBUTES | SYNCHRONIZE,
            SHARE_NO_DELETE,
            case_sensitive,
        )
        .or_else(|e| {
            if is_delete_pending(&e) {
                return Err(e);
            }
            nt_open_child(
                parent,
                name,
                DELETE | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                SHARE_NO_DELETE,
                case_sensitive,
            )
        });
        let Ok(file) = opened else {
            return Ok(());
        };
        let (id, _) = checked_file_identity(&file)?;
        if id.is_reparse_point() || id.is_dir() || (id.attributes & FILE_ATTRIBUTE_READONLY) == 0 {
            return Ok(());
        }
        #[cfg(test)]
        super::tests::swap_before_repair();
        if id.links > 1 {
            let _ = crate::win_job::unlink_readonly_file(&file);
        } else {
            let _ = clear_readonly_by_handle(&file, id.attributes);
        }
        Ok(())
    }

    fn clear_dir_readonly(dir: &File, attrs: u32) {
        if (attrs & FILE_ATTRIBUTE_READONLY) == 0 {
            return;
        }
        #[cfg(test)]
        super::tests::swap_before_repair();
        if let Ok(rw) = reopen_dir_handle_no_follow(
            dir,
            FILE_READ_ATTRIBUTES | FILE_WRITE_ATTRIBUTES | SYNCHRONIZE,
            SHARE_NO_DELETE,
        ) {
            let _ = clear_readonly_by_handle(&rw, attrs);
        }
    }

    struct RepairFrame {
        dir: File,
        started: bool,
    }

    pub(super) fn repair_at(
        parent: &File,
        name: &OsStr,
        case_sensitive: bool,
        root_id: &mut Option<StableFileId>,
    ) -> io::Result<()> {
        #[cfg(test)]
        if super::tests::FAIL_REPAIR.take() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let root_dir = match nt_open_child(
            parent,
            name,
            DIR_WALK_ACCESS,
            SHARE_NO_DELETE,
            case_sensitive,
        ) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(orig_err) if orig_err.kind() == io::ErrorKind::PermissionDenied => {
                // Metadata-only fallback classifies the entry without mutating attributes.
                let fb = match nt_open_child(
                    parent,
                    name,
                    FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                    SHARE_NO_DELETE,
                    case_sensitive,
                ) {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
                    result => result?,
                };
                let (id, sid) = checked_file_identity(&fb)?;
                pin_root_id(root_id, sid)?;
                if id.is_reparse_point() {
                    return Ok(());
                }
                if !id.is_dir() {
                    return Err(io::Error::from(io::ErrorKind::NotADirectory));
                }
                return Err(orig_err);
            }
            result => result?,
        };
        let (id, sid) = checked_file_identity(&root_dir)?;
        pin_root_id(root_id, sid)?;
        if id.is_reparse_point() {
            return Ok(());
        }
        if !id.is_dir() {
            return Err(io::Error::from(io::ErrorKind::NotADirectory));
        }
        clear_dir_readonly(&root_dir, id.attributes);

        let limit = MAX_OPEN_DIRS;
        #[cfg(test)]
        let limit = if name == "at-limit" { 1 } else { limit };
        let mut stack = vec![RepairFrame {
            dir: root_dir,
            started: false,
        }];

        while !stack.is_empty() {
            let depth = stack.len();
            let frame = &mut stack[depth - 1];
            let Some((child_name, attrs)) = read_dir_single(&frame.dir, &mut frame.started)? else {
                stack.pop();
                continue;
            };
            if (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
                continue;
            }
            if (attrs & FILE_ATTRIBUTE_DIRECTORY) != 0 {
                if depth >= limit {
                    if let Ok(child) = nt_open_child(
                        &stack[depth - 1].dir,
                        &child_name,
                        FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                        SHARE_NO_DELETE,
                        true,
                    ) && let Ok(cid) = file_identity(&child)
                        && cid.is_dir()
                        && !cid.is_reparse_point()
                    {
                        return Err(io::Error::other("directory cleanup depth exceeded"));
                    }
                    continue;
                }
                let Ok(child) = nt_open_child(
                    &stack[depth - 1].dir,
                    &child_name,
                    DIR_WALK_ACCESS,
                    SHARE_NO_DELETE,
                    true,
                ) else {
                    continue;
                };
                let (cid, _) = checked_file_identity(&child)?;
                if cid.is_reparse_point() || !cid.is_dir() {
                    continue;
                }
                clear_dir_readonly(&child, cid.attributes);
                stack.push(RepairFrame {
                    dir: child,
                    started: false,
                });
            } else {
                // Directory listings cache attributes per link; inspect live attributes on the opened handle.
                repair_readonly_file(&stack[depth - 1].dir, &child_name, true)?;
            }
        }
        Ok(())
    }

    pub(super) fn remove_at(
        parent: &File,
        name: &OsStr,
        case_sensitive: bool,
        mut root_id: Option<StableFileId>,
    ) -> io::Result<()> {
        const ERROR_SHARING_VIOLATION: i32 = 32;
        const ERROR_LOCK_VIOLATION: i32 = 33;
        const ERROR_ACCESS_DENIED: i32 = 5;
        let mut repaired = false;
        for attempt in 0..=10 {
            let result = if cfg!(test) && attempt == 0 && name == "force-repair" {
                Err(io::ErrorKind::PermissionDenied.into())
            } else {
                delete_at(parent, name, case_sensitive, &mut root_id)
            };
            match result {
                Ok(()) => return Ok(()),
                Err(e) if is_attempt_abort(&e) => return Err(e),
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(e)
                    if attempt < 9
                        && (matches!(
                            e.raw_os_error(),
                            Some(ERROR_SHARING_VIOLATION | ERROR_LOCK_VIOLATION)
                        ) || is_delete_pending(&e)
                            || is_dir_not_empty(&e)) =>
                {
                    #[cfg(test)]
                    super::tests::swap_root_on_retry();
                    std::thread::sleep(std::time::Duration::from_millis(15));
                }
                Err(e)
                    if attempt < 10 && e.kind() == io::ErrorKind::PermissionDenied && !repaired =>
                {
                    repaired = true;
                    if let Err(re) = repair_at(parent, name, case_sensitive, &mut root_id)
                        && is_attempt_abort(&re)
                    {
                        return Err(re);
                    }
                }
                Err(e) if attempt < 9 && e.raw_os_error() == Some(ERROR_ACCESS_DENIED) => {
                    std::thread::sleep(std::time::Duration::from_millis(15));
                }
                Err(e) => return Err(e),
            }
        }
        Err(io::Error::other("remove_dir_all retries exhausted"))
    }
}

#[cfg(all(test, windows))]
fn make_tree_writable(root: &Path) -> io::Result<()> {
    let name = win_reaper::direct_child_name(root).ok_or(io::ErrorKind::InvalidInput)?;
    let parent = root
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    match pin_root(parent) {
        Ok(dir) => {
            let case_sensitive = crate::win_path::dir_is_case_sensitive(&dir).unwrap_or(false);
            win_reaper::repair_at(&dir, &name, case_sensitive, &mut None)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

#[cfg(not(any(unix, windows)))]
fn make_tree_writable(root: &Path) -> io::Result<()> {
    let mut stack = vec![root.to_owned()];
    while let Some(p) = stack.pop() {
        let Ok(meta) = std::fs::symlink_metadata(&p) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        let mut perm = meta.permissions();
        if perm.readonly() {
            #[expect(
                clippy::permissions_set_readonly_false,
                reason = "fallback repair path"
            )]
            perm.set_readonly(false);
            let _ = std::fs::set_permissions(&p, perm);
        }
        if meta.is_dir()
            && let Ok(rd) = std::fs::read_dir(&p)
        {
            for entry in rd.flatten() {
                if stack.len() >= MAX_ENTRIES {
                    return Err(io::Error::other("directory repair stack full"));
                }
                stack.push(entry.path());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;

    async fn bounded<T>(future: impl Future<Output = T>) -> T {
        tokio::time::timeout(std::time::Duration::from_secs(30), future)
            .await
            .expect("reaper operation timed out")
    }

    thread_local! {
        pub(super) static FAIL_SCAN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        pub(super) static MISS_DESTINATION: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    #[cfg(any(unix, windows))]
    thread_local! {
        pub(super) static FAIL_REPAIR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        pub(super) static REMOVE_FIRST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        pub(super) static ON_WORKER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    #[cfg(unix)]
    thread_local! {
        static SWAP: std::cell::Cell<Option<(PathBuf, PathBuf)>> = const { std::cell::Cell::new(None) };
        pub(super) static DENY_CHMOD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    #[cfg(windows)]
    enum WinSwap {
        DirToJunction { entry: PathBuf, outside: PathBuf },
        FileToHardLink { entry: PathBuf, external: PathBuf },
    }

    #[cfg(windows)]
    thread_local! {
        static WIN_SWAP: std::cell::Cell<Option<WinSwap>> = const { std::cell::Cell::new(None) };
        static WIN_SWAP_ERR: std::cell::Cell<Option<i32>> = const { std::cell::Cell::new(None) };
        static WIN_DELETE_MOVE: std::cell::Cell<Option<(PathBuf, PathBuf)>> = const { std::cell::Cell::new(None) };
        static WIN_DELETE_MOVE_ERR: std::cell::Cell<Option<i32>> = const { std::cell::Cell::new(None) };
        pub(super) static PENDING_BUDGET: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
        static WIN_FILE_TO_DIR: std::cell::Cell<Option<PathBuf>> = const { std::cell::Cell::new(None) };
        static WIN_REOPEN_SWAP: std::cell::Cell<Option<(PathBuf, PathBuf, Option<i32>)>> = const { std::cell::Cell::new(None) };
        static WIN_ROOT_SWAP: std::cell::Cell<Option<(std::fs::File, PathBuf, PathBuf)>> = const { std::cell::Cell::new(None) };
        pub(super) static ZERO_ID_OVERRIDE: std::cell::Cell<Option<(usize, u64, u128)>> = const { std::cell::Cell::new(None) };
        pub(super) static FAIL_DEL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    #[cfg(windows)]
    pub(super) fn override_id(
        mut id: fleet_core::win_fs::FileIdentity,
    ) -> fleet_core::win_fs::FileIdentity {
        match ZERO_ID_OVERRIDE.take() {
            Some((0, v, f)) => (id.volume_serial, id.file_id) = (v, f),
            Some((s, v, f)) => ZERO_ID_OVERRIDE.set(Some((s - 1, v, f))),
            None => {}
        }
        id
    }
    #[cfg(windows)]
    pub(super) fn swap_file_to_dir() {
        if let Some(path) = WIN_FILE_TO_DIR.take() {
            std::fs::remove_file(&path).unwrap();
            std::fs::create_dir(&path).unwrap();
        }
    }
    #[cfg(windows)]
    pub(super) fn swap_on_reopen() -> Option<io::Error> {
        let (victim, repl, err) = WIN_REOPEN_SWAP.take()?;
        std::fs::remove_dir(&victim).unwrap();
        if !repl.as_os_str().is_empty() {
            std::fs::rename(&repl, &victim).unwrap();
        }
        err.map(io::Error::from_raw_os_error)
    }
    #[cfg(windows)]
    pub(super) fn swap_root_on_retry() {
        if let Some((held, entry, repl)) = WIN_ROOT_SWAP.take() {
            drop(held);
            std::fs::rename(&entry, entry.with_extension("moved")).unwrap();
            std::fs::rename(&repl, &entry).unwrap();
        }
    }

    #[cfg(windows)]
    pub(super) fn try_move_open_dir() {
        if let Some((from, to)) = WIN_DELETE_MOVE.take() {
            let err = std::fs::rename(&from, &to)
                .err()
                .and_then(|e| e.raw_os_error());
            WIN_DELETE_MOVE_ERR.set(err);
        }
    }

    #[cfg(windows)]
    pub(super) fn swap_before_repair() {
        match WIN_SWAP.take() {
            Some(WinSwap::DirToJunction { entry, outside }) => {
                match std::fs::rename(&entry, entry.with_extension("moved")) {
                    Ok(()) => {
                        WIN_SWAP_ERR.set(None);
                        crate::win_test_util::create_ntfs_junction(&entry, &outside).unwrap();
                    }
                    Err(e) => WIN_SWAP_ERR.set(e.raw_os_error()),
                }
            }
            Some(WinSwap::FileToHardLink { entry, external }) => {
                match std::fs::rename(&entry, entry.with_extension("moved")) {
                    Ok(()) => {
                        WIN_SWAP_ERR.set(None);
                        std::fs::hard_link(&external, &entry).unwrap();
                    }
                    Err(e) => WIN_SWAP_ERR.set(e.raw_os_error()),
                }
            }
            None => {}
        }
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn repair_error_still_retries_deletion() {
        let tmp = tempfile::tempdir().unwrap();
        let entry = tmp.path().join("force-repair");
        build_tree(&entry);
        FAIL_REPAIR.set(true);
        remove_dir_all_repairing(&entry).unwrap();
        assert!(!FAIL_REPAIR.take());
        assert!(!entry.exists());
    }

    #[cfg(unix)]
    #[test]
    fn unknown_file_at_depth_limit_is_a_leaf() {
        let tmp = tempfile::tempdir().unwrap();
        let entry = tmp.path().join("at-limit");
        std::fs::create_dir(&entry).unwrap();
        std::fs::write(entry.join("file"), b"data").unwrap();
        walk_at(&pin_root(tmp.path()).unwrap(), OsStr::new("at-limit"), true).unwrap();
        remove_dir_all_repairing(&entry).unwrap();
        assert!(!entry.exists());
    }

    #[tokio::test(start_paused = true)]
    async fn failed_resume_retries_before_idle() {
        let tmp = tempfile::tempdir().unwrap();
        let entry = tmp.path().join("pending");
        build_tree(&entry);
        let reaper = Reaper::new(tmp.path(), 1);
        FAIL_SCAN.set(true);
        reaper.defer_sweep(None);
        bounded(reaper.wait_idle()).await;
        assert!(!FAIL_SCAN.take());
        assert!(!entry.exists());
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn missing_destination_does_not_hide_existing_checkout() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("source");
        let trash = tmp.path().join("trash");
        build_tree(&source);
        MISS_DESTINATION.set(true);
        assert!(
            bounded(crate::worktree::trash_path(&source, &trash))
                .await
                .is_err()
        );
        assert!(!MISS_DESTINATION.take());
        assert!(source.is_dir());
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn move_preserves_trash_open_error_kind() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("source");
        std::fs::create_dir(&source).unwrap();
        let dest = tmp.path().join("missing/entry");
        let error = bounded(rename_into_trash(&source, &dest))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        assert!(source.is_dir());
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn missing_child_does_not_stop_removal() {
        let tmp = tempfile::tempdir().unwrap();
        let entry = tmp.path().join("entry");
        build_tree(&entry);
        std::fs::write(entry.join("h"), b"z").unwrap();
        REMOVE_FIRST.set(true);
        remove_dir_all_repairing(&entry).unwrap();
        assert!(!REMOVE_FIRST.take());
        assert!(!entry.exists());
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn first_enqueue_opens_trash_off_the_async_worker() {
        let tmp = tempfile::tempdir().unwrap();
        let reaper = Reaper::new(tmp.path(), 1);
        let entry = tmp.path().join("entry");
        build_tree(&entry);
        ON_WORKER.set(true);
        assert!(bounded(reaper.enqueue(entry.clone())).await);
        ON_WORKER.set(false);
        bounded(reaper.wait_idle()).await;
        assert!(!entry.exists());
    }

    #[cfg(unix)]
    pub(super) fn first_delete(name: &OsStr) -> io::Result<()> {
        if name == "force-repair" {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(())
    }

    #[cfg(unix)]
    pub(super) fn swap_before_chmod() {
        if let Some((entry, outside)) = SWAP.take() {
            std::fs::rename(&entry, entry.with_extension("moved")).unwrap();
            std::os::unix::fs::symlink(outside, entry).unwrap();
        }
    }

    #[cfg(unix)]
    #[test]
    fn repair_does_not_follow_a_replaced_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let entry = tmp.path().join("entry");
        let outside = tmp.path().join("outside");
        let nested = outside.join("nested");
        for dir in [&entry, &outside, &nested] {
            std::fs::create_dir(dir).unwrap();
        }
        for dir in [&entry, &outside, &nested] {
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o500)).unwrap();
        }
        SWAP.set(Some((entry.clone(), outside.clone())));
        let _ = walk_at(&pin_root(tmp.path()).unwrap(), OsStr::new("entry"), true);
        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        let after = (mode(&outside), mode(&nested));
        std::fs::set_permissions(&outside, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(entry.is_symlink());
        assert_eq!(after, (0o500, 0o500));
    }

    #[tokio::test]
    async fn full_queue_leaves_excess_trash_for_a_later_sweep() {
        let tmp = tempfile::tempdir().unwrap();
        let trash = tmp.path().join("trash");
        std::fs::create_dir(&trash).unwrap();
        let reaper = Reaper::new(&trash, 1);
        for index in 0..4096 {
            assert!(bounded(reaper.enqueue(trash.join(index.to_string()))).await);
        }
        let source = tmp.path().join("checkout");
        let extra = trash.join("extra");
        build_tree(&source);
        std::fs::rename(&source, &extra).unwrap();
        assert!(!bounded(reaper.enqueue(extra.clone())).await);
        assert_eq!(reaper.stats().queued, 4096);
        assert_eq!(reaper.inner.state.lock().known.len(), 4096);
        assert!(extra.is_dir());
        bounded(reaper.wait_idle()).await;
        assert!(!extra.exists());
    }

    #[cfg(unix)]
    #[test]
    fn readable_child_chmod_denied_still_retries_delete() {
        let tmp = tempfile::tempdir().unwrap();
        let entry = tmp.path().join("force-repair");
        let empty = entry.join("empty");
        std::fs::create_dir_all(&empty).unwrap();
        for dir in [&entry, &empty] {
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o500)).unwrap();
        }
        DENY_CHMOD.set(true);
        remove_dir_all_repairing(&entry).unwrap();
        assert!(!DENY_CHMOD.take());
        assert!(!entry.exists());
    }

    #[cfg(unix)]
    #[test]
    fn removes_partial_mirror_under_linked_repos() {
        let tmp = tempfile::tempdir().unwrap();
        let repos = tmp.path().join("repos");
        let target = tmp.path().join("target");
        std::fs::create_dir(&target).unwrap();
        std::os::unix::fs::symlink(&target, &repos).unwrap();
        let mirror = repos.join("force-repair");
        build_tree(&mirror);
        std::fs::set_permissions(&mirror, std::fs::Permissions::from_mode(0o500)).unwrap();
        remove_dir_all_repairing(&mirror).unwrap();
        assert!(repos.is_symlink());
        assert!(!target.join("force-repair").exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn enqueue_and_sweep_keep_the_original_trash_handle() {
        let tmp = tempfile::tempdir().unwrap();
        let trash = tmp.path().join("trash");
        let target = tmp.path().join("target");
        let moved = tmp.path().join("moved");
        build_tree(&target.join("force-repair"));
        build_tree(&target.join("swept"));
        std::os::unix::fs::symlink(&target, &trash).unwrap();
        let reaper = Reaper::new(&trash, 1);
        assert!(bounded(reaper.enqueue(trash.join("force-repair"))).await);
        std::fs::rename(&target, &moved).unwrap();
        build_tree(&target.join("force-repair"));
        build_tree(&target.join("other"));
        bounded(reaper.wait_idle()).await;
        assert!(!moved.join("force-repair").exists());
        assert_eq!(bounded(reaper.sweep_existing()).await.unwrap(), 1);
        bounded(reaper.wait_idle()).await;
        assert!(!moved.join("swept").exists());
        let source = tmp.path().join("checkout");
        build_tree(&source);
        let dest = bounded(crate::worktree::trash_path(&source, &trash))
            .await
            .unwrap()
            .unwrap();
        assert!(moved.join(dest.file_name().unwrap()).is_dir());
        assert!(!dest.exists());
        assert!(target.join("force-repair/g").is_file());
        assert!(target.join("other/g").is_file());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn repairs_entries_under_a_symlinked_trash_root() {
        let tmp = tempfile::tempdir().unwrap();
        let target = tmp.path().join("target");
        let trash = tmp.path().join("trash");
        let entry = trash.join("force-repair");
        std::fs::create_dir(&target).unwrap();
        std::os::unix::fs::symlink(&target, &trash).unwrap();
        build_tree(&entry);
        std::os::unix::fs::symlink(tmp.path(), entry.join("link")).unwrap();
        std::fs::set_permissions(&entry, std::fs::Permissions::from_mode(0o500)).unwrap();
        let reaper = Reaper::new(&trash, 1);
        assert!(bounded(reaper.enqueue(entry.clone())).await);
        bounded(reaper.wait_idle()).await;
        assert!(!entry.exists());
        assert!(trash.is_symlink());
        assert_eq!(reaper.stats().failed_total, 0);
    }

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
        assert_eq!(bounded(reaper.sweep_existing()).await.unwrap(), 10);
        bounded(reaper.wait_idle()).await;
        assert_eq!(std::fs::read_dir(&trash).unwrap().count(), 0);
        let s = reaper.stats();
        assert_eq!(
            (s.deleted_total, s.failed_total, s.queued, s.active),
            (10, 0, 0, 0)
        );
    }

    #[cfg(unix)]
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
        assert!(bounded(reaper.enqueue(entry.clone())).await);
        bounded(reaper.wait_idle()).await;
        assert!(!entry.exists());
        assert_eq!(reaper.stats().failed_total, 0);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn repairs_readonly_files() {
        let tmp = tempfile::tempdir().unwrap();
        let trash = tmp.path().join("trash");
        let entry = trash.join("sealed");
        build_tree(&entry);
        let file = entry.join("a/b/f");
        let mut perm = std::fs::metadata(&file).unwrap().permissions();
        perm.set_readonly(true);
        std::fs::set_permissions(&file, perm).unwrap();
        let reaper = Reaper::new(&trash, 2);
        assert!(bounded(reaper.enqueue(entry.clone())).await);
        bounded(reaper.wait_idle()).await;
        assert!(!entry.exists());
        assert_eq!(reaper.stats().failed_total, 0);
    }

    #[cfg(windows)]
    #[test]
    fn repairing_never_traverses_ntfs_directory_junctions() {
        let tmp = tempfile::tempdir().unwrap();
        let external = tmp.path().join("external");
        std::fs::create_dir_all(&external).unwrap();
        let external_file = external.join("protected.txt");
        std::fs::write(&external_file, b"keep").unwrap();
        let mut ext_perm = std::fs::metadata(&external_file).unwrap().permissions();
        ext_perm.set_readonly(true);
        std::fs::set_permissions(&external_file, ext_perm).unwrap();

        let entry = tmp.path().join("trash").join("entry");
        build_tree(&entry);
        let ro = entry.join("a/b/f");
        let mut perm = std::fs::metadata(&ro).unwrap().permissions();
        perm.set_readonly(true);
        std::fs::set_permissions(&ro, perm).unwrap();

        let junction = entry.join("link-out");
        crate::win_test_util::create_ntfs_junction(&junction, &external).unwrap();

        make_tree_writable(&entry).unwrap();
        assert!(
            !std::fs::metadata(&ro).unwrap().permissions().readonly(),
            "internal read-only file must become writable"
        );
        assert!(
            std::fs::metadata(&external_file)
                .unwrap()
                .permissions()
                .readonly(),
            "external read-only file must stay read-only"
        );

        remove_dir_all_repairing(&entry).unwrap();
        assert!(!entry.exists());
        assert!(external_file.exists());
        assert!(
            std::fs::metadata(&external_file)
                .unwrap()
                .permissions()
                .readonly(),
            "external read-only file must remain untouched"
        );
    }

    #[cfg(windows)]
    fn set_readonly(path: &Path, readonly: bool) {
        let mut perm = std::fs::metadata(path).unwrap().permissions();
        perm.set_readonly(readonly);
        std::fs::set_permissions(path, perm).unwrap();
    }

    #[cfg(windows)]
    fn is_readonly(path: &Path) -> bool {
        std::fs::metadata(path).unwrap().permissions().readonly()
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_enqueue_and_sweep_keep_the_original_trash_handle() {
        let tmp = tempfile::tempdir().unwrap();
        let trash = tmp.path().join("trash");
        let target = tmp.path().join("target");
        let moved = tmp.path().join("moved");
        build_tree(&target.join("force-repair"));
        build_tree(&target.join("swept"));
        crate::win_test_util::create_ntfs_junction(&trash, &target).unwrap();

        let reaper = Reaper::new(&trash, 1);
        assert!(bounded(reaper.enqueue(trash.join("force-repair"))).await);
        std::fs::rename(&target, &moved).unwrap();
        build_tree(&target.join("force-repair"));
        build_tree(&target.join("other"));
        bounded(reaper.wait_idle()).await;
        assert!(!moved.join("force-repair").exists());
        assert_eq!(bounded(reaper.sweep_existing()).await.unwrap(), 1);
        bounded(reaper.wait_idle()).await;
        assert!(!moved.join("swept").exists());

        let source = tmp.path().join("checkout");
        build_tree(&source);
        let dest = bounded(crate::worktree::trash_path(&source, &trash))
            .await
            .unwrap()
            .unwrap();
        assert!(moved.join(dest.file_name().unwrap()).is_dir());
        assert!(!dest.exists());
        assert!(target.join("force-repair/g").is_file());
        assert!(target.join("other/g").is_file());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_enqueue_refuses_case_only_sibling_on_case_sensitive_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let cs_root = tmp.path().join("cs");
        std::fs::create_dir(&cs_root).unwrap();
        if crate::win_test_util::set_dir_case_sensitive(&cs_root).is_err() {
            return;
        }
        let lower_trash = cs_root.join("trash");
        let upper_trash = cs_root.join("TRASH");
        std::fs::create_dir(&lower_trash).unwrap();
        std::fs::create_dir(&upper_trash).unwrap();
        let _ = crate::win_test_util::set_dir_case_sensitive(&lower_trash);

        let upper_secret = upper_trash.join("secret");
        build_tree(&upper_secret);
        let lower_same = lower_trash.join("secret");
        build_tree(&lower_same);

        let reaper = Reaper::new(&lower_trash, 1);
        assert!(!bounded(reaper.enqueue(upper_secret.clone())).await);
        bounded(reaper.wait_idle()).await;
        assert!(upper_secret.join("g").is_file());
        assert!(lower_same.join("g").is_file());

        let lower_a = lower_trash.join("entry");
        let upper_a = lower_trash.join("ENTRY");
        build_tree(&lower_a);
        build_tree(&upper_a);
        assert!(bounded(reaper.enqueue(lower_a.clone())).await);
        assert!(bounded(reaper.enqueue(upper_a.clone())).await);
        bounded(reaper.wait_idle()).await;
        assert!(!lower_a.exists());
        assert!(!upper_a.exists());
    }

    #[cfg(windows)]
    #[test]
    fn windows_repair_pins_handles_against_directory_and_file_swaps() {
        let tmp = tempfile::tempdir().unwrap();
        let (outside, entry) = (tmp.path().join("outside"), tmp.path().join("entry"));
        std::fs::create_dir(&outside).unwrap();
        std::fs::create_dir(&entry).unwrap();
        let outside_dir_file = outside.join("kept.txt");
        std::fs::write(&outside_dir_file, b"keep").unwrap();
        for p in [&outside_dir_file, &outside, &entry] {
            set_readonly(p, true);
        }
        WIN_SWAP.set(Some(WinSwap::DirToJunction {
            entry: entry.clone(),
            outside: outside.clone(),
        }));
        make_tree_writable(&entry).unwrap();
        assert!(WIN_SWAP.take().is_none() && is_readonly(&outside));
        assert_eq!(WIN_SWAP_ERR.take(), Some(32));
        assert!(!is_readonly(&entry) && is_readonly(&outside_dir_file));
        assert!(!entry.with_extension("moved").exists());
        set_readonly(&outside, false);

        let (seed, tree) = (tmp.path().join("seed.pack"), tmp.path().join("tree"));
        std::fs::write(&seed, b"seed").unwrap();
        std::fs::create_dir(&tree).unwrap();
        let solo = tree.join("solo.txt");
        std::fs::write(&solo, b"solo").unwrap();
        for p in [&seed, &solo] {
            set_readonly(p, true);
        }
        WIN_SWAP.set(Some(WinSwap::FileToHardLink {
            entry: solo.clone(),
            external: seed.clone(),
        }));
        make_tree_writable(&tree).unwrap();
        assert!(WIN_SWAP.take().is_none() && is_readonly(&seed));
        assert_eq!(WIN_SWAP_ERR.take(), Some(32));
        assert!(!is_readonly(&solo));
        assert!(!solo.with_extension("moved").exists());
    }

    #[cfg(windows)]
    #[test]
    fn windows_delete_blocks_concurrent_rename_out_of_trash() {
        let tmp = tempfile::tempdir().unwrap();
        let entry = tmp.path().join("trash").join("entry");
        let sub = entry.join("sub");
        let escaped = tmp.path().join("escaped");
        std::fs::create_dir_all(&sub).unwrap();
        std::fs::write(sub.join("data.txt"), b"payload").unwrap();

        WIN_DELETE_MOVE.set(Some((sub.clone(), escaped.clone())));
        remove_dir_all_repairing(&entry).unwrap();
        assert!(WIN_DELETE_MOVE.take().is_none());
        assert_eq!(WIN_DELETE_MOVE_ERR.take(), Some(32));
        assert!(!escaped.exists());
        assert!(!entry.exists());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_reaper_rejects_trailing_dot_space_and_reserved_names() {
        use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};

        let tmp = tempfile::tempdir().unwrap();
        let trash = tmp.path().join("trash");
        std::fs::create_dir(&trash).unwrap();
        let real = trash.join("foo");
        build_tree(&real);

        let surrogate_nul = {
            let mut units: Vec<u16> = std::ffi::OsStr::new("NUL.").encode_wide().collect();
            units.push(0xD800);
            trash.join(OsString::from_wide(&units))
        };
        let invalid = [
            trash.join("foo."),
            trash.join("foo "),
            trash.join("CON"),
            trash.join("NUL.txt"),
            surrogate_nul,
        ];

        let reaper = Reaper::new(&trash, 1);
        let src = tmp.path().join("src");
        build_tree(&src);
        for bad in &invalid {
            assert!(!bounded(reaper.enqueue(bad.clone())).await);
            assert_eq!(
                bounded(rename_into_trash(&src, bad))
                    .await
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(
                remove_dir_all_repairing(bad).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
        bounded(reaper.wait_idle()).await;
        assert!(real.join("g").is_file());
        assert!(src.join("g").is_file());

        // Crash recovery sweep still cleans pre-existing literal NT-named entries.
        let nt_trash = tmp.path().join("nt_trash");
        std::fs::create_dir(&nt_trash).unwrap();
        let verb = PathBuf::from(format!(
            r"\\?\{}\literal.",
            crate::strip_verbatim_path(&nt_trash).display()
        ));
        std::fs::create_dir(&verb).unwrap();
        let nt_reaper = Reaper::new(&nt_trash, 1);
        assert_eq!(bounded(nt_reaper.sweep_existing()).await.unwrap(), 1);
        bounded(nt_reaper.wait_idle()).await;
        assert!(!verb.exists());
    }

    #[cfg(windows)]
    #[test]
    fn windows_depth_limit_allows_boundary_leaf_and_rejects_nested_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let leaf_entry = tmp.path().join("at-limit");
        std::fs::create_dir(&leaf_entry).unwrap();
        std::fs::write(leaf_entry.join("file"), b"data").unwrap();
        make_tree_writable(&leaf_entry).unwrap();
        remove_dir_all_repairing(&leaf_entry).unwrap();
        assert!(!leaf_entry.exists());

        let deep_entry = tmp.path().join("at-limit");
        let deep_file = deep_entry.join("nested").join("deep.txt");
        std::fs::create_dir_all(deep_file.parent().unwrap()).unwrap();
        std::fs::write(&deep_file, b"keep").unwrap();
        let repair_err = make_tree_writable(&deep_entry).unwrap_err();
        assert!(repair_err.to_string().contains("depth exceeded"));
        let delete_err = remove_dir_all_repairing(&deep_entry).unwrap_err();
        assert!(delete_err.to_string().contains("depth exceeded"));
        assert!(deep_file.is_file());
    }

    #[cfg(windows)]
    #[test]
    fn windows_large_nested_tree_deletes_within_pending_budget() {
        let tmp = tempfile::tempdir().unwrap();
        let entry = tmp.path().join("nested-budget");
        let mut cur = entry.clone();
        for level in 0..5 {
            std::fs::create_dir_all(&cur).unwrap();
            for idx in 0..9 {
                std::fs::write(cur.join(format!("f-{level}-{idx}.txt")), b"x").unwrap();
            }
            cur = cur.join(format!("d{level}"));
        }
        std::fs::create_dir_all(&cur).unwrap();
        std::fs::write(cur.join("leaf.txt"), b"y").unwrap();

        PENDING_BUDGET.set(Some(25));
        let repair_res = make_tree_writable(&entry);
        let delete_res = remove_dir_all_repairing(&entry);
        PENDING_BUDGET.set(None);
        repair_res.unwrap();
        delete_res.unwrap();
        assert!(!entry.exists());
    }

    #[cfg(windows)]
    #[test]
    fn windows_delete_pending_child_allows_sibling_removal_and_retries_parent() {
        use std::os::windows::fs::OpenOptionsExt as _;

        let tmp = tempfile::tempdir().unwrap();
        let entry = tmp.path().join("pending-child");
        std::fs::create_dir(&entry).unwrap();
        let pending_file = entry.join("00_pending.txt");
        let sibling_a = entry.join("99_sibling_a.txt");
        std::fs::write(&pending_file, b"hold").unwrap();
        std::fs::write(&sibling_a, b"remove").unwrap();

        let held = std::fs::OpenOptions::new()
            .access_mode(fleet_core::win_fs::DELETE | fleet_core::win_fs::FILE_READ_ATTRIBUTES)
            .share_mode(fleet_core::win_fs::SHARE_ALL)
            .open(&pending_file)
            .unwrap();
        win_reaper::mark_legacy_delete_pending(&held).unwrap();

        let parent = pin_root(tmp.path()).unwrap();
        let name = std::ffi::OsStr::new("pending-child");
        let first_err = win_reaper::delete_at(&parent, name, false, &mut None).unwrap_err();
        assert_eq!(first_err.kind(), io::ErrorKind::DirectoryNotEmpty);
        assert!(!sibling_a.exists());

        let sibling_b = entry.join("99_sibling_b.txt");
        std::fs::write(&sibling_b, b"remove-b").unwrap();
        let watch_b = sibling_b.clone();
        let releaser = std::thread::spawn(move || {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while watch_b.exists() && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
            drop(held);
        });

        win_reaper::delete_at(&parent, name, false, &mut None).unwrap();
        releaser.join().unwrap();
        assert!(!entry.exists());
    }

    #[cfg(windows)]
    #[test]
    fn windows_shared_reaper_reconciles_case_aliases_and_separates_case_sensitive_siblings() {
        let tmp = tempfile::tempdir().unwrap();
        let norm_parent = tmp.path().join("NormBase");
        std::fs::create_dir(&norm_parent).unwrap();
        let upper = norm_parent.join("SharedTrash");
        let lower = tmp.path().join("normbase").join("sharedtrash");

        let (before_a, before_b) = (Reaper::shared(&upper, 2), Reaper::shared(&lower, 2));
        assert!(Arc::ptr_eq(&before_a.inner, &before_b.inner));
        std::fs::create_dir(&upper).unwrap();
        let after = Reaper::shared(&lower, 2);
        assert!(Arc::ptr_eq(&before_a.inner, &after.inner));
        drop((before_a, before_b, after));

        let (live_a, live_b) = (Reaper::shared(&upper, 2), Reaper::shared(&lower, 2));
        assert!(Arc::ptr_eq(&live_a.inner, &live_b.inner));
        drop((live_a, live_b));

        let cs_parent = tmp.path().join("cs_shared");
        std::fs::create_dir(&cs_parent).unwrap();
        if crate::win_test_util::set_dir_case_sensitive(&cs_parent).is_err() {
            return;
        }
        let (cs_lo, cs_hi) = (cs_parent.join("trash"), cs_parent.join("TRASH"));
        let (m_a, m_b) = (Reaper::shared(&cs_lo, 2), Reaper::shared(&cs_hi, 2));
        assert!(!Arc::ptr_eq(&m_a.inner, &m_b.inner));
        drop((m_a, m_b));

        std::fs::create_dir(&cs_lo).unwrap();
        std::fs::create_dir(&cs_hi).unwrap();
        let (e_a, e_b) = (Reaper::shared(&cs_lo, 2), Reaper::shared(&cs_hi, 2));
        assert!(!Arc::ptr_eq(&e_a.inner, &e_b.inner));
    }

    #[cfg(windows)]
    #[test]
    fn windows_standalone_cleanup_rejects_regular_file_root() {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("mirror-file");
        std::fs::write(&file, b"keep-me").unwrap();
        set_readonly(&file, true);

        assert_eq!(
            make_tree_writable(&file).unwrap_err().kind(),
            io::ErrorKind::NotADirectory
        );
        assert!(is_readonly(&file));

        assert_eq!(
            remove_dir_all_repairing(&file).unwrap_err().kind(),
            io::ErrorKind::NotADirectory
        );
        assert_eq!(std::fs::read(&file).unwrap(), b"keep-me");
        assert!(is_readonly(&file));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_async_trash_identity_probes_run_off_async_worker() {
        let tmp = tempfile::tempdir().unwrap();
        let trash = tmp.path().join("Trash");
        let alias = tmp.path().join("trash");
        std::fs::create_dir(&trash).unwrap();
        let (src_a, src_b) = (tmp.path().join("src_a"), tmp.path().join("src_b"));
        build_tree(&src_a);
        build_tree(&src_b);

        ON_WORKER.set(true);
        let shared_a = bounded(Reaper::shared_async(&trash, 2)).await;
        let shared_b = bounded(Reaper::shared_async(&alias, 2)).await;
        let first = bounded(rename_into_trash(&src_a, &trash.join("a"))).await;
        let second = bounded(rename_into_trash(&src_b, &alias.join("b"))).await;
        ON_WORKER.set(false);
        assert!(Arc::ptr_eq(&shared_a.inner, &shared_b.inner));
        first.unwrap();
        second.unwrap();
        assert!(trash.join("a/g").is_file() && trash.join("b/g").is_file());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_shared_reaper_enqueues_through_junction_alias() {
        let tmp = tempfile::tempdir().unwrap();
        let trash_real = tmp.path().join("trash_real");
        let trash_alias = tmp.path().join("trash_alias");
        std::fs::create_dir(&trash_real).unwrap();
        crate::win_test_util::create_ntfs_junction(&trash_alias, &trash_real).unwrap();

        let r1 = Reaper::shared(&trash_real, 1);
        let r2 = Reaper::shared(&trash_alias, 1);
        assert!(Arc::ptr_eq(&r1.inner, &r2.inner));

        let src = tmp.path().join("checkout");
        build_tree(&src);
        let dst = bounded(crate::worktree::trash_path(&src, &trash_alias))
            .await
            .unwrap()
            .unwrap();
        assert!(bounded(r2.enqueue(dst)).await);
        bounded(r2.wait_idle()).await;
        assert_eq!(std::fs::read_dir(&trash_real).unwrap().count(), 0);
    }

    #[cfg(windows)]
    #[test]
    fn windows_shared_reaper_keeps_identity_across_parent_and_trash_creation() {
        let tmp = tempfile::tempdir().unwrap();
        let nested_trash = tmp.path().join("NestedParent").join("NestedTrash");
        let lower_alias = tmp.path().join("nestedparent").join("nestedtrash");

        let before = Reaper::shared(&nested_trash, 2);
        std::fs::create_dir_all(&nested_trash).unwrap();
        let after_exact = Reaper::shared(&nested_trash, 2);
        let after_alias = Reaper::shared(&lower_alias, 2);
        assert!(Arc::ptr_eq(&before.inner, &after_exact.inner));
        assert!(Arc::ptr_eq(&before.inner, &after_alias.inner));

        let cs_parent = tmp.path().join("CsParent");
        let (cs_lower, cs_upper) = (cs_parent.join("trash"), cs_parent.join("TRASH"));
        let cs_before = Reaper::shared(&cs_lower, 2);
        std::fs::create_dir(&cs_parent).unwrap();
        if crate::win_test_util::set_dir_case_sensitive(&cs_parent).is_ok() {
            let cs_upper_miss = Reaper::shared(&cs_upper, 2);
            assert!(!Arc::ptr_eq(&cs_before.inner, &cs_upper_miss.inner));
            let cs_lower_miss = Reaper::shared(&cs_lower, 2);
            assert!(Arc::ptr_eq(&cs_before.inner, &cs_lower_miss.inner));
            std::fs::create_dir(&cs_upper).unwrap();
            let cs_upper_reaper = Reaper::shared(&cs_upper, 2);
            assert!(!Arc::ptr_eq(&cs_before.inner, &cs_upper_reaper.inner));
            assert!(Arc::ptr_eq(&cs_upper_miss.inner, &cs_upper_reaper.inner));
            std::fs::create_dir(&cs_lower).unwrap();
            let cs_lower_after = Reaper::shared(&cs_lower, 2);
            assert!(Arc::ptr_eq(&cs_before.inner, &cs_lower_after.inner));
            assert!(!Arc::ptr_eq(&cs_lower_after.inner, &cs_upper_reaper.inner));

            let (src_a, src_b) = (tmp.path().join("sa"), tmp.path().join("sb"));
            for (s, dst) in [(&src_a, "sub"), (&src_b, "SUB")] {
                std::fs::create_dir_all(s.join("trash")).unwrap();
                std::fs::rename(s, cs_parent.join(dst)).unwrap();
            }
            let (t_a, t_b) = (cs_parent.join("sub/trash"), cs_parent.join("SUB/trash"));
            let (r_lex, r_other) = (Reaper::new(&t_a, 1), Reaper::shared(&t_b, 1));
            assert!(!Arc::ptr_eq(&r_lex.inner.root, &r_other.inner.root));
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_shared_reaper_isolates_replaced_trash_dir_from_pinned_handle() {
        let tmp = tempfile::tempdir().unwrap();
        let trash = tmp.path().join("Trash");
        let moved = tmp.path().join("MovedTrash");

        let r1 = Reaper::shared(&trash, 1);
        std::fs::create_dir(&trash).unwrap();
        let initial = trash.join("initial");
        build_tree(&initial);
        assert!(bounded(r1.enqueue(initial)).await);
        bounded(r1.wait_idle()).await;

        std::fs::rename(&trash, &moved).unwrap();
        std::fs::create_dir(&trash).unwrap();

        let r2 = Reaper::shared(&trash, 1);
        let r3 = Reaper::shared(tmp.path().join("trash"), 1);
        let r_old = Reaper::shared(&moved, 1);
        assert!(!Arc::ptr_eq(&r1.inner, &r2.inner));
        assert!(Arc::ptr_eq(&r2.inner, &r3.inner));
        assert!(Arc::ptr_eq(&r1.inner, &r_old.inner));

        let old_entry = moved.join("old_entry");
        let src = tmp.path().join("checkout_new");
        let new_entry = trash.join("new_entry");
        build_tree(&old_entry);
        build_tree(&src);
        bounded(rename_into_trash(&src, &new_entry)).await.unwrap();
        assert!(new_entry.join("g").is_file());
        assert!(!moved.join("new_entry").exists());
        assert!(bounded(r2.enqueue(new_entry.clone())).await);
        bounded(r2.wait_idle()).await;
        assert!(!new_entry.exists());
        assert!(old_entry.join("g").is_file());

        let pre = tmp.path().join("PreTrash");
        let pre_moved = tmp.path().join("PreMoved");
        std::fs::create_dir(&pre).unwrap();
        let r_pre = Reaper::shared(&pre, 1);
        std::fs::rename(&pre, &pre_moved).unwrap();
        std::fs::create_dir(&pre).unwrap();
        let pre_src = tmp.path().join("pre_src");
        let pre_entry = pre.join("e");
        build_tree(&pre_src);
        bounded(rename_into_trash(&pre_src, &pre_entry))
            .await
            .unwrap();
        assert!(pre_entry.join("g").is_file());
        assert!(!bounded(r_pre.enqueue(pre_entry.clone())).await);
        assert!(r_pre.inner.root.get().is_none());
        let r_pre_new = Reaper::shared(&pre, 1);
        assert!(!Arc::ptr_eq(&r_pre.inner, &r_pre_new.inner));
        assert!(bounded(r_pre_new.enqueue(pre_entry.clone())).await);
        bounded(r_pre_new.wait_idle()).await;
        assert!(!pre_entry.exists());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_deleted_trash_root_stays_pinned_until_dropped() {
        let tmp = tempfile::tempdir().unwrap();
        let trash = tmp.path().join("Trash");
        std::fs::create_dir(&trash).unwrap();
        let r1 = Reaper::shared(&trash, 2);
        assert_eq!(bounded(r1.sweep_existing()).await.unwrap(), 0);
        let weak_root = Arc::downgrade(&r1.inner.root);
        let weak_inner = Arc::downgrade(&r1.inner);

        remove_dir_all_repairing(&trash).unwrap();
        std::fs::create_dir(&trash).unwrap();

        let r2 = bounded(Reaper::shared_async(&trash, 2)).await;
        let alias = tmp.path().join("trash");
        let r_alias = Reaper::shared(&alias, 2);
        let src = tmp.path().join("checkout");
        let dst = trash.join("entry");
        build_tree(&src);
        let msg = "Restart Fleet to use the new trash folder";
        for p in [&dst, &alias.join("entry")] {
            let e = bounded(rename_checked(&src, p, None)).await;
            assert!(e.unwrap_err().to_string().contains(msg));
        }
        assert!(src.join("g").is_file() && !dst.exists());
        assert!(Arc::ptr_eq(&r1.inner, &r2.inner) && Arc::ptr_eq(&r1.inner, &r_alias.inner));
        drop((r1, r2, r_alias));
        assert_eq!(weak_root.strong_count() + weak_inner.strong_count(), 0);
        let r_fresh = Reaper::shared(&trash, 2);
        bounded(rename_checked(&src, &dst, None)).await.unwrap();
        assert!(!src.exists() && dst.join("g").is_file());
        assert!(bounded(r_fresh.enqueue(dst.clone())).await);
        bounded(r_fresh.wait_idle()).await;
        assert!(!dst.exists());
        std::fs::rename(&trash, tmp.path().join("moved")).unwrap();
        std::fs::create_dir(&trash).unwrap();
        for _ in 0..2 {
            FAIL_DEL.set(true);
            assert!(Arc::ptr_eq(
                &r_fresh.inner,
                &Reaper::shared(&trash, 2).inner
            ));
            assert!(!FAIL_DEL.take());
        }
    }

    #[cfg(windows)]
    #[test]
    fn remove_dir_all_keeps_hardlinked_seed_readonly() {
        let tmp = tempfile::tempdir().unwrap();
        let seed_dir = tmp.path().join("seed");
        let entry = tmp.path().join("trash").join("mirror-1");
        std::fs::create_dir_all(&seed_dir).unwrap();
        std::fs::create_dir_all(&entry).unwrap();

        let seed_obj = seed_dir.join("obj.pack");
        std::fs::write(&seed_obj, b"seed-object").unwrap();
        let trash_link = entry.join("obj.pack");
        std::fs::hard_link(&seed_obj, &trash_link).unwrap();
        let mut seed_perm = std::fs::metadata(&seed_obj).unwrap().permissions();
        seed_perm.set_readonly(true);
        std::fs::set_permissions(&seed_obj, seed_perm).unwrap();

        let solo = entry.join("solo.txt");
        std::fs::write(&solo, b"solo").unwrap();
        let mut solo_perm = std::fs::metadata(&solo).unwrap().permissions();
        solo_perm.set_readonly(true);
        std::fs::set_permissions(&solo, solo_perm).unwrap();

        // Exercise make_tree_writable directly: multiply-linked seed objects
        // must stay read-only while single-link files in trash become writable.
        make_tree_writable(&entry).unwrap();
        assert!(seed_obj.exists());
        assert!(
            std::fs::metadata(&seed_obj)
                .unwrap()
                .permissions()
                .readonly(),
            "hard-linked seed object must remain read-only"
        );
        assert!(!trash_link.exists());
        assert!(!std::fs::metadata(&solo).unwrap().permissions().readonly());

        remove_dir_all_repairing(&entry).unwrap();
        assert!(!entry.exists());
        assert!(seed_obj.exists());
        assert!(
            std::fs::metadata(&seed_obj)
                .unwrap()
                .permissions()
                .readonly(),
            "hard-linked seed object must remain read-only"
        );

        remove_dir_all_repairing(&seed_dir).unwrap();
    }

    #[cfg(windows)]
    #[test]
    fn windows_reopen_root_swap_and_zero_id_abort_attempt() {
        use std::{fs, os::windows::fs::OpenOptionsExt as _};

        let tmp = tempfile::tempdir().unwrap();
        let mk = |d: &Path, f: &str, b: &[u8]| {
            fs::create_dir(d).unwrap();
            fs::write(d.join(f), b).unwrap();
        };
        for (tag, swap, err_code) in [("a", true, None), ("b", true, Some(5)), ("c", false, None)] {
            let (entry, repl) = (tmp.path().join(tag), tmp.path().join(format!("{tag}r")));
            let victim = entry.join("v");
            mk(&entry, "v", b"f");
            mk(&repl, "keep.txt", b"keep");
            WIN_FILE_TO_DIR.set(Some(victim.clone()));
            let next = if swap { repl } else { PathBuf::new() };
            WIN_REOPEN_SWAP.set(Some((victim.clone(), next, err_code)));
            let err = remove_dir_all_repairing(&entry).unwrap_err();
            assert!(WIN_FILE_TO_DIR.take().is_none() && WIN_REOPEN_SWAP.take().is_none());
            assert!(err.raw_os_error().is_none());
            if swap {
                assert_eq!(fs::read(victim.join("keep.txt")).unwrap(), b"keep");
            }
        }
        let (entry, repl) = (tmp.path().join("root"), tmp.path().join("root_r"));
        mk(&entry, "h", b"h");
        mk(&repl, "keep.txt", b"keep");
        let h = fs::OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(entry.join("h"));
        WIN_ROOT_SWAP.set(Some((h.unwrap(), entry.clone(), repl)));
        let err = remove_dir_all_repairing(&entry).unwrap_err();
        assert!(WIN_ROOT_SWAP.take().is_none() && err.raw_os_error().is_none());
        assert_eq!(fs::read(entry.join("keep.txt")).unwrap(), b"keep");

        let zero = tmp.path().join("zero");
        mk(&zero, "ro.txt", b"ro");
        let ro = zero.join("ro.txt");
        let mut perm = fs::metadata(&ro).unwrap().permissions();
        perm.set_readonly(true);
        fs::set_permissions(&ro, perm).unwrap();
        let (parent, name) = (pin_root(tmp.path()).unwrap(), std::ffi::OsStr::new("zero"));
        let want = (io::ErrorKind::PermissionDenied, None);
        for skip in [0, 1] {
            for (v, f) in [(0, 1), (1, 0)] {
                ZERO_ID_OVERRIDE.set(Some((skip, v, f)));
                let e1 = remove_dir_all_repairing(&zero).unwrap_err();
                ZERO_ID_OVERRIDE.set(Some((skip, v, f)));
                let e2 = win_reaper::repair_at(&parent, name, false, &mut None).unwrap_err();
                assert_eq!((e1.kind(), e1.raw_os_error()), want);
                assert_eq!((e2.kind(), e2.raw_os_error()), want);
                assert_eq!(fs::read(&ro).unwrap(), b"ro");
                assert!(fs::metadata(&ro).unwrap().permissions().readonly());
            }
        }
        assert!(ZERO_ID_OVERRIDE.take().is_none());
        remove_dir_all_repairing(&zero).unwrap();
    }

    #[tokio::test]
    async fn refuses_paths_outside_trash_and_dedups() {
        let tmp = tempfile::tempdir().unwrap();
        let trash = tmp.path().join("trash");
        std::fs::create_dir_all(&trash).unwrap();
        let outside = tmp.path().join("precious");
        std::fs::create_dir_all(&outside).unwrap();
        let reaper = Reaper::new(&trash, 1);
        assert!(!bounded(reaper.enqueue(outside.clone())).await);
        assert!(!bounded(reaper.enqueue(trash.join("x").join("y"))).await);
        assert!(outside.exists());
        let entry = trash.join("e");
        build_tree(&entry);
        assert!(bounded(reaper.enqueue(entry.clone())).await);
        assert!(!bounded(reaper.enqueue(entry)).await);
        bounded(reaper.wait_idle()).await;
    }

    #[tokio::test]
    async fn missing_trash_dir_sweeps_to_zero() {
        let tmp = tempfile::tempdir().unwrap();
        let reaper = Reaper::new(tmp.path().join("nope"), 2);
        assert_eq!(bounded(reaper.sweep_existing()).await.unwrap(), 0);
        bounded(reaper.wait_idle()).await;
    }
}
