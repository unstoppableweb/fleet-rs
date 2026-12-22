//! Background deletion of trashed checkouts.
//!
//! [`crate::worktree::remove`] only *renames* a checkout into the trash
//! directory (O(1)). The [`Reaper`] deletes what is there with bounded
//! concurrency, and [`Reaper::sweep_existing`] resumes after a crash.

use std::collections::{HashMap, HashSet, VecDeque};
#[cfg(unix)]
use std::ffi::OsStr;
use std::io;
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Weak};

use parking_lot::Mutex;
use tokio::sync::Notify;

const MAX_ENTRIES: usize = 4096;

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

#[cfg(not(unix))]
type Scan = tokio::fs::ReadDir;

#[derive(Debug)]
struct Inner {
    trash_dir: PathBuf,
    #[cfg(unix)]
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
    /// A reaper for `trash_dir` that deletes at most `concurrency` entries
    /// at once. Nothing runs until entries are enqueued or swept.
    #[must_use]
    pub fn new(trash_dir: impl Into<PathBuf>, concurrency: usize) -> Self {
        let trash_dir = trash_dir.into();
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
        not(unix),
        expect(
            clippy::unused_async,
            clippy::unused_async_trait_impl,
            reason = "Unix awaits open_trash; non-Unix targets share the async signature"
        )
    )]
    pub async fn enqueue(&self, entry: PathBuf) -> bool {
        #[cfg(windows)]
        let inside_trash = entry.file_name().is_some()
            && entry
                .parent()
                .is_some_and(|p| fleet_core::win_fs::path_eq_ci(p, self.inner.trash_dir.as_path()));
        #[cfg(not(windows))]
        let inside_trash =
            entry.file_name().is_some() && entry.parent() == Some(self.inner.trash_dir.as_path());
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

    fn try_enqueue(&self, entry: PathBuf) -> Result<bool, PathBuf> {
        let spawn_worker = {
            let mut st = self.inner.state.lock();
            let key = crate::path_key(&entry);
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
        #[cfg(not(unix))]
        {
            tokio::fs::read_dir(self.trash_dir()).await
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
        #[cfg(not(unix))]
        {
            let entry = scan.next_entry().await?;
            Ok(entry.map(|entry| self.trash_dir().join(entry.file_name())))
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
        #[cfg(unix)]
        let remove = {
            let owner = Arc::clone(&inner);
            move || remove_trash_entry(&owner, &target)
        };
        #[cfg(not(unix))]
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
            st.known.remove(&crate::path_key(&path));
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
    remove_at(root, name)
}

#[cfg(unix)]
fn pin_root(path: &Path) -> io::Result<std::fs::File> {
    #[cfg(test)]
    assert!(!tests::ON_WORKER.get(), "root open on the async worker");
    fleet_core::attachment::paths::open_directory(&path.canonicalize()?)
}

#[cfg(unix)]
fn shared_root(path: &Path) -> Arc<TrashRoot> {
    static ROOTS: LazyLock<Mutex<HashMap<PathBuf, Weak<TrashRoot>>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));
    let mut roots = ROOTS.lock();
    if let Some(root) = roots.get(path).and_then(Weak::upgrade) {
        return root;
    }
    roots.retain(|_, weak| weak.strong_count() > 0);
    let root = Arc::new(TrashRoot::new());
    roots.insert(path.to_owned(), Arc::downgrade(&root));
    root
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

pub async fn rename_into_trash(src: &Path, dst: &Path) -> io::Result<()> {
    #[cfg(test)]
    if tests::MISS_DESTINATION.take() {
        return Err(io::ErrorKind::NotFound.into());
    }
    #[cfg(not(unix))]
    {
        tokio::fs::rename(src, dst).await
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
            rustix::fs::renameat(rustix::fs::CWD, source, root.as_ref(), name).map_err(Into::into)
        })
        .await?
    }
}

/// `remove_dir_all` that, on `PermissionDenied`, updates owner permissions on
/// the tree and retries (plus bounded Windows sharing-violation retries). A
/// missing path counts as success.
#[cfg(not(unix))]
pub(crate) fn remove_dir_all_repairing(path: &Path) -> io::Result<()> {
    remove_with_repair(path, || make_tree_writable(path))
}

#[cfg(not(unix))]
fn remove_with_repair(path: &Path, repair: impl Fn() -> io::Result<()>) -> io::Result<()> {
    #[cfg(not(windows))]
    {
        match std::fs::remove_dir_all(path) {
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                let _ = repair();
                std::fs::remove_dir_all(path)
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            other => other,
        }
    }
    #[cfg(windows)]
    {
        const ERROR_SHARING_VIOLATION: i32 = 32;
        const ERROR_LOCK_VIOLATION: i32 = 33;
        const ERROR_ACCESS_DENIED: i32 = 5;
        let mut repaired = false;
        for attempt in 0..=10 {
            let result = if cfg!(test) && attempt == 0 && path.ends_with("force-repair") {
                Err(io::ErrorKind::PermissionDenied.into())
            } else {
                std::fs::remove_dir_all(path)
            };
            match result {
                Ok(()) => return Ok(()),
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(e)
                    if attempt < 9
                        && matches!(
                            e.raw_os_error(),
                            Some(ERROR_SHARING_VIOLATION | ERROR_LOCK_VIOLATION)
                        ) =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(15));
                }
                Err(e) if e.kind() == io::ErrorKind::PermissionDenied && !repaired => {
                    repaired = true;
                    let _ = repair();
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
        Ok(dir) => remove_at(&dir, name),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

#[cfg(unix)]
fn remove_at(parent: &std::fs::File, name: &OsStr) -> io::Result<()> {
    let delete = || walk_at(parent, name, false);
    #[cfg(test)]
    let first = tests::first_delete(name).and_then(|()| delete());
    #[cfg(not(test))]
    let first = delete();
    match first {
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => {
            let _ = walk_at(parent, name, true);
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

#[cfg(not(unix))]
fn make_tree_writable(root: &Path) -> io::Result<()> {
    #[cfg(windows)]
    use std::os::windows::fs::{MetadataExt as _, OpenOptionsExt as _};

    #[cfg(windows)]
    const DELETE: u32 = 0x0001_0000;
    #[cfg(windows)]
    const FILE_READ_ATTRIBUTES: u32 = 0x0080;
    #[cfg(windows)]
    const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;

    let mut stack = vec![root.to_owned()];
    while let Some(p) = stack.pop() {
        let Ok(meta) = std::fs::symlink_metadata(&p) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        #[cfg(windows)]
        if (meta.file_attributes() & fleet_core::win_fs::FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            continue;
        }
        let mut perm = meta.permissions();
        if perm.readonly() {
            #[cfg(windows)]
            if !meta.is_dir() {
                let opened = std::fs::OpenOptions::new()
                    .access_mode(DELETE | FILE_READ_ATTRIBUTES)
                    .share_mode(fleet_core::win_fs::SHARE_ALL)
                    .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
                    .open(&p);
                let Ok(file) = opened else {
                    continue;
                };
                let Ok(id) = fleet_core::win_fs::file_identity(&file) else {
                    continue;
                };
                if id.is_reparse_point() || id.is_dir() {
                    continue;
                }
                if id.links > 1 {
                    let _ = crate::win_job::unlink_readonly_file(&file);
                    continue;
                }
            }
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

    #[cfg(unix)]
    thread_local! {
        pub(super) static FAIL_REPAIR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        static SWAP: std::cell::Cell<Option<(PathBuf, PathBuf)>> = const { std::cell::Cell::new(None) };
        pub(super) static DENY_CHMOD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        pub(super) static REMOVE_FIRST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        pub(super) static ON_WORKER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    #[cfg(unix)]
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

    #[cfg(windows)]
    #[test]
    fn repair_error_still_retries_deletion() {
        let tmp = tempfile::tempdir().unwrap();
        let entry = tmp.path().join("force-repair");
        build_tree(&entry);
        let attempted = std::cell::Cell::new(false);
        remove_with_repair(&entry, || {
            attempted.set(true);
            Err(io::ErrorKind::PermissionDenied.into())
        })
        .unwrap();
        assert!(attempted.get());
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

    #[cfg(unix)]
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

    #[cfg(unix)]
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

    #[cfg(unix)]
    #[test]
    fn missing_child_does_not_stop_removal() {
        let tmp = tempfile::tempdir().unwrap();
        let entry = tmp.path().join("entry");
        build_tree(&entry);
        REMOVE_FIRST.set(true);
        remove_dir_all_repairing(&entry).unwrap();
        assert!(!REMOVE_FIRST.take());
        assert!(!entry.exists());
    }

    #[cfg(unix)]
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
        use std::os::windows::process::CommandExt as _;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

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
        // Make one real file read-only so `remove_dir_all_repairing` enters `make_tree_writable`.
        let ro = entry.join("a/b/f");
        let mut perm = std::fs::metadata(&ro).unwrap().permissions();
        perm.set_readonly(true);
        std::fs::set_permissions(&ro, perm).unwrap();

        let junction = entry.join("link-out");
        let status = std::process::Command::new("cmd.exe")
            .args([
                "/c",
                "mklink",
                "/J",
                junction.to_str().unwrap(),
                external.to_str().unwrap(),
            ])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()
            .unwrap();
        assert!(status.success(), "mklink /J failed");

        // Exercise make_tree_writable directly while the junction exists: the internal
        // read-only file becomes writable while the external target stays read-only.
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
