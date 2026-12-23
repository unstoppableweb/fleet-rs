//! One filesystem watcher per mirror.
//!
//! Every worktree of a mirror keeps its git state in
//! `<mirror>/worktrees/<name>/`, so watching that directory plus `refs/` and
//! `packed-refs` covers *all* worktrees with a single watcher, and no
//! work-tree contents are ever watched.
//!
//! Cost model: on macOS this is one `FSEvents` stream per mirror. On Linux
//! `inotify` has no recursive mode, so `notify` adds one kernel watch per
//! *directory* under the watched roots (about two per worktree plus the ref
//! directories): still one watcher object, one thread and one channel per
//! mirror, but the kernel-side watch count grows with worktrees. Size
//! `fs.inotify.max_user_watches` accordingly.
//!
//! Local branch updates (`refs/heads/**`) are reported separately so consumers
//! can refresh explicit comparison-base dependents without repository-wide
//! work on every commit. Other refs and `packed-refs` produce
//! [`WatchEvent::RefsChanged`].
//!
//! # User repositories (attached worktrees)
//!
//! [`MirrorWatcher::start_repo`] watches the common directory of the *user's*
//! repository the same way, with two differences: nothing is ever created
//! there (`worktrees/` is watched only once it exists and picked up when git
//! creates it), and the main checkout's own `HEAD`/`index`/`logs/HEAD` in the
//! common directory itself are reported as the worktree named
//! [`MAIN_CHECKOUT`].
//!
//! # When a watcher is "up" (macOS)
//!
//! An `FSEvents` stream is registered with `fseventsd` asynchronously, so it is
//! not effective when the call that sets it up returns: under load a change
//! made in the next moments (seconds; 12% of writes made right after the call
//! were never reported in one measurement, none of those made 3 s later) is
//! reported by neither the stream nor, if the caller rescans "once the watcher
//! is up", the rescan. Some streams are also born dead for the directories they
//! were asked to watch while another directory in the same stream works (9-22%
//! in a stress test outside fleet, and then silent for good).
//!
//! So `start` does not return until the stream has proved itself, with probe
//! files (`.fleet-probe-<nonce>-<n>`, exact names of the current attempt only;
//! `Remove` events and files of earlier attempts or of an earlier process never
//! count) written into
//!
//! * a **control** directory the caller names, which fleet owns and which is
//!   added to the same stream. Hearing it proves the stream is live. If nothing
//!   is heard `start` keeps waiting (an overloaded `fseventsd` is slow, not
//!   dead) for at most [`WatchConfig::probe_wait`], then returns anyway;
//! * for a mirror, which fleet owns, also each watched root (`worktrees/`,
//!   `refs/`, the mirror itself). If the control directory is heard but the
//!   roots are not within [`ROOT_GRACE`], that is the dead-stream pattern: the
//!   stream is thrown away and built again, up to three times.
//!
//! A user's repository is never written to, so there only the control
//! directory is probed: that proves the stream live but cannot reveal a dead
//! repository root. The caller covers that case by rescanning until
//! [`MirrorWatcher::has_delivered`] says the stream has delivered a real
//! event for each root it depends on (tracked per [`Roots`]). A mirror whose
//! probe gave up is also rescanned. Its first real event per root includes an
//! [`WatchEvent::Overflow`] to cover changes missed before delivery began.
//! A re-watch (the stream is rebuilt when `worktrees/` is deleted and recreated)
//! is established and probed the same way, and the batch that caused it is
//! delivered, with its `Overflow` that tells the consumer to rescan, only
//! afterwards.
//!
//! Every build registers all its paths with one `commit()`, so it is one stream
//! (a `watch()` call per path would stop and rebuild the stream each time).
//! Elsewhere (`inotify`) a watch is live as soon as it is added: none of this
//! applies and `start` returns at once.
//!
//! Events are filtered to the files that matter, coalesced into a set behind
//! a mutex (the notify callback only touches that set and pokes a [`Notify`]),
//! and flushed by a timer task (trailing-edge debounce capped by `max_wait`)
//! as at most three messages per batch.

use std::borrow::Cow;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime};

use compact_str::CompactString;
use notify::event::{AccessKind, AccessMode, CreateKind, EventKind, RemoveKind};
use notify::{Event, RecommendedWatcher, RecursiveMode, Watcher as _};
use parking_lot::{Condvar, Mutex};
use tokio::sync::{Notify, mpsc};

use crate::error::GitError;

/// The name under which a user repository's main checkout is reported in
/// [`WatchEvent::WorktreesDirty`] (not a valid admin directory name, so it
/// cannot collide with a linked worktree).
pub const MAIN_CHECKOUT: &str = ".";

/// How long a stream whose control directory was heard may take to report the
/// roots too before it counts as dead.
pub const ROOT_GRACE: Duration = Duration::from_secs(5);

/// The parts of a watched directory a stream can be dead for (the dead-stream
/// pattern affects directories one by one). A set of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Roots(u8);

impl Roots {
    /// None of them.
    pub const NONE: Self = Self(0);
    /// The watched directory itself: `packed-refs`, and for a user repository
    /// the main checkout's `HEAD`, `index` and `logs/HEAD`.
    pub const COMMON: Self = Self(1);
    /// `worktrees/`: where every linked worktree keeps its git state.
    pub const WORKTREES: Self = Self(2);
    /// `refs/`.
    pub const REFS: Self = Self(4);
    /// All three.
    pub const ALL: Self = Self(7);

    /// Whether every root of `other` is in `self`.
    #[must_use]
    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    /// Whether no root is in the set.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// The root `rel`, a path relative to the watched directory, is under.
    fn of(rel: &Path) -> Self {
        match rel.components().next().and_then(|c| c.as_os_str().to_str()) {
            Some("worktrees") => Self::WORKTREES,
            Some("refs") => Self::REFS,
            _ => Self::COMMON,
        }
    }
}

impl std::ops::BitOr for Roots {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

/// Tells the probes of every watcher started with it to stop waiting (a
/// graceful shutdown must not wait out a start that is still proving its
/// stream). Clones share the flag.
#[derive(Debug, Clone, Default)]
pub struct ProbeStop(Arc<AtomicBool>);

impl ProbeStop {
    /// Makes every probe waiting on this flag return at its next check.
    pub fn stop(&self) {
        self.0.store(true, Ordering::Release);
    }

    fn is_stopped(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// What the watched directory is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Layout {
    /// A fleet-owned bare mirror: fleet may create `worktrees/`.
    Mirror,
    /// The common directory of the user's repository: read-only for fleet.
    UserRepo,
}

/// Tunables for [`MirrorWatcher`].
#[derive(Debug, Clone)]
pub struct WatchConfig {
    /// Quiet period after the last relevant filesystem event before the
    /// batch is flushed (trailing-edge debounce).
    pub debounce: Duration,
    /// Upper bound on how long a continuous storm can delay a flush, so a
    /// busy mirror still yields about one batch per `max_wait`.
    pub max_wait: Duration,
    /// Capacity of the event channel.
    pub channel_capacity: usize,
    /// The most `start` (and a re-watch) waits for a new stream to prove it
    /// delivers (see the module docs) before returning without that proof.
    /// Setting a stream up took 22-30 s on a loaded machine, so this is
    /// generous; a caller that cannot block that long starts watchers where
    /// blocking is fine. `ZERO` skips the probe.
    pub probe_wait: Duration,
    /// Ends the probes of every watcher started with a clone of it early.
    pub stop: ProbeStop,
}

impl Default for WatchConfig {
    fn default() -> Self {
        Self {
            debounce: Duration::from_millis(150),
            max_wait: Duration::from_secs(1),
            channel_capacity: 64,
            probe_wait: Duration::from_secs(30),
            stop: ProbeStop::default(),
        }
    }
}

/// A coalesced change notification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchEvent {
    /// These worktrees' admin dirs (`<mirror>/worktrees/<name>`) saw a change
    /// to `HEAD`, `index`, `ORIG_HEAD`, `MERGE_HEAD` or `logs/HEAD`, or were
    /// created/removed. Names are sorted and unique.
    WorktreesDirty(Vec<CompactString>),
    /// Remote refs or `packed-refs` changed: re-read shared tracking.
    RefsChanged,
    /// Exact non-remote refs that moved (branches, tags, stash, notes, etc.).
    /// Consumers refresh only explicit comparison-base dependents.
    LocalRefsChanged(Vec<CompactString>),
    /// Events may have been lost (OS overflow, watcher error, an unproven
    /// start, or removal of `worktrees/`): rescan everything.
    Overflow,
}

/// What a path under the mirror means.
#[derive(Debug, PartialEq, Eq)]
enum Hit {
    Worktree(CompactString),
    WorktreesRoot,
    Refs,
    LocalRef(CompactString),
}

/// Files inside an admin dir whose change marks the worktree dirty.
const WATCHED_ADMIN_FILES: &[&str] = &["HEAD", "index", "ORIG_HEAD", "MERGE_HEAD"];

fn strip_mirror_prefix<'a>(mirror: &Path, path: &'a Path) -> Option<Cow<'a, Path>> {
    if let Ok(rel) = path.strip_prefix(mirror) {
        return Some(Cow::Borrowed(rel));
    }
    #[cfg(windows)]
    {
        fleet_core::win_fs::strip_prefix_ci(path, mirror).map(Cow::Owned)
    }
    #[cfg(not(windows))]
    {
        None
    }
}

#[cfg(windows)]
fn is_verbatim_path(path: &Path) -> bool {
    use std::os::windows::ffi::OsStrExt as _;
    let mut units = path.as_os_str().encode_wide();
    matches!(
        (units.next(), units.next(), units.next(), units.next()),
        (Some(0x5C), Some(0x5C), Some(0x3F), Some(0x5C))
    )
}

#[cfg(windows)]
fn is_ref_lock_file(rel: &Path, verbatim: bool) -> bool {
    let Some(raw) = rel.to_str() else {
        return rel.extension().is_some_and(|e| e == "lock");
    };
    let leaf = if verbatim {
        raw.rsplit('\\').next().unwrap_or("")
    } else {
        rel.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("")
            .trim_end_matches(['.', ' '])
    };
    leaf.rsplit_once('.')
        .is_some_and(|(stem, ext)| !stem.is_empty() && ext == "lock")
}

#[cfg(not(windows))]
fn is_ref_lock_file(rel: &Path) -> bool {
    rel.extension().is_some_and(|e| e == "lock")
}

#[cfg(test)]
fn classify(mirror: &Path, path: &Path, layout: Layout) -> Option<Hit> {
    let rel = strip_mirror_prefix(mirror, path)?;
    classify_rel(
        &rel,
        layout,
        #[cfg(windows)]
        is_verbatim_path(path),
    )
}

fn classify_rel(rel: &Path, layout: Layout, #[cfg(windows)] verbatim: bool) -> Option<Hit> {
    let mut comps = rel.components().map(|c| c.as_os_str().to_str());
    match comps.next()?? {
        // The main checkout's git state lives in the common directory itself.
        f if layout == Layout::UserRepo
            && comps.clone().next().is_none()
            && WATCHED_ADMIN_FILES.contains(&f) =>
        {
            Some(Hit::Worktree(CompactString::from(MAIN_CHECKOUT)))
        }
        "logs" if layout == Layout::UserRepo => (comps.next() == Some(Some("HEAD"))
            && comps.next().is_none())
        .then_some(Hit::Worktree(CompactString::from(MAIN_CHECKOUT))),
        "worktrees" => {
            let Some(name) = comps.next() else {
                return Some(Hit::WorktreesRoot);
            };
            let name = name?;
            match (comps.next(), comps.next(), comps.next()) {
                (None, ..) | (Some(Some("logs")), Some(Some("HEAD")), None) => {
                    Some(Hit::Worktree(CompactString::from(name)))
                }
                (Some(Some(f)), None, _) if WATCHED_ADMIN_FILES.contains(&f) => {
                    Some(Hit::Worktree(CompactString::from(name)))
                }
                _ => None,
            }
        }
        // Local commits only wake explicit comparison-base dependents.
        "refs"
            if is_ref_lock_file(
                rel,
                #[cfg(windows)]
                verbatim,
            ) =>
        {
            None
        }
        "refs" if matches!(comps.next(), Some(Some("remotes"))) => Some(Hit::Refs),
        "refs" => {
            let raw = rel.to_str()?;
            #[cfg(windows)]
            let reference = raw.replace('\\', "/");
            #[cfg(not(windows))]
            let reference = raw;
            (reference.len() > "refs/".len()).then(|| Hit::LocalRef(CompactString::from(reference)))
        }
        "packed-refs" => comps.next().is_none().then_some(Hit::Refs),
        _ => None,
    }
}

#[derive(Debug, Default)]
struct Pending {
    dirty: HashSet<CompactString>,
    refs: bool,
    local_refs: HashSet<CompactString>,
    overflow: bool,
    rewatch: bool,
    /// An event for `worktrees/` itself (whatever it was): worth one `stat` to
    /// see whether it is still the directory the stream was built on.
    root_hit: bool,
}

impl Pending {
    fn is_empty(&self) -> bool {
        self.dirty.is_empty() && self.local_refs.is_empty() && !self.refs && !self.overflow
    }
}

/// Prefix of every file a start-up probe writes; whatever carries it is never a
/// change, whichever attempt, process or daemon wrote it.
const PROBE_PREFIX: &str = ".fleet-probe-";

/// How many streams `start` builds before giving up on one that is dead.
const ATTEMPTS: u32 = 3;

/// In `Shared::delivered`, request a rescan when a root first reports an
/// event after a mirror probe gave up. The low bits hold the proven roots.
const RESCAN_ON_FIRST_DELIVERY: u8 = 1 << 3;

/// Distinguishes the probe files of one attempt from those of any other.
static NONCE: AtomicU64 = AtomicU64::new(0);

/// How a stream looked while it was probed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Liveness {
    /// Every probe was heard.
    Live,
    /// The control directory was heard but a watched root was not, within the
    /// grace: the dead-stream pattern. Only a mirror can show it.
    Dead,
    /// Nothing was heard before the time ran out.
    Silent,
}

/// The state of the start-up probe of one watcher.
struct Probe {
    /// A directory fleet owns, outside the watched roots, in the same stream.
    control: PathBuf,
    /// The roots a dead stream goes silent for (a mirror's; empty for a user
    /// repository, which must not be written to).
    roots: Vec<PathBuf>,
    /// File-name prefix of the current attempt (`.fleet-probe-<nonce>-`).
    prefix: Mutex<String>,
    /// Bit 0: control heard; bit `i + 1`: `roots[i]` heard (this attempt).
    seen: AtomicU32,
    /// Woken when a bit is set.
    signal: (Mutex<()>, Condvar),
}

impl Probe {
    fn new(control: PathBuf, roots: Vec<PathBuf>) -> Self {
        Self {
            control,
            roots,
            prefix: Mutex::new(String::new()),
            seen: AtomicU32::new(0),
            signal: (Mutex::new(()), Condvar::new()),
        }
    }

    /// Every directory a probe file goes into: the control directory, then the
    /// roots.
    fn dirs(&self) -> impl Iterator<Item = &Path> {
        std::iter::once(self.control.as_path()).chain(self.roots.iter().map(PathBuf::as_path))
    }

    fn full(&self) -> u32 {
        (1_u32 << (self.roots.len() + 1)) - 1
    }

    /// A new attempt: new file names, nothing heard yet.
    fn begin_attempt(&self) {
        let nonce = NONCE.fetch_add(1, Ordering::Relaxed);
        *self.prefix.lock() = format!("{PROBE_PREFIX}{:x}-{nonce:x}-", std::process::id());
        self.seen.store(0, Ordering::Release);
    }

    /// Removes probe files an earlier attempt, process or daemon left behind.
    fn sweep(&self) {
        for dir in self.dirs() {
            let Ok(entries) = std::fs::read_dir(dir) else {
                continue;
            };
            for entry in entries.filter_map(Result::ok) {
                if entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with(PROBE_PREFIX)
                {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }
    }

    /// What `path` is to the probe: `None` if not a probe file at all, else
    /// `Some(bit)` of the directory it belongs to if it is a file of the
    /// *current* attempt in one of the probe directories, `Some(0)` for any
    /// other probe file (never counted, never a change).
    fn recognise(&self, path: &Path) -> Option<u32> {
        let name = path.file_name()?.to_str()?;
        if !name.starts_with(PROBE_PREFIX) {
            return None;
        }
        let parent = path.parent()?;
        let current = self.prefix.lock();
        if !name.starts_with(current.as_str()) {
            return Some(0);
        }
        Some(
            self.dirs()
                .position(|d| {
                    #[cfg(windows)]
                    {
                        fleet_core::win_fs::path_eq_ci(d, parent)
                    }
                    #[cfg(not(windows))]
                    {
                        d == parent
                    }
                })
                .map_or(0, |i| 1_u32 << i),
        )
    }

    fn heard(&self, bit: u32) {
        self.seen.fetch_or(bit, Ordering::Release);
        // Under the mutex the waiter holds between checking `seen` and waiting,
        // so the wake-up cannot fall into that gap and be lost.
        let _gap = self.signal.0.lock();
        self.signal.1.notify_all();
    }

    /// Writes probe files and waits (blocking) for them to be reported, until
    /// `deadline`; `root_grace` bounds how long the roots may lag behind the
    /// control directory. `stop` ends the wait early (the watcher was dropped,
    /// the process is shutting down), as does the control directory being
    /// deleted (its project or repository was removed): both count as silence.
    fn await_live(
        &self,
        deadline: Instant,
        root_grace: Duration,
        stop: &dyn Fn() -> bool,
    ) -> Liveness {
        let full = self.full();
        let mut written = Vec::new();
        let mut n = 0_u32;
        let mut control_heard_at: Option<Instant> = None;
        let verdict = loop {
            let seen = self.seen.load(Ordering::Acquire);
            if seen == full {
                break Liveness::Live;
            }
            if stop() {
                break Liveness::Silent;
            }
            let now = Instant::now();
            if seen & 1 != 0 {
                let at = *control_heard_at.get_or_insert(now);
                if !self.roots.is_empty() && now.duration_since(at) >= root_grace {
                    break Liveness::Dead;
                }
            }
            if now >= deadline {
                break Liveness::Silent;
            }
            // A fresh file every quarter second: one the stream was not yet
            // listening for is lost for good.
            let prefix = self.prefix.lock().clone();
            let mut control_gone = false;
            for (i, dir) in self.dirs().enumerate() {
                if seen & (1 << i) == 0 {
                    let path = dir.join(format!("{prefix}{n}"));
                    match std::fs::write(&path, b"") {
                        Ok(()) => written.push(path),
                        Err(e) if i == 0 && e.kind() == std::io::ErrorKind::NotFound => {
                            control_gone = true;
                        }
                        Err(_) => {}
                    }
                }
            }
            if control_gone {
                break Liveness::Silent;
            }
            n += 1;
            let mut guard = self.signal.0.lock();
            if self.seen.load(Ordering::Acquire) == seen {
                self.signal
                    .1
                    .wait_for(&mut guard, Duration::from_millis(250).min(deadline - now));
            }
        };
        for path in written {
            let _ = std::fs::remove_file(path);
        }
        verdict
    }
}

struct Shared {
    mirror: PathBuf,
    layout: Layout,
    pending: Mutex<Pending>,
    wake: Notify,
    closed: AtomicBool,
    /// Bumped on every relevant event; the flusher compares it across its
    /// quiet period to see whether the storm is still going.
    activity: AtomicU64,
    watcher: Mutex<Option<RecommendedWatcher>>,
    /// The start-up probe; `None` where watches are live as soon as they are
    /// added (not macOS) or when none was asked for.
    probe: Option<Probe>,
    /// The roots the stream is known to deliver for: a root is in when a real
    /// event (not a probe file) arrived from under it, and all of a mirror's
    /// when its probe heard them all. Also holds `RESCAN_ON_FIRST_DELIVERY`.
    delivered: AtomicU8,
    /// Which directory `worktrees/` was when the stream was built (device,
    /// inode, birth time), `None` if it did not exist.
    worktrees_id: Mutex<Option<DirId>>,
    /// Ends probes early.
    stop: ProbeStop,
}

/// A directory's identity: it is a different directory if it was deleted and
/// made again, even at the same path.
type DirId = Option<(u64, u128, Option<SystemTime>)>;

#[cfg(unix)]
fn dir_id(path: &Path) -> DirId {
    use std::os::unix::fs::MetadataExt as _;
    let m = std::fs::metadata(path).ok()?;
    Some((m.dev(), u128::from(m.ino()), m.created().ok()))
}

#[cfg(windows)]
fn dir_id(path: &Path) -> DirId {
    let abs = std::path::absolute(path).ok()?;
    let file = fleet_core::win_fs::open_dir_walk_no_follow(&abs).ok()?;
    let id = fleet_core::win_fs::file_identity(&file).ok()?;
    let (vol, fid) = id.stable_id().ok()?;
    let created = file.metadata().ok().and_then(|m| m.created().ok());
    Some((vol, fid, created))
}

#[cfg(not(any(unix, windows)))]
fn dir_id(path: &Path) -> DirId {
    let m = std::fs::metadata(path).ok()?;
    Some((0, 0, m.created().ok()))
}

impl std::fmt::Debug for Shared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Shared")
            .field("mirror", &self.mirror)
            .finish_non_exhaustive()
    }
}

impl Shared {
    /// Runs on notify's thread: must stay cheap and never block on the consumer.
    fn on_event(&self, res: notify::Result<Event>) {
        let mut touched = false;
        {
            let mut p = self.pending.lock();
            match res {
                Err(_) => {
                    p.overflow = true;
                    touched = true;
                }
                Ok(ev) => {
                    match ev.kind {
                        EventKind::Access(AccessKind::Close(AccessMode::Write)) => {}
                        EventKind::Access(_) => return,
                        _ => {}
                    }
                    let removed = matches!(ev.kind, EventKind::Remove(_));
                    if ev.need_rescan() {
                        p.overflow = true;
                        touched = true;
                    }
                    let removal = matches!(
                        ev.kind,
                        EventKind::Remove(RemoveKind::Folder | RemoveKind::Any)
                    );
                    let creation = matches!(
                        ev.kind,
                        EventKind::Create(CreateKind::Folder | CreateKind::Any)
                    );
                    for path in &ev.paths {
                        // A probe file is not a change; one of the current
                        // attempt that was written (not removed) is a sign of
                        // life.
                        if let Some(probe) = &self.probe
                            && let Some(bit) = probe.recognise(path)
                        {
                            if bit != 0 && !removed {
                                probe.heard(bit);
                            }
                            continue;
                        }
                        let Some(rel) = strip_mirror_prefix(&self.mirror, path) else {
                            continue;
                        };
                        let root = Roots::of(&rel).0;
                        let previous = self.delivered.fetch_or(root, Ordering::Release);
                        let first_delivery = previous & root == 0;
                        if first_delivery && previous & RESCAN_ON_FIRST_DELIVERY != 0 {
                            p.overflow = true;
                            touched = true;
                        }
                        match classify_rel(
                            &rel,
                            self.layout,
                            #[cfg(windows)]
                            is_verbatim_path(path),
                        ) {
                            Some(Hit::Worktree(name)) => {
                                p.dirty.insert(name);
                                touched = true;
                            }
                            Some(Hit::LocalRef(reference)) => {
                                p.local_refs.insert(reference);
                                touched = true;
                            }
                            Some(Hit::Refs) => {
                                p.refs = true;
                                touched = true;
                            }
                            Some(Hit::WorktreesRoot) if removal => {
                                p.rewatch = true;
                                p.overflow = true;
                                touched = true;
                            }
                            // The user's repo had no `worktrees/` when we
                            // started; git just created it.
                            Some(Hit::WorktreesRoot)
                                if creation && self.layout == Layout::UserRepo =>
                            {
                                p.rewatch = true;
                                touched = true;
                            }
                            Some(Hit::WorktreesRoot) => {
                                // Not a removal or a creation we act on at
                                // once, but if `worktrees/` is a different
                                // directory now, this is how we find out.
                                p.root_hit = true;
                                touched = true;
                            }
                            None => {}
                        }
                    }
                }
            }
        }
        if touched {
            self.activity.fetch_add(1, Ordering::Relaxed);
            self.wake.notify_one();
        }
    }

    /// Makes sure `worktrees/` exists again before the stream is rebuilt;
    /// whether the rebuild should go ahead.
    fn ensure_worktrees_dir(&self) -> bool {
        let dir = self.mirror.join("worktrees");
        // `create_dir`, not `create_dir_all`: if the mirror itself is gone
        // (project removed and trashed while this watcher lives on), this must
        // fail rather than resurrect `<mirror>/worktrees` at the old path.
        // The user's repository is never written to.
        if self.layout == Layout::Mirror {
            match std::fs::create_dir(&dir) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(_) => return false,
            }
        }
        true
    }

    fn take(&self) -> Pending {
        std::mem::take(&mut *self.pending.lock())
    }

    /// Whether the stream has to be built again for this batch: the removal of
    /// `worktrees/` was reported, or something suggests it may have been lost
    /// (an overflow, which on Linux is all inotify says when its queue is full,
    /// or an event for `worktrees/` itself) and `worktrees/` is not the
    /// directory the stream was built on. One `stat`.
    fn rewatch_needed(&self, batch: &Pending) -> bool {
        batch.rewatch
            || ((batch.overflow || batch.root_hit)
                && dir_id(&self.mirror.join("worktrees"))
                    .is_none_or(|current| self.worktrees_id.lock().flatten() != Some(current)))
    }
}

/// Puts a new OS watcher on every root `shared` needs, replacing the old one,
/// and (on macOS) waits, blocking, until its stream has proved itself; see the
/// module docs. A dead stream is rebuilt, a slow one waited for.
fn establish(shared: &Arc<Shared>, probe_wait: Duration) -> Result<(), GitError> {
    let probing = cfg!(target_os = "macos") && !probe_wait.is_zero();
    establish_with(
        shared,
        probe_wait,
        probing,
        build_watcher,
        |probe, deadline| {
            probe.await_live(deadline, ROOT_GRACE, &|| {
                shared.closed.load(Ordering::Acquire) || shared.stop.is_stopped()
            })
        },
    )
}

/// [`establish`] with its two OS-facing steps, building a stream and judging
/// it, handed in.
fn establish_with(
    shared: &Arc<Shared>,
    probe_wait: Duration,
    probing: bool,
    mut build: impl FnMut(&Arc<Shared>) -> Result<RecommendedWatcher, GitError>,
    mut judge: impl FnMut(&Probe, Instant) -> Liveness,
) -> Result<(), GitError> {
    let probe = shared.probe.as_ref().filter(|_| probing);
    let deadline = Instant::now() + probe_wait;
    for attempt in 1..=ATTEMPTS {
        if shared.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        if let Some(probe) = probe {
            probe.begin_attempt();
        }
        let watcher = match build(shared) {
            Ok(watcher) => watcher,
            // A watcher an earlier attempt installed (or, in a re-watch, the
            // old one) is better than none, and an error here would leave it
            // running unreachable: its callback keeps `shared` alive.
            Err(_) if shared.watcher.lock().is_some() => break,
            Err(e) => return Err(e),
        };
        {
            let mut slot = shared.watcher.lock();
            // Checked with the slot held: `Drop` closes first and then takes
            // the slot, so a watcher installed after that would never be
            // stopped (its callback keeps `shared` alive: a leak).
            if shared.closed.load(Ordering::Acquire) {
                drop(slot);
                drop(watcher);
                return Ok(());
            }
            *shared.worktrees_id.lock() = Some(dir_id(&shared.mirror.join("worktrees")));
            // Replacing the old watcher stops its stream.
            let old = slot.replace(watcher);
            drop(slot);
            drop(old);
        }
        let Some(probe) = probe else { break };
        match judge(probe, deadline) {
            Liveness::Live => {
                // A mirror's probe heard every root it watches.
                if shared.layout == Layout::Mirror {
                    shared.delivered.store(Roots::ALL.0, Ordering::Release);
                }
                return Ok(());
            }
            Liveness::Silent => break,
            Liveness::Dead if attempt == ATTEMPTS => break,
            Liveness::Dead => {}
        }
    }
    if probe.is_some() && shared.layout == Layout::Mirror {
        // Events from before this point (possibly from a discarded stream)
        // cannot cover writes the caller makes after an unproven start.
        shared
            .delivered
            .store(RESCAN_ON_FIRST_DELIVERY, Ordering::Release);
    }
    Ok(())
}

/// A new OS watcher registered, as one stream, on every root `shared` needs,
/// feeding `shared`'s callback.
fn build_watcher(shared: &Arc<Shared>) -> Result<RecommendedWatcher, GitError> {
    let mirror = &shared.mirror;
    let layout = shared.layout;
    let worktrees = mirror.join("worktrees");
    let cb_shared = Arc::clone(shared);
    let mut watcher = notify::recommended_watcher(move |res| cb_shared.on_event(res))
        .map_err(|e| GitError::Watch(e.to_string()))?;
    let mut paths = watcher.paths_mut();
    let mut add = |path: &Path, mode: RecursiveMode| {
        paths
            .add(path, mode)
            .map_err(|e| GitError::Watch(format!("{}: {e}", path.display())))
    };
    if layout == Layout::Mirror || worktrees.is_dir() {
        add(&worktrees, RecursiveMode::Recursive)?;
    }
    add(&mirror.join("refs"), RecursiveMode::Recursive)?;
    if layout == Layout::UserRepo {
        // `logs/HEAD` is a direct child of `logs/`.
        let logs = mirror.join("logs");
        if logs.is_dir() {
            add(&logs, RecursiveMode::NonRecursive)?;
        }
    }
    // `packed-refs` is replaced by rename, so watch its directory
    // non-recursively; `classify` keeps only the one file.
    add(mirror, RecursiveMode::NonRecursive)?;
    // The control directory joins the same stream, so that hearing it proves
    // the stream is live.
    if let Some(probe) = &shared.probe {
        add(&probe.control, RecursiveMode::NonRecursive)?;
    }
    paths
        .commit()
        .map_err(|e| GitError::Watch(format!("{}: {e}", mirror.display())))?;
    Ok(watcher)
}

/// Watches one mirror. Dropping it stops the watcher and its flush task.
#[derive(Debug)]
pub struct MirrorWatcher {
    shared: Arc<Shared>,
}

impl MirrorWatcher {
    /// Starts watching `mirror` and returns the receiving end of its event
    /// channel. Must be called inside a tokio runtime. Canonicalises the path
    /// (`FSEvents` reports real paths) and creates `<mirror>/worktrees` if it
    /// does not exist yet.
    ///
    /// `control_dir` is a directory fleet owns, outside the mirror (created if
    /// missing), that joins the stream so that hearing from it proves the
    /// stream live (see the module docs).
    ///
    /// On macOS this waits up to [`WatchConfig::probe_wait`] for the watch to
    /// prove it is effective. Check [`Self::has_delivered`] before relying on
    /// per-path events alone. Call it where blocking is fine (`spawn_blocking`).
    pub fn start(
        mirror: &Path,
        control_dir: &Path,
        cfg: WatchConfig,
    ) -> Result<(Self, mpsc::Receiver<WatchEvent>), GitError> {
        Self::start_in(mirror, control_dir, cfg, Layout::Mirror)
    }

    /// Starts watching the common directory of the user's repository
    /// (`<repo>/.git`): linked worktrees' admin dirs, remote refs, and the
    /// main checkout's `HEAD`/`index`/`logs/HEAD` (reported as
    /// [`MAIN_CHECKOUT`]). Unlike [`MirrorWatcher::start`] nothing is created
    /// in the directory, and nothing is ever written there: `control_dir`
    /// (outside the repository, created if missing) is what the probe uses.
    /// Like `start` it returns once the stream is live; whether the
    /// repository's own roots deliver is told by [`Self::has_delivered`].
    pub fn start_repo(
        common_dir: &Path,
        control_dir: &Path,
        cfg: WatchConfig,
    ) -> Result<(Self, mpsc::Receiver<WatchEvent>), GitError> {
        Self::start_in(common_dir, control_dir, cfg, Layout::UserRepo)
    }

    fn start_in(
        mirror: &Path,
        control_dir: &Path,
        cfg: WatchConfig,
        layout: Layout,
    ) -> Result<(Self, mpsc::Receiver<WatchEvent>), GitError> {
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|e| GitError::Watch(format!("no tokio runtime: {e}")))?;
        let mirror = std::fs::canonicalize(mirror)
            .map_err(|e| GitError::io(format!("canonicalize {}", mirror.display()), e))?;
        let worktrees = mirror.join("worktrees");
        if layout == Layout::Mirror {
            std::fs::create_dir_all(&worktrees)
                .map_err(|e| GitError::io(format!("create {}", worktrees.display()), e))?;
        }

        // The probe exists only where a watch is not live as soon as it is
        // added. A mirror is probed in every root it watches (fleet owns it);
        // a user's repository only in the control directory.
        let probe = if cfg!(target_os = "macos") && !cfg.probe_wait.is_zero() {
            std::fs::create_dir_all(control_dir)
                .map_err(|e| GitError::io(format!("create {}", control_dir.display()), e))?;
            let control = std::fs::canonicalize(control_dir)
                .map_err(|e| GitError::io(format!("canonicalize {}", control_dir.display()), e))?;
            let roots = match layout {
                Layout::Mirror => vec![worktrees.clone(), mirror.join("refs"), mirror.clone()],
                Layout::UserRepo => Vec::new(),
            };
            let probe = Probe::new(control, roots);
            probe.sweep();
            Some(probe)
        } else {
            None
        };
        let shared = Arc::new(Shared {
            mirror,
            layout,
            pending: Mutex::new(Pending::default()),
            wake: Notify::new(),
            closed: AtomicBool::new(false),
            activity: AtomicU64::new(0),
            watcher: Mutex::new(None),
            probe,
            delivered: AtomicU8::new(0),
            worktrees_id: Mutex::new(None),
            stop: cfg.stop.clone(),
        });
        establish(&shared, cfg.probe_wait)?;

        let (tx, rx) = mpsc::channel(cfg.channel_capacity.max(1));
        handle.spawn(flush_loop(Arc::clone(&shared), tx, cfg));
        Ok((Self { shared }, rx))
    }

    /// The canonical mirror path being watched.
    #[must_use]
    pub fn mirror(&self) -> &Path {
        &self.shared.mirror
    }

    /// Whether the stream is known to deliver for every one of `roots`: a real
    /// event (a probe file does not count) came from under it, or, for a
    /// mirror, its start-up probe heard it. Where watches are live as soon as
    /// they are added this is always true. A stream for which it is not true
    /// may be dead for those directories (a user repository's cannot be probed,
    /// a mirror's probe may have given up; see the module docs): the caller
    /// rescans on a schedule until it is.
    #[must_use]
    pub fn has_delivered(&self, roots: Roots) -> bool {
        !cfg!(target_os = "macos")
            || Roots(self.shared.delivered.load(Ordering::Acquire) & Roots::ALL.0).contains(roots)
    }
}

impl Drop for MirrorWatcher {
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::Release);
        self.shared.wake.notify_one();
        // Stopping a watcher can block (FSEvents joins its run-loop thread);
        // never do that on an async worker.
        let shared = Arc::clone(&self.shared);
        let spawned = std::thread::Builder::new()
            .name("fleet-git-unwatch".into())
            .spawn(move || drop(shared.watcher.lock().take()));
        if spawned.is_err() {
            drop(self.shared.watcher.lock().take());
        }
    }
}

async fn flush_loop(shared: Arc<Shared>, tx: mpsc::Sender<WatchEvent>, cfg: WatchConfig) {
    loop {
        shared.wake.notified().await;
        let first = tokio::time::Instant::now();
        // Trailing-edge debounce, capped by `max_wait`.
        loop {
            let seen = shared.activity.load(Ordering::Relaxed);
            tokio::time::sleep(cfg.debounce).await;
            if shared.closed.load(Ordering::Acquire) {
                return;
            }
            if shared.activity.load(Ordering::Relaxed) == seen || first.elapsed() >= cfg.max_wait {
                break;
            }
        }
        let batch = shared.take();
        if shared.rewatch_needed(&batch) && shared.ensure_worktrees_dir() {
            // A new stream is as likely to be born dead as any other, so it is
            // established (and probed) like the first one; off the async
            // worker, since it blocks. The batch that asked for this is sent
            // only afterwards, and its `Overflow` makes the consumer rescan.
            let rebuilt = Arc::clone(&shared);
            let probe_wait = cfg.probe_wait;
            let _ = tokio::task::spawn_blocking(move || establish(&rebuilt, probe_wait)).await;
        }
        if batch.is_empty() {
            continue;
        }
        // `send().await` applies backpressure by pausing *this* task only;
        // meanwhile new events keep coalescing into the pending set.
        let mut out = Vec::with_capacity(3);
        if batch.overflow {
            out.push(WatchEvent::Overflow);
        }
        if !batch.dirty.is_empty() {
            let mut names: Vec<_> = batch.dirty.into_iter().collect();
            names.sort_unstable();
            out.push(WatchEvent::WorktreesDirty(names));
        }
        if batch.refs {
            out.push(WatchEvent::RefsChanged);
        } else if !batch.local_refs.is_empty() {
            let mut refs: Vec<_> = batch.local_refs.into_iter().collect();
            refs.sort_unstable();
            out.push(WatchEvent::LocalRefsChanged(refs));
        }
        for ev in out {
            if tx.send(ev).await.is_err() {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_interesting_paths_only() {
        fn c(p: &str) -> Option<Hit> {
            classify(Path::new("/m/p.git"), Path::new(p), Layout::Mirror)
        }
        let wt = |s: &str| Some(Hit::Worktree(CompactString::from(s)));
        let lref = |s: &str| Some(Hit::LocalRef(CompactString::from(s)));
        assert_eq!(c("/m/p.git/worktrees/otter/HEAD"), wt("otter"));
        assert_eq!(c("/m/p.git/worktrees/otter/index"), wt("otter"));
        assert_eq!(c("/m/p.git/worktrees/otter/ORIG_HEAD"), wt("otter"));
        assert_eq!(c("/m/p.git/worktrees/otter/MERGE_HEAD"), wt("otter"));
        assert_eq!(c("/m/p.git/worktrees/otter/logs/HEAD"), wt("otter"));
        assert_eq!(c("/m/p.git/worktrees/otter"), wt("otter"));
        assert_eq!(c("/m/p.git/worktrees"), Some(Hit::WorktreesRoot));
        assert_eq!(c("/m/p.git/worktrees/otter/index.lock"), None);
        assert_eq!(c("/m/p.git/worktrees/otter/gitdir"), None);
        assert_eq!(c("/m/p.git/worktrees/otter/logs/refs/heads/x"), None);
        assert_eq!(c("/m/p.git/worktrees/otter/refs/bisect"), None);
        assert_eq!(
            c("/m/p.git/refs/heads/fleet/x"),
            lref("refs/heads/fleet/x"),
            "local branches"
        );
        assert_eq!(c("/m/p.git/refs/tags/v1"), lref("refs/tags/v1"));
        assert_eq!(c("/m/p.git/refs/remotes/origin/main"), Some(Hit::Refs));
        assert_eq!(c("/m/p.git/refs/remotes/origin/main.lock"), None);
        assert_eq!(c("/m/p.git/refs/remotes"), Some(Hit::Refs));
        assert_eq!(c("/m/p.git/packed-refs"), Some(Hit::Refs));
        assert_eq!(c("/m/p.git/packed-refs.lock"), None);
        assert_eq!(c("/m/p.git/objects/ab/cdef"), None);
        assert_eq!(c("/m/p.git/HEAD"), None);
        assert_eq!(c("/elsewhere/worktrees/x/HEAD"), None);
        #[cfg(windows)]
        {
            assert_eq!(
                classify(
                    Path::new(r"C:\m\p.git"),
                    Path::new(r"c:\m\p.git\worktrees\Otter\HEAD"),
                    Layout::Mirror,
                ),
                wt("Otter")
            );
            assert_eq!(
                classify(
                    Path::new(r"C:\m\p.git"),
                    Path::new(r"c:\m\p.git\worktrees\Otter\logs\HEAD"),
                    Layout::Mirror,
                ),
                wt("Otter")
            );
            assert_eq!(
                classify(
                    Path::new(r"C:\m\p.git"),
                    Path::new(r"c:\m\p.git\refs\heads\Feature\MyBranch"),
                    Layout::Mirror,
                ),
                lref("refs/heads/Feature/MyBranch")
            );
        }
    }

    #[test]
    fn user_repo_layout_reports_the_main_checkout() {
        fn c(p: &str) -> Option<Hit> {
            classify(Path::new("/r/.git"), Path::new(p), Layout::UserRepo)
        }
        let main = Some(Hit::Worktree(CompactString::from(MAIN_CHECKOUT)));
        assert_eq!(c("/r/.git/HEAD"), main);
        assert_eq!(c("/r/.git/index"), main);
        assert_eq!(c("/r/.git/MERGE_HEAD"), main);
        assert_eq!(c("/r/.git/logs/HEAD"), main);
        assert_eq!(c("/r/.git/index.lock"), None);
        assert_eq!(c("/r/.git/config"), None);
        assert_eq!(c("/r/.git/logs/refs/heads/main"), None);
        assert_eq!(
            c("/r/.git/refs/heads/main"),
            Some(Hit::LocalRef(CompactString::from("refs/heads/main")))
        );
        assert_eq!(c("/r/.git/refs/remotes/origin/main"), Some(Hit::Refs));
        assert_eq!(c("/r/.git/packed-refs"), Some(Hit::Refs));
        assert_eq!(
            c("/r/.git/worktrees/w/index"),
            Some(Hit::Worktree(CompactString::from("w")))
        );
        assert_eq!(c("/r/.git/worktrees"), Some(Hit::WorktreesRoot));
    }

    // The flush rule, in virtual time. The integration tests cannot pin it
    // down exactly: the OS reports a burst late and in clumps, so the gaps the
    // debouncer sees are not the gaps the test made.

    fn shared_for_test() -> Arc<Shared> {
        Arc::new(Shared {
            mirror: PathBuf::from("/m/p.git"),
            layout: Layout::Mirror,
            pending: Mutex::new(Pending::default()),
            wake: Notify::new(),
            closed: AtomicBool::new(false),
            activity: AtomicU64::new(0),
            watcher: Mutex::new(None),
            probe: None,
            delivered: AtomicU8::new(0),
            worktrees_id: Mutex::new(None),
            stop: ProbeStop::default(),
        })
    }

    /// The OS reporting a write to `<worktree>/index`.
    fn touch(shared: &Shared, worktree: &str) {
        let ev = Event::new(EventKind::Modify(notify::event::ModifyKind::Any)).add_path(
            PathBuf::from(format!("/m/p.git/worktrees/{worktree}/index")),
        );
        shared.on_event(Ok(ev));
    }

    #[test]
    fn rewatch_never_recreates_a_removed_mirror_or_writes_to_a_user_repo() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let mirror = tmp.path().join("p.git");
        let shared = Shared {
            mirror: mirror.clone(),
            ..Arc::into_inner(shared_for_test()).expect("sole owner")
        };
        // The project was removed and its mirror trashed: nothing comes back.
        assert!(!shared.ensure_worktrees_dir());
        assert!(!mirror.exists(), "the mirror must stay gone");
        // A live mirror whose `worktrees/` git deleted gets it back.
        std::fs::create_dir(&mirror).expect("mkdir");
        assert!(shared.ensure_worktrees_dir());
        assert!(mirror.join("worktrees").is_dir());
        // The user's own repository is never written to.
        let repo = tmp.path().join("repo.git");
        std::fs::create_dir(&repo).expect("mkdir");
        let user = Shared {
            mirror: repo.clone(),
            layout: Layout::UserRepo,
            ..Arc::into_inner(shared_for_test()).expect("sole owner")
        };
        assert!(user.ensure_worktrees_dir());
        assert!(!repo.join("worktrees").exists());
    }

    fn start_flushing(
        shared: &Arc<Shared>,
        debounce: Duration,
        max_wait: Duration,
    ) -> mpsc::Receiver<WatchEvent> {
        let (tx, rx) = mpsc::channel(64);
        let cfg = WatchConfig {
            debounce,
            max_wait,
            channel_capacity: 64,
            probe_wait: Duration::ZERO,
            stop: ProbeStop::default(),
        };
        tokio::spawn(flush_loop(Arc::clone(shared), tx, cfg));
        rx
    }

    fn drain(rx: &mut mpsc::Receiver<WatchEvent>) -> Vec<WatchEvent> {
        std::iter::from_fn(|| rx.try_recv().ok()).collect()
    }

    #[tokio::test(start_paused = true)]
    async fn a_continuous_storm_is_cut_into_one_batch_per_max_wait() {
        let shared = shared_for_test();
        let mut rx = start_flushing(&shared, Duration::from_millis(150), Duration::from_secs(1));
        // Three seconds of an event every 10 ms: never quiet for `debounce`.
        let mut mid_storm = 0;
        for tick in 0..300 {
            touch(&shared, "otter");
            tokio::time::sleep(Duration::from_millis(10)).await;
            if tick == 250 {
                mid_storm = drain(&mut rx).len();
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        let rest = drain(&mut rx).len();
        assert!(
            mid_storm >= 2,
            "a storm must be flushed while it runs, not only after it: {mid_storm}"
        );
        // At most one batch per `max_wait` (plus the trailing one): 3 s of
        // storm is 3 cuts and the final flush, never one per event.
        assert!(mid_storm + rest <= 4, "{} batches", mid_storm + rest);
    }

    #[tokio::test(start_paused = true)]
    async fn a_quiet_burst_is_one_batch_flushed_after_the_debounce() {
        let shared = shared_for_test();
        let mut rx = start_flushing(&shared, Duration::from_millis(150), Duration::from_secs(1));
        for _ in 0..20 {
            touch(&shared, "otter");
            touch(&shared, "finch");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // The burst ended 5 ms ago: still inside the quiet period.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(drain(&mut rx).is_empty(), "flushed before the quiet period");
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(
            drain(&mut rx),
            vec![WatchEvent::WorktreesDirty(vec![
                CompactString::from("finch"),
                CompactString::from("otter"),
            ])],
            "one batch, names sorted and unique"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_event_after_a_flush_starts_the_next_batch() {
        let shared = shared_for_test();
        let mut rx = start_flushing(&shared, Duration::from_millis(150), Duration::from_secs(1));
        touch(&shared, "otter");
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(drain(&mut rx).len(), 1);
        touch(&shared, "finch");
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(
            drain(&mut rx),
            vec![WatchEvent::WorktreesDirty(vec![CompactString::from(
                "finch"
            )])],
            "the second change is a batch of its own, not lost"
        );
    }

    // The start-up probe's rules, without an OS watcher: stale names,
    // removals and other directories must never make a dead stream look alive.

    fn probed(tmp: &Path) -> (Arc<Shared>, PathBuf, PathBuf) {
        let control = tmp.join("control");
        let root = tmp.join("m.git");
        for d in [&control, &root, &root.join("refs"), &root.join("worktrees")] {
            std::fs::create_dir_all(d).expect("mkdir");
        }
        let probe = Probe::new(control.clone(), vec![root.clone()]);
        probe.begin_attempt();
        let shared = Arc::new(Shared {
            mirror: root.clone(),
            probe: Some(probe),
            ..Arc::into_inner(shared_for_test()).expect("sole owner")
        });
        (shared, control, root)
    }

    fn created(path: PathBuf) -> Event {
        Event::new(EventKind::Create(CreateKind::File)).add_path(path)
    }

    #[test]
    fn only_the_current_attempts_probe_files_count_and_never_removals() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (shared, control, root) = probed(tmp.path());
        let probe = shared.probe.as_ref().expect("probe");
        let prefix = probe.prefix.lock().clone();

        // Another attempt's, another process's, and a leftover: recognised as
        // probe files (so never a change) but never heard.
        for stale in [".fleet-probe-1-0-0", ".fleet-probe-dead-beef-7"] {
            shared.on_event(Ok(created(control.join(stale))));
        }
        assert_eq!(probe.seen.load(Ordering::Acquire), 0);
        // The right name in a directory that is not a probe directory.
        shared.on_event(Ok(created(tmp.path().join(format!("{prefix}0")))));
        assert_eq!(probe.seen.load(Ordering::Acquire), 0);
        // The cleanup of a file that was heard is not a sign of life.
        shared.on_event(Ok(Event::new(EventKind::Remove(RemoveKind::File))
            .add_path(control.join(format!("{prefix}0")))));
        assert_eq!(probe.seen.load(Ordering::Acquire), 0);
        // The current attempt's files, per directory.
        shared.on_event(Ok(created(control.join(format!("{prefix}0")))));
        assert_eq!(probe.seen.load(Ordering::Acquire), 0b01);
        shared.on_event(Ok(created(root.join(format!("{prefix}0")))));
        assert_eq!(probe.seen.load(Ordering::Acquire), 0b11);

        // None of them was a change, and none was a real event.
        assert!(shared.pending.lock().is_empty());
        assert_eq!(shared.delivered.load(Ordering::Acquire), 0);
        // A real one is both.
        shared.on_event(Ok(created(root.join("worktrees").join("otter"))));
        assert_eq!(shared.delivered.load(Ordering::Acquire), Roots::WORKTREES.0);
        assert!(!shared.pending.lock().is_empty());

        // A new attempt starts from nothing, under a new name.
        probe.begin_attempt();
        assert_eq!(probe.seen.load(Ordering::Acquire), 0);
        assert_ne!(*probe.prefix.lock(), prefix);
        shared.on_event(Ok(created(control.join(format!("{prefix}1")))));
        assert_eq!(
            probe.seen.load(Ordering::Acquire),
            0,
            "a late event of the old stream is not heard"
        );
    }

    #[test]
    fn a_stream_is_live_dead_or_silent_by_what_is_heard() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (shared, ..) = probed(tmp.path());
        let probe = shared.probe.as_ref().expect("probe");
        let soon = || Instant::now() + Duration::from_secs(10);

        // Everything heard: live.
        probe.begin_attempt();
        probe.heard(0b11);
        assert_eq!(
            probe.await_live(soon(), Duration::from_secs(5), &|| false),
            Liveness::Live
        );

        // The control directory heard, a root never: the dead-stream pattern,
        // once the grace is over (not before: the roots may merely lag).
        probe.begin_attempt();
        probe.heard(0b01);
        let started = Instant::now();
        assert_eq!(
            probe.await_live(soon(), Duration::from_millis(400), &|| false),
            Liveness::Dead
        );
        assert!(started.elapsed() >= Duration::from_millis(400));

        // Nothing heard at all is slowness, not death: silent at the deadline,
        // which is the caller's cue to keep what it has, not to rebuild.
        probe.begin_attempt();
        let deadline = Instant::now() + Duration::from_millis(500);
        assert_eq!(
            probe.await_live(deadline, Duration::from_millis(100), &|| false),
            Liveness::Silent
        );

        // A user repository has no roots to be dead for: the control
        // directory alone is live.
        let lone = Probe::new(tmp.path().join("control"), Vec::new());
        lone.begin_attempt();
        lone.heard(1);
        assert_eq!(
            lone.await_live(soon(), Duration::ZERO, &|| false),
            Liveness::Live
        );
    }

    #[test]
    fn probe_files_are_cleaned_up_and_swept() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (shared, control, root) = probed(tmp.path());
        let probe = shared.probe.as_ref().expect("probe");
        probe.begin_attempt();
        probe.heard(0b11);
        let _ = probe.await_live(Instant::now() + Duration::from_secs(1), ROOT_GRACE, &|| {
            false
        });
        let leftovers = |dir: &Path| {
            std::fs::read_dir(dir)
                .expect("read_dir")
                .filter_map(Result::ok)
                .filter(|e| e.file_name().to_string_lossy().starts_with(PROBE_PREFIX))
                .count()
        };
        assert_eq!(leftovers(&control) + leftovers(&root), 0);
        // Files an earlier daemon left are swept at start.
        std::fs::write(control.join(".fleet-probe-old-0"), b"").expect("write");
        std::fs::write(root.join(".fleet-probe-old-1"), b"").expect("write");
        probe.sweep();
        assert_eq!(leftovers(&control) + leftovers(&root), 0);
    }

    #[test]
    fn a_watcher_that_closed_meanwhile_is_not_installed() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (shared, ..) = probed(tmp.path());
        // `MirrorWatcher::drop` closes first and then takes the watcher; a
        // rebuild racing it must drop what it built, or the stream and its
        // thread (and the callback's `Arc<Shared>`) leak.
        shared.closed.store(true, Ordering::Release);
        establish(&shared, Duration::ZERO).expect("establish");
        assert!(shared.watcher.lock().is_none());
        shared.closed.store(false, Ordering::Release);
        establish(&shared, Duration::ZERO).expect("establish");
        assert!(shared.watcher.lock().is_some());
        // Closed between attempts: nothing is installed either.
        let taken = shared.watcher.lock().take();
        drop(taken);
        shared.closed.store(true, Ordering::Release);
        establish(&shared, Duration::ZERO).expect("establish");
        assert!(shared.watcher.lock().is_none());
    }

    fn delivered(shared: &Shared) -> Roots {
        Roots(shared.delivered.load(Ordering::Acquire) & Roots::ALL.0)
    }

    #[test]
    fn a_real_event_proves_only_the_root_it_came_from() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (shared, _, root) = probed(tmp.path());
        // A commit in the main checkout of a user repository: `index` in the
        // common directory. It says nothing about `worktrees/`.
        shared.on_event(Ok(Event::new(EventKind::Modify(
            notify::event::ModifyKind::Any,
        ))
        .add_path(root.join("index"))));
        assert_eq!(delivered(&shared), Roots::COMMON);
        assert!(!delivered(&shared).contains(Roots::WORKTREES));
        shared.on_event(Ok(created(root.join("refs").join("remotes").join("o"))));
        assert_eq!(delivered(&shared), Roots::COMMON | Roots::REFS);
        shared.on_event(Ok(created(
            root.join("worktrees").join("otter").join("HEAD"),
        )));
        assert!(delivered(&shared).contains(Roots::ALL));
    }

    /// A stream and a verdict without an OS: what `establish_with` does with
    /// each outcome.
    fn establish_judged(
        shared: &Arc<Shared>,
        mut builds: Vec<bool>,
        verdicts: Vec<Liveness>,
    ) -> (Result<(), GitError>, usize) {
        builds.reverse();
        let mut verdicts = verdicts;
        verdicts.reverse();
        let mut built = 0;
        let out = establish_with(
            shared,
            Duration::from_secs(30),
            true,
            |_| {
                built += 1;
                if builds.pop().expect("a build was not expected") {
                    notify::recommended_watcher(|_: notify::Result<Event>| {})
                        .map_err(|e| GitError::Watch(e.to_string()))
                } else {
                    Err(GitError::Watch("worktrees/ was pruned meanwhile".into()))
                }
            },
            |_, _| verdicts.pop().expect("a verdict was not expected"),
        );
        (out, built)
    }

    #[test]
    fn a_failed_rebuild_keeps_the_stream_that_works() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (shared, ..) = probed(tmp.path());
        // Attempt 1 installs a stream the probe calls dead; attempt 2 cannot
        // even be built. Failing here would leave attempt 1's stream running
        // with nothing to stop it (its callback holds `shared`) and the caller
        // with no watcher: keep it.
        let (out, built) = establish_judged(&shared, vec![true, false], vec![Liveness::Dead]);
        assert!(out.is_ok(), "{out:?}");
        assert_eq!(built, 2);
        assert!(
            shared.watcher.lock().is_some(),
            "the working stream is kept"
        );
        // With nothing installed yet, the error is the caller's to see.
        let tmp2 = tempfile::tempdir().expect("tempdir");
        let (fresh, ..) = probed(tmp2.path());
        let (out, _) = establish_judged(&fresh, vec![false], vec![]);
        assert!(out.is_err());
        assert!(fresh.watcher.lock().is_none());
    }

    #[test]
    fn a_mirror_is_proven_by_a_live_probe_and_by_nothing_less() {
        for (verdict, proven) in [
            (Liveness::Live, true),
            (Liveness::Silent, false),
            (Liveness::Dead, false),
        ] {
            let tmp = tempfile::tempdir().expect("tempdir");
            let (shared, ..) = probed(tmp.path());
            let verdicts = vec![verdict; if verdict == Liveness::Dead { 3 } else { 1 }];
            let builds = vec![true; verdicts.len()];
            let (out, _) = establish_judged(&shared, builds, verdicts);
            assert!(out.is_ok());
            assert_eq!(
                delivered(&shared).contains(Roots::WORKTREES),
                proven,
                "{verdict:?}"
            );
        }
        // A user repository's probe only ever hears the control directory,
        // which says nothing about the repository's own directories.
        let tmp = tempfile::tempdir().expect("tempdir");
        let (shared, ..) = probed(tmp.path());
        let user = Arc::new(Shared {
            layout: Layout::UserRepo,
            ..Arc::into_inner(shared).expect("sole owner")
        });
        let (out, _) = establish_judged(&user, vec![true], vec![Liveness::Live]);
        assert!(out.is_ok());
        assert_eq!(delivered(&user), Roots::NONE);
    }

    #[test]
    fn first_delivery_after_an_unproven_mirror_start_requests_a_rescan() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (shared, _, root) = probed(tmp.path());
        let (out, _) = establish_judged(&shared, vec![true], vec![Liveness::Silent]);
        out.expect("the unproven stream is kept");
        assert!(!delivered(&shared).contains(Roots::WORKTREES));

        // The stream misses an early write and only reports a later change
        // from another worktree. A rescan must cover the missed write before
        // the consumer can rely on the stream alone.
        let late_change = || created(root.join("worktrees/late/index"));
        shared.on_event(Ok(late_change()));
        assert!(delivered(&shared).contains(Roots::WORKTREES));
        let batch = shared.take();
        assert!(batch.dirty.contains("late"));
        assert!(
            batch.overflow,
            "the first delivery must cover the startup gap"
        );

        shared.on_event(Ok(late_change()));
        assert!(
            !shared.take().overflow,
            "the rescan is needed once per root"
        );
    }

    #[test]
    fn a_probe_stops_when_told_or_when_its_control_directory_is_gone() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (shared, control, _) = probed(tmp.path());
        let probe = shared.probe.as_ref().expect("probe");
        let far = || Instant::now() + Duration::from_secs(60);

        // Told to stop (the watcher dropped, the process shutting down): back
        // at once, not after the 60 s.
        let started = Instant::now();
        assert_eq!(
            probe.await_live(far(), ROOT_GRACE, &|| true),
            Liveness::Silent
        );
        assert!(started.elapsed() < Duration::from_secs(2));

        // Its project removed meanwhile: the control directory is gone, nothing
        // can ever be heard, and the start must not hold its slot for 30 s.
        std::fs::remove_dir_all(&control).expect("rm control");
        let started = Instant::now();
        assert_eq!(
            probe.await_live(far(), ROOT_GRACE, &|| false),
            Liveness::Silent
        );
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn a_dropped_watchers_probe_ends_at_once() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (shared, ..) = probed(tmp.path());
        let waiting = {
            let shared = Arc::clone(&shared);
            std::thread::spawn(move || {
                let started = Instant::now();
                let probe = shared.probe.as_ref().expect("probe");
                probe.begin_attempt();
                let v = probe.await_live(
                    Instant::now() + Duration::from_secs(60),
                    ROOT_GRACE,
                    &|| shared.closed.load(Ordering::Acquire),
                );
                (v, started.elapsed())
            })
        };
        std::thread::sleep(Duration::from_millis(300));
        shared.closed.store(true, Ordering::Release);
        let (verdict, took) = waiting.join().expect("join");
        assert_eq!(verdict, Liveness::Silent);
        assert!(took < Duration::from_secs(3), "{took:?}");
    }

    #[test]
    fn overflow_rebuilds_when_both_directory_identities_are_unknown() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let mut shared = Arc::into_inner(shared_for_test()).expect("sole owner");
        shared.mirror = tmp.path().to_owned();
        *shared.worktrees_id.lock() = Some(dir_id(&shared.mirror.join("worktrees")));
        assert!(shared.rewatch_needed(&Pending {
            overflow: true,
            ..Pending::default()
        }));
    }

    /// Linux reports a full inotify queue as a rescan flag and nothing else: the
    /// removal of `worktrees/` may be among what was lost. Whether the stream
    /// has to be rebuilt is then a question of whether `worktrees/` is still the
    /// directory it was built on.
    #[test]
    fn an_overflow_rebuilds_only_if_worktrees_is_a_different_directory() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (shared, _, root) = probed(tmp.path());
        let worktrees = root.join("worktrees");
        *shared.worktrees_id.lock() = Some(dir_id(&worktrees));
        let overflow = || {
            shared.on_event(Ok(
                Event::new(EventKind::Other).set_flag(notify::event::Flag::Rescan)
            ));
            shared.take()
        };

        let batch = overflow();
        assert!(batch.overflow);
        assert!(
            !shared.rewatch_needed(&batch),
            "same directory: one stat, no rebuild"
        );

        // Deleted and made again (the deletion event was lost).
        std::fs::remove_dir(&worktrees).expect("rmdir");
        std::fs::create_dir(&worktrees).expect("mkdir");
        let batch = overflow();
        assert!(
            shared.rewatch_needed(&batch),
            "a different directory at the same path"
        );

        // Rebuilt: the new identity is recorded and the next overflow is quiet.
        *shared.worktrees_id.lock() = Some(dir_id(&worktrees));
        assert!(!shared.rewatch_needed(&overflow()));

        // An event for `worktrees/` itself does the same check, with no
        // overflow in sight.
        std::fs::remove_dir(&worktrees).expect("rmdir");
        shared.on_event(Ok(Event::new(EventKind::Modify(
            notify::event::ModifyKind::Any,
        ))
        .add_path(worktrees.clone())));
        let batch = shared.take();
        assert!(batch.root_hit && !batch.overflow);
        assert!(shared.rewatch_needed(&batch), "gone");
        // And a batch with neither never looks.
        assert!(!shared.rewatch_needed(&Pending::default()));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_watcher_registers_and_classifies_root_past_max_path() {
        let tmp = tempfile::tempdir().unwrap();
        let base = std::fs::canonicalize(tmp.path()).unwrap();
        let seg = "longsegment_0123456789_abcdefghijklmnopqrstuvwxyz_0123456789";
        let deep_mirror = base
            .join(seg)
            .join(seg)
            .join(seg)
            .join(seg)
            .join("mirror.git");
        let wt_admin = deep_mirror.join("worktrees").join("wt1");
        std::fs::create_dir_all(deep_mirror.join("refs")).unwrap();
        std::fs::create_dir_all(&wt_admin).unwrap();
        assert!(deep_mirror.to_string_lossy().starts_with(r"\\?\"));
        assert!(deep_mirror.as_os_str().len() > 260);

        let control = base.join("control");
        let cfg = WatchConfig {
            debounce: Duration::from_millis(20),
            max_wait: Duration::from_millis(50),
            channel_capacity: 64,
            probe_wait: Duration::ZERO,
            stop: ProbeStop::default(),
        };
        let (watcher, mut rx) = MirrorWatcher::start(&deep_mirror, &control, cfg).unwrap();
        assert!(watcher.mirror().to_string_lossy().starts_with(r"\\?\"));
        assert!(watcher.mirror().as_os_str().len() > 260);

        let head = wt_admin.join("HEAD");
        assert_eq!(
            classify(watcher.mirror(), &head, Layout::Mirror),
            Some(Hit::Worktree(CompactString::from("wt1")))
        );
        let stripped_head = crate::strip_verbatim_path(&head);
        assert_eq!(
            classify(watcher.mirror(), &stripped_head, Layout::Mirror),
            Some(Hit::Worktree(CompactString::from("wt1")))
        );

        std::fs::write(&head, b"ref: refs/heads/main\n").unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut saw_wt1 = false;
        while tokio::time::Instant::now() < deadline {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            match tokio::time::timeout(rem, rx.recv()).await {
                Ok(Some(WatchEvent::WorktreesDirty(names))) if names.iter().any(|n| n == "wt1") => {
                    saw_wt1 = true;
                    break;
                }
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => break,
            }
        }
        assert!(saw_wt1, "expected WorktreesDirty([\"wt1\"]) past MAX_PATH");
        drop(watcher);
    }

    #[test]
    fn strip_mirror_prefix_borrows_ordinary_paths_and_normalizes_windows_fallback() {
        let mirror = Path::new("/m/p.git");
        let exact = Path::new("/m/p.git/worktrees/wt1/HEAD");
        assert!(matches!(
            strip_mirror_prefix(mirror, exact),
            Some(Cow::Borrowed(rel)) if rel == Path::new("worktrees/wt1/HEAD")
        ));
        assert!(strip_mirror_prefix(mirror, Path::new("/other/worktrees/wt1/HEAD")).is_none());

        #[cfg(windows)]
        {
            let win_mirror = Path::new(r"\\?\C:\Fleet\Mirror.git");
            let win_exact = Path::new(r"\\?\C:\Fleet\Mirror.git\worktrees\wt1\HEAD");
            assert!(matches!(
                strip_mirror_prefix(win_mirror, win_exact),
                Some(Cow::Borrowed(rel)) if rel == Path::new(r"worktrees\wt1\HEAD")
            ));
            let win_fallback = Path::new(r"c:\fleet\mirror.git\worktrees\wt1\HEAD");
            assert!(matches!(
                strip_mirror_prefix(win_mirror, win_fallback),
                Some(Cow::Owned(ref rel)) if rel == Path::new(r"worktrees\wt1\HEAD")
            ));
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_ref_lock_classification_matches_ntfs_verbatim_and_win32_rules() {
        let mirror = Path::new(r"\\?\C:\m\p.git");
        let lref = |s: &str| Some(Hit::LocalRef(CompactString::from(s)));

        // Git reserves lowercase `.lock` for ref and admin lock files.
        assert_eq!(
            classify(
                mirror,
                Path::new(r"\\?\C:\m\p.git\refs\heads\main.lock"),
                Layout::Mirror
            ),
            None
        );
        assert_eq!(
            classify(
                mirror,
                Path::new(r"\\?\C:\m\p.git\refs\remotes\origin\main.lock"),
                Layout::Mirror
            ),
            None
        );
        assert_eq!(
            classify(
                mirror,
                Path::new(r"\\?\C:\m\p.git\refs\remotes\origin\release.LOCK.lock"),
                Layout::Mirror
            ),
            None
        );
        assert_eq!(
            classify(
                mirror,
                Path::new(r"\\?\C:\m\p.git\packed-refs.lock"),
                Layout::Mirror
            ),
            None
        );
        assert_eq!(
            classify(
                mirror,
                Path::new(r"\\?\C:\m\p.git\HEAD.lock"),
                Layout::UserRepo
            ),
            None
        );
        assert_eq!(
            classify(
                mirror,
                Path::new(r"\\?\C:\m\p.git\worktrees\wt1\HEAD.lock"),
                Layout::Mirror
            ),
            None
        );

        // Non-lowercase `.LOCK` / `.Lock` suffixes are valid Git ref names.
        assert_eq!(
            classify(
                mirror,
                Path::new(r"\\?\C:\m\p.git\refs\remotes\origin\release.LOCK"),
                Layout::Mirror
            ),
            Some(Hit::Refs)
        );
        assert_eq!(
            classify(
                mirror,
                Path::new(r"c:\m\p.git\refs\remotes\origin\release.LOCK"),
                Layout::Mirror
            ),
            Some(Hit::Refs)
        );
        assert_eq!(
            classify(
                mirror,
                Path::new(r"\\?\C:\m\p.git\refs\heads\release.LOCK"),
                Layout::Mirror
            ),
            lref("refs/heads/release.LOCK")
        );
        assert_eq!(
            classify(
                mirror,
                Path::new(r"c:\m\p.git\refs\heads\release.LOCK"),
                Layout::Mirror
            ),
            lref("refs/heads/release.LOCK")
        );
        assert_eq!(
            classify(
                mirror,
                Path::new(r"\\?\C:\m\p.git\refs\heads\main.Lock"),
                Layout::Mirror
            ),
            lref("refs/heads/main.Lock")
        );

        // Non-verbatim Win32 paths trim trailing dots and spaces, aliasing `.lock`.
        assert_eq!(
            classify(
                mirror,
                Path::new(r"c:\m\p.git\refs\heads\main.lock."),
                Layout::Mirror
            ),
            None
        );
        assert_eq!(
            classify(
                mirror,
                Path::new(r"c:\m\p.git\refs\heads\main.lock "),
                Layout::Mirror
            ),
            None
        );
        assert_eq!(
            classify(
                mirror,
                Path::new(r"c:\m\p.git\refs\remotes\origin\main.lock."),
                Layout::Mirror
            ),
            None
        );

        // Verbatim paths keep literal trailing dots under NTFS rules.
        assert_eq!(
            classify(
                mirror,
                Path::new(r"\\?\C:\m\p.git\refs\heads\main.lock."),
                Layout::Mirror
            ),
            lref("refs/heads/main.lock.")
        );
        assert_eq!(
            classify(
                mirror,
                Path::new(r"\\?\C:\m\p.git\refs\heads\foo."),
                Layout::Mirror
            ),
            lref("refs/heads/foo.")
        );
        assert_eq!(
            classify(
                mirror,
                Path::new(r"\\?\C:\m\p.git\refs\heads\main.lock\."),
                Layout::Mirror
            ),
            lref("refs/heads/main.lock/.")
        );
        assert_eq!(
            classify(
                mirror,
                Path::new(r"c:\m\p.git\refs\heads\foo."),
                Layout::Mirror
            ),
            lref("refs/heads/foo.")
        );

        // Watcher event ingestion queues a tracking refresh for `release.LOCK`
        // while suppressing `.lock` files.
        let tmp = tempfile::tempdir().expect("tempdir");
        let (shared, _, root) = probed(tmp.path());
        shared.on_event(Ok(Event::new(EventKind::Modify(
            notify::event::ModifyKind::Any,
        ))
        .add_path(
            root.join("refs")
                .join("remotes")
                .join("origin")
                .join("main.lock"),
        )
        .add_path(root.join("packed-refs.lock"))
        .add_path(root.join("HEAD.lock"))));
        let lock_batch = shared.take();
        assert!(lock_batch.is_empty(), "lock files must not emit refreshes");

        shared.on_event(Ok(Event::new(EventKind::Modify(
            notify::event::ModifyKind::Any,
        ))
        .add_path(
            root.join("refs")
                .join("remotes")
                .join("origin")
                .join("release.LOCK"),
        )));
        let ref_batch = shared.take();
        assert!(
            ref_batch.refs,
            "valid remote ref ending in .LOCK must request RefsChanged"
        );
    }
}
