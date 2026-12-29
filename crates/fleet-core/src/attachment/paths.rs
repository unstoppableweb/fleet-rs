//! Filesystem boundaries for local attachments and references.
//!
//! In bounded Windows probe lanes, each native `GetFullPathNameW` normalization
//! attempt and each path open checks the deadline or stop callback before
//! running, and path opens pass validated verbatim (`\\?\`) paths. Each lane
//! caps concurrency at eight workers; a synchronous call already in flight
//! holds its worker, handles, and lane slot until Windows returns.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The literal path used by adapters that convert a file part to a mention.
#[must_use]
pub fn literal_reference(part: &str) -> Option<&str> {
    part.strip_prefix("file://")
}

/// Whether Claude must receive the text without native mention expansion.
#[must_use]
pub fn requires_composed_text(text: &str) -> bool {
    text.as_bytes()
        .windows(2)
        .any(|pair| pair[0] == b'@' && !pair[1].is_ascii_whitespace())
}

const PROTECTED_HOME_PATHS: &[&str] = &[
    ".claude",
    ".claude.json",
    ".codex",
    ".gemini",
    "Library/Keychains",
    ".local/share/keyrings",
    ".fleet",
    ".fleet-board",
    ".ssh",
    ".aws",
    ".gnupg",
    ".git-credentials",
    ".azure",
    ".cargo/credentials",
    ".cargo/credentials.toml",
    ".npmrc",
    ".netrc",
    ".docker/config.json",
    ".kube",
];

const CONFIG_STORES: &[&str] = &["agy", "gh", "gcloud", "git/credentials"];

fn configured_with(
    env_var: &dyn Fn(&str) -> Option<std::ffi::OsString>,
    name: &str,
) -> Option<PathBuf> {
    env_var(name)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

#[cfg(windows)]
const WINDOWS_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

#[cfg(windows)]
const MAX_WINDOWS_PROBE_WORKERS: usize = 8;

#[cfg(windows)]
const IDLE_PROBE_WORKER_TTL: std::time::Duration = std::time::Duration::from_secs(5);

#[cfg(windows)]
fn probe_timed_out() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "attachment path check timed out")
}

#[cfg(windows)]
#[derive(Debug, Clone, PartialEq, Eq)]
struct CandidateAncestry {
    ids: Vec<crate::win_fs::StableFileId>,
    complete_local_volume: bool,
}

#[cfg(windows)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProbeLane {
    Local,
    RemoteCandidate,
    RemoteProtectedRoot,
}

#[cfg(windows)]
fn prefix_drive_letter(path: &Path) -> Option<u8> {
    use std::path::{Component, Prefix};
    match path.components().next() {
        Some(Component::Prefix(prefix)) => match prefix.kind() {
            Prefix::Disk(drive) | Prefix::VerbatimDisk(drive) => Some(drive),
            Prefix::UNC(..)
            | Prefix::VerbatimUNC(..)
            | Prefix::DeviceNS(..)
            | Prefix::Verbatim(..) => None,
        },
        _ => None,
    }
}

#[cfg(all(windows, test))]
thread_local! {
    static DRIVE_CLASSIFY_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static HANDLE_DUP_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static BIND_HOME_ABS_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static CURRENT_PROBE_LANE: std::cell::Cell<Option<ProbeLane>> =
        const { std::cell::Cell::new(None) };
    static ON_LANE_NORM: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(all(windows, test))]
type MissingLocationLaneObserver = Option<(PathBuf, Vec<Option<ProbeLane>>)>;

#[cfg(all(windows, test))]
static OBSERVED_MISSING_LOCATION_LANES: std::sync::Mutex<MissingLocationLaneObserver> =
    std::sync::Mutex::new(None);

#[cfg(all(windows, test))]
struct MissingLocationLaneObserverGuard;

#[cfg(all(windows, test))]
impl MissingLocationLaneObserverGuard {
    fn watch(target: PathBuf) -> Self {
        *OBSERVED_MISSING_LOCATION_LANES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((target, Vec::new()));
        Self
    }

    fn finish(self) -> Vec<Option<ProbeLane>> {
        let lanes = OBSERVED_MISSING_LOCATION_LANES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
            .map_or_else(Vec::new, |(_, lanes)| lanes);
        drop(self);
        lanes
    }
}

#[cfg(all(windows, test))]
impl Drop for MissingLocationLaneObserverGuard {
    fn drop(&mut self) {
        *OBSERVED_MISSING_LOCATION_LANES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }
}

#[cfg(all(windows, test))]
struct LaneNormHookGuard;

#[cfg(all(windows, test))]
impl Drop for LaneNormHookGuard {
    fn drop(&mut self) {
        ON_LANE_NORM.with(|slot| *slot.borrow_mut() = None);
    }
}

#[cfg(all(windows, test))]
fn set_lane_norm_hook(hook: impl FnMut() + 'static) -> LaneNormHookGuard {
    ON_LANE_NORM.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    LaneNormHookGuard
}

#[cfg(windows)]
fn clone_probe_handle(file: &fs::File) -> io::Result<fs::File> {
    #[cfg(test)]
    HANDLE_DUP_COUNT.with(|count| count.set(count.get() + 1));
    file.try_clone()
}

#[cfg(windows)]
fn classify_no_follow_lane_with_remote_checked(
    path: &Path,
    remote_lane: ProbeLane,
    mut check: impl FnMut() -> io::Result<()>,
) -> io::Result<ProbeLane> {
    check()?;
    let drive = if let Some(d) = prefix_drive_letter(path) {
        Some(d)
    } else {
        let abs = match crate::win_fs::full_path_checked(path, &mut check) {
            Ok(p) => Some(p),
            Err(err) if is_timed_out(&err) => return Err(err),
            Err(_) => None,
        };
        #[cfg(test)]
        ON_LANE_NORM.with(|slot| {
            if let Some(cb) = slot.borrow_mut().as_mut() {
                cb();
            }
        });
        check()?;
        abs.and_then(|p| prefix_drive_letter(&p))
    };
    if let Some(d) = drive {
        #[cfg(test)]
        DRIVE_CLASSIFY_COUNT.with(|count| count.set(count.get() + 1));
        if crate::win_fs::ensure_local_drive_letter(d).is_ok() {
            return Ok(ProbeLane::Local);
        }
    }
    Ok(remote_lane)
}

#[cfg(windows)]
fn classify_no_follow_lane_with_budget(
    path: &Path,
    remote_lane: ProbeLane,
    budget: &ProbeBudget<'_>,
) -> io::Result<ProbeLane> {
    classify_no_follow_lane_with_remote_checked(path, remote_lane, || budget.check())
}

#[cfg(windows)]
fn classify_no_follow_lane_budget(path: &Path, budget: &ProbeBudget<'_>) -> io::Result<ProbeLane> {
    classify_no_follow_lane_with_budget(path, ProbeLane::RemoteCandidate, budget)
}

#[cfg(all(windows, test))]
fn classify_no_follow_lane(path: &Path) -> ProbeLane {
    classify_no_follow_lane_with_remote_checked(path, ProbeLane::RemoteCandidate, || Ok(()))
        .unwrap_or(ProbeLane::RemoteCandidate)
}

#[cfg(windows)]
const fn combine_no_follow_lane(a: ProbeLane, b: ProbeLane) -> ProbeLane {
    match (a, b) {
        (ProbeLane::Local, ProbeLane::Local) => ProbeLane::Local,
        (ProbeLane::RemoteProtectedRoot, _) | (_, ProbeLane::RemoteProtectedRoot) => {
            ProbeLane::RemoteProtectedRoot
        }
        _ => ProbeLane::RemoteCandidate,
    }
}

#[cfg(windows)]
fn policy_remote_lane_for_candidate_budget(
    candidate_path: &Path,
    budget: &ProbeBudget<'_>,
) -> io::Result<ProbeLane> {
    if classify_no_follow_lane_budget(candidate_path, budget)? == ProbeLane::Local {
        Ok(ProbeLane::RemoteProtectedRoot)
    } else {
        Ok(ProbeLane::RemoteCandidate)
    }
}

#[cfg(all(windows, test))]
fn policy_remote_lane_for_candidate(candidate_path: &Path) -> ProbeLane {
    if classify_no_follow_lane(candidate_path) == ProbeLane::Local {
        ProbeLane::RemoteProtectedRoot
    } else {
        ProbeLane::RemoteCandidate
    }
}

#[cfg(windows)]
type ProbeJob = Box<dyn FnOnce() + Send + 'static>;

#[cfg(windows)]
struct QueuedProbeJob {
    cancelled: Arc<std::sync::atomic::AtomicBool>,
    deadline: std::time::Instant,
    run: ProbeJob,
}

#[cfg(windows)]
struct ProbePoolState {
    queue: std::collections::VecDeque<QueuedProbeJob>,
    live_workers: usize,
    idle_workers: usize,
    #[cfg(test)]
    waiters: usize,
    #[cfg(test)]
    enqueued_count: usize,
}

#[cfg(windows)]
impl ProbePoolState {
    fn enqueue(&mut self, job: QueuedProbeJob) {
        self.queue.push_back(job);
        #[cfg(test)]
        {
            self.enqueued_count += 1;
        }
    }

    fn prune_inactive(&mut self, now: std::time::Instant) -> bool {
        let before = self.queue.len();
        self.queue.retain(|entry| {
            !entry.cancelled.load(std::sync::atomic::Ordering::Acquire) && now < entry.deadline
        });
        self.queue.len() < before
    }

    fn busy_or_queued(&self) -> usize {
        self.live_workers.saturating_sub(self.idle_workers) + self.queue.len()
    }
}

#[cfg(windows)]
struct ProbePoolInner {
    thread_name: &'static str,
    max_workers: usize,
    clock: Box<dyn Fn() -> std::time::Instant + Send + Sync>,
    state: std::sync::Mutex<ProbePoolState>,
    wake_worker: std::sync::Condvar,
    wake_caller: std::sync::Condvar,
    #[cfg(test)]
    lane: Option<ProbeLane>,
    #[cfg(test)]
    wake_observer: std::sync::Condvar,
    #[cfg(test)]
    before_recv_wait: Option<Box<dyn Fn() + Send + Sync>>,
}

#[cfg(windows)]
struct ProbePool {
    inner: Arc<ProbePoolInner>,
}

#[cfg(windows)]
impl ProbePool {
    fn new_for_lane(
        thread_name: &'static str,
        max_workers: usize,
        #[cfg(test)] lane: Option<ProbeLane>,
    ) -> Self {
        Self::with_clock_and_lane(
            thread_name,
            max_workers,
            Box::new(std::time::Instant::now),
            #[cfg(test)]
            lane,
        )
    }

    #[cfg(test)]
    fn with_clock(
        thread_name: &'static str,
        max_workers: usize,
        clock: Box<dyn Fn() -> std::time::Instant + Send + Sync>,
    ) -> Self {
        Self::with_clock_and_lane(thread_name, max_workers, clock, None)
    }

    fn with_clock_and_lane(
        thread_name: &'static str,
        max_workers: usize,
        clock: Box<dyn Fn() -> std::time::Instant + Send + Sync>,
        #[cfg(test)] lane: Option<ProbeLane>,
    ) -> Self {
        Self {
            inner: Arc::new(ProbePoolInner {
                thread_name,
                max_workers,
                clock,
                state: std::sync::Mutex::new(ProbePoolState {
                    queue: std::collections::VecDeque::new(),
                    live_workers: 0,
                    idle_workers: 0,
                    #[cfg(test)]
                    waiters: 0,
                    #[cfg(test)]
                    enqueued_count: 0,
                }),
                wake_worker: std::sync::Condvar::new(),
                wake_caller: std::sync::Condvar::new(),
                #[cfg(test)]
                lane,
                #[cfg(test)]
                wake_observer: std::sync::Condvar::new(),
                #[cfg(test)]
                before_recv_wait: None,
            }),
        }
    }

    #[cfg(test)]
    fn with_clock_and_before_recv(
        thread_name: &'static str,
        max_workers: usize,
        clock: Box<dyn Fn() -> std::time::Instant + Send + Sync>,
        before_recv_wait: Box<dyn Fn() + Send + Sync>,
    ) -> Self {
        Self {
            inner: Arc::new(ProbePoolInner {
                thread_name,
                max_workers,
                clock,
                state: std::sync::Mutex::new(ProbePoolState {
                    queue: std::collections::VecDeque::new(),
                    live_workers: 0,
                    idle_workers: 0,
                    waiters: 0,
                    enqueued_count: 0,
                }),
                wake_worker: std::sync::Condvar::new(),
                wake_caller: std::sync::Condvar::new(),
                lane: None,
                wake_observer: std::sync::Condvar::new(),
                before_recv_wait: Some(before_recv_wait),
            }),
        }
    }

    #[cfg(test)]
    fn enqueued_count(&self) -> usize {
        self.inner.lock_state().enqueued_count
    }

    fn for_lane(lane: ProbeLane) -> &'static Self {
        match lane {
            ProbeLane::Local => {
                static LOCAL_POOL: std::sync::OnceLock<ProbePool> = std::sync::OnceLock::new();
                LOCAL_POOL.get_or_init(|| {
                    Self::new_for_lane(
                        "fleet-attach-probe-local",
                        MAX_WINDOWS_PROBE_WORKERS,
                        #[cfg(test)]
                        Some(ProbeLane::Local),
                    )
                })
            }
            ProbeLane::RemoteCandidate => {
                static REMOTE_CANDIDATE_POOL: std::sync::OnceLock<ProbePool> =
                    std::sync::OnceLock::new();
                REMOTE_CANDIDATE_POOL.get_or_init(|| {
                    Self::new_for_lane(
                        "fleet-attach-probe-remote-candidate",
                        MAX_WINDOWS_PROBE_WORKERS,
                        #[cfg(test)]
                        Some(ProbeLane::RemoteCandidate),
                    )
                })
            }
            ProbeLane::RemoteProtectedRoot => {
                static REMOTE_ROOT_POOL: std::sync::OnceLock<ProbePool> =
                    std::sync::OnceLock::new();
                REMOTE_ROOT_POOL.get_or_init(|| {
                    Self::new_for_lane(
                        "fleet-attach-probe-remote-root",
                        MAX_WINDOWS_PROBE_WORKERS,
                        #[cfg(test)]
                        Some(ProbeLane::RemoteProtectedRoot),
                    )
                })
            }
        }
    }

    #[cfg(test)]
    fn run_with_timeout<T: Send + 'static>(
        &self,
        timeout: std::time::Duration,
        work: impl FnOnce(&std::sync::atomic::AtomicBool) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        if timeout.is_zero() {
            return Err(probe_timed_out());
        }
        let start = (self.inner.clock)();
        let deadline = start.checked_add(timeout).unwrap_or(start);
        self.run_until_deadline(deadline, work)
    }

    fn run_until_deadline<T: Send + 'static>(
        &self,
        deadline: std::time::Instant,
        work: impl FnOnce(&std::sync::atomic::AtomicBool) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::mpsc;

        if (self.inner.clock)() >= deadline {
            return Err(probe_timed_out());
        }
        if IN_PROBE_WORKER.with(std::cell::Cell::get) {
            let cancelled = AtomicBool::new(false);
            let result = work(&cancelled);
            return match result {
                Err(err) if err.kind() == io::ErrorKind::TimedOut => Err(probe_timed_out()),
                Err(err) if err.kind() == io::ErrorKind::PermissionDenied => Err(err),
                other => {
                    if (self.inner.clock)() >= deadline {
                        Err(probe_timed_out())
                    } else {
                        other
                    }
                }
            };
        }

        let cancelled = Arc::new(AtomicBool::new(false));
        let job_cancel = Arc::clone(&cancelled);
        let job_inner = Arc::clone(&self.inner);
        let (tx, rx) = mpsc::sync_channel::<io::Result<T>>(1);
        let job = QueuedProbeJob {
            cancelled: Arc::clone(&cancelled),
            deadline,
            run: Box::new(move || {
                if job_cancel.load(Ordering::Acquire) || (job_inner.clock)() >= deadline {
                    return;
                }
                let res = work(&job_cancel);
                let _ = tx.send(res);
            }),
        };

        let mut need_spawn = false;
        {
            let mut state = self.inner.lock_state();
            loop {
                let now = (self.inner.clock)();
                if state.prune_inactive(now) {
                    self.inner.wake_caller.notify_all();
                }
                if state.busy_or_queued() < self.inner.max_workers {
                    break;
                }
                let Some(rem) = deadline
                    .checked_duration_since(now)
                    .filter(|d| !d.is_zero())
                else {
                    return Err(probe_timed_out());
                };
                #[cfg(test)]
                {
                    state.waiters += 1;
                    self.inner.wake_observer.notify_all();
                }
                let (next_state, wait_res) = self
                    .inner
                    .wake_caller
                    .wait_timeout(state, rem)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state = next_state;
                #[cfg(test)]
                {
                    state.waiters = state.waiters.saturating_sub(1);
                    self.inner.wake_observer.notify_all();
                }
                let after_wait = (self.inner.clock)();
                if state.prune_inactive(after_wait) {
                    self.inner.wake_caller.notify_all();
                }
                if wait_res.timed_out() {
                    return Err(probe_timed_out());
                }
            }
            if (self.inner.clock)() >= deadline {
                return Err(probe_timed_out());
            }
            state.enqueue(job);
            if state.queue.len() <= state.idle_workers {
                self.inner.wake_worker.notify_one();
            } else if state.live_workers < self.inner.max_workers {
                state.live_workers += 1;
                need_spawn = true;
            } else {
                self.inner.wake_worker.notify_one();
            }
        }

        if need_spawn {
            let worker_inner = Arc::clone(&self.inner);
            let spawn_res = std::thread::Builder::new()
                .name(self.inner.thread_name.into())
                .spawn(move || worker_inner.worker_loop());
            if let Err(err) = spawn_res {
                cancelled.store(true, Ordering::Release);
                let mut state = self.inner.lock_state();
                state.prune_inactive((self.inner.clock)());
                state.live_workers = state.live_workers.saturating_sub(1);
                self.inner.wake_caller.notify_all();
                return Err(err);
            }
        }

        let cancel_pending = || {
            cancelled.store(true, Ordering::Release);
            let mut state = self.inner.lock_state();
            state.prune_inactive((self.inner.clock)());
            self.inner.wake_caller.notify_all();
        };
        #[cfg(test)]
        if let Some(hook) = &self.inner.before_recv_wait {
            hook();
        }
        let Some(rem) = deadline
            .checked_duration_since((self.inner.clock)())
            .filter(|d| !d.is_zero())
        else {
            cancel_pending();
            return Err(probe_timed_out());
        };
        match rx.recv_timeout(rem) {
            Ok(Err(err)) if err.kind() == io::ErrorKind::TimedOut => Err(probe_timed_out()),
            Ok(res) => res,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                cancel_pending();
                Err(probe_timed_out())
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(probe_timed_out()),
        }
    }
}

#[cfg(windows)]
impl ProbePoolInner {
    fn lock_state(&self) -> std::sync::MutexGuard<'_, ProbePoolState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn worker_loop(&self) {
        use std::sync::atomic::Ordering;

        struct WorkerExitGuard<'a> {
            pool: &'a ProbePoolInner,
            armed: bool,
        }
        impl Drop for WorkerExitGuard<'_> {
            fn drop(&mut self) {
                if self.armed {
                    let mut state = self.pool.lock_state();
                    state.live_workers = state.live_workers.saturating_sub(1);
                    self.pool.wake_caller.notify_all();
                }
            }
        }

        struct WorkerFlagGuard;
        impl Drop for WorkerFlagGuard {
            fn drop(&mut self) {
                IN_PROBE_WORKER.with(|flag| flag.set(false));
                #[cfg(test)]
                CURRENT_PROBE_LANE.with(|slot| slot.set(None));
            }
        }

        IN_PROBE_WORKER.with(|flag| flag.set(true));
        #[cfg(test)]
        CURRENT_PROBE_LANE.with(|slot| slot.set(self.lane));
        let _flag_guard = WorkerFlagGuard;
        let mut exit_guard = WorkerExitGuard {
            pool: self,
            armed: true,
        };
        let mut state = self.lock_state();
        loop {
            let now = (self.clock)();
            if state.prune_inactive(now) {
                self.wake_caller.notify_all();
            }
            if let Some(job) = state.queue.pop_front() {
                self.wake_caller.notify_all();
                let skip = job.cancelled.load(Ordering::Acquire) || (self.clock)() >= job.deadline;
                drop(state);
                if !skip {
                    (job.run)();
                }
                state = self.lock_state();
                self.wake_caller.notify_all();
            } else {
                state.idle_workers += 1;
                self.wake_caller.notify_all();
                #[cfg(test)]
                self.wake_observer.notify_all();
                let (next_state, wait_res) = self
                    .wake_worker
                    .wait_timeout(state, IDLE_PROBE_WORKER_TTL)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state = next_state;
                state.idle_workers = state.idle_workers.saturating_sub(1);
                if state.queue.is_empty() && wait_res.timed_out() {
                    state.live_workers = state.live_workers.saturating_sub(1);
                    self.wake_caller.notify_all();
                    exit_guard.armed = false;
                    break;
                }
            }
        }
    }
}

#[cfg(windows)]
#[derive(Clone, Copy)]
struct ActiveProbeContext {
    deadline: std::time::Instant,
    remote_lane: ProbeLane,
}

#[cfg(windows)]
thread_local! {
    static IN_PROBE_WORKER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static ACTIVE_PROBE_CONTEXT: std::cell::Cell<Option<ActiveProbeContext>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(windows)]
struct ActiveProbeGuard(Option<ActiveProbeContext>);

#[cfg(windows)]
impl ActiveProbeGuard {
    fn set(deadline: std::time::Instant, remote_lane: ProbeLane) -> Self {
        let prev = ACTIVE_PROBE_CONTEXT.with(|slot| {
            slot.replace(Some(ActiveProbeContext {
                deadline,
                remote_lane,
            }))
        });
        Self(prev)
    }
}

#[cfg(windows)]
impl Drop for ActiveProbeGuard {
    fn drop(&mut self) {
        ACTIVE_PROBE_CONTEXT.with(|slot| slot.set(self.0));
    }
}

#[cfg(windows)]
fn active_probe_deadline() -> std::time::Instant {
    ACTIVE_PROBE_CONTEXT.with(std::cell::Cell::get).map_or_else(
        || {
            let now = std::time::Instant::now();
            now.checked_add(WINDOWS_PROBE_TIMEOUT).unwrap_or(now)
        },
        |ctx| ctx.deadline,
    )
}

#[cfg(windows)]
fn active_remote_lane() -> ProbeLane {
    ACTIVE_PROBE_CONTEXT
        .with(std::cell::Cell::get)
        .map_or(ProbeLane::RemoteCandidate, |ctx| ctx.remote_lane)
}

#[cfg(windows)]
fn is_timed_out(err: &io::Error) -> bool {
    err.kind() == io::ErrorKind::TimedOut
}

#[cfg(windows)]
fn probe_step_check(
    cancelled: &std::sync::atomic::AtomicBool,
    deadline: std::time::Instant,
) -> io::Result<()> {
    if cancelled.load(std::sync::atomic::Ordering::Acquire) || std::time::Instant::now() >= deadline
    {
        return Err(probe_timed_out());
    }
    Ok(())
}

#[cfg(windows)]
fn run_cancellable_probe_until<T: Send + 'static>(
    lane: ProbeLane,
    deadline: std::time::Instant,
    work: impl FnOnce(&std::sync::atomic::AtomicBool, std::time::Instant) -> io::Result<T>
    + Send
    + 'static,
) -> io::Result<T> {
    ProbePool::for_lane(lane)
        .run_until_deadline(deadline, move |cancelled| work(cancelled, deadline))
}

#[cfg(windows)]
#[derive(Clone, Copy)]
struct ProbeBudget<'a> {
    now: &'a dyn Fn() -> std::time::Instant,
    deadline: std::time::Instant,
}

#[cfg(all(windows, test))]
impl<'a> ProbeBudget<'a> {
    fn from_ops(ops: &'a PolicyOps<'a>) -> Self {
        let start = (ops.clock)();
        let deadline = start.checked_add(ops.probe_timeout).unwrap_or(start);
        Self {
            now: ops.clock,
            deadline,
        }
    }
}

#[cfg(windows)]
impl ProbeBudget<'_> {
    fn from_deadline(deadline: std::time::Instant) -> Self {
        Self {
            now: &std::time::Instant::now,
            deadline,
        }
    }

    fn system() -> Self {
        let start = std::time::Instant::now();
        let deadline = start.checked_add(WINDOWS_PROBE_TIMEOUT).unwrap_or(start);
        Self {
            now: &std::time::Instant::now,
            deadline,
        }
    }

    fn remaining(&self) -> io::Result<std::time::Duration> {
        let now = (self.now)();
        self.deadline
            .checked_duration_since(now)
            .filter(|rem| !rem.is_zero())
            .ok_or_else(probe_timed_out)
    }

    fn check(&self) -> io::Result<()> {
        self.remaining().map(|_| ())
    }

    fn run_on_pool_until<T: Send + 'static>(
        &self,
        pool: &ProbePool,
        before_submit: impl FnOnce(),
        work: impl FnOnce(&std::sync::atomic::AtomicBool) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        self.check()?;
        before_submit();
        let res = pool.run_until_deadline(self.deadline, work);
        match res {
            Err(err) if err.kind() == io::ErrorKind::TimedOut => Err(probe_timed_out()),
            Err(err) if err.kind() == io::ErrorKind::PermissionDenied => Err(err),
            other => {
                self.check()?;
                other
            }
        }
    }

    fn run_cancellable_in<T: Send + 'static>(
        &self,
        lane: ProbeLane,
        work: impl FnOnce(&std::sync::atomic::AtomicBool, std::time::Instant) -> io::Result<T>
        + Send
        + 'static,
    ) -> io::Result<T> {
        let deadline = self.deadline;
        self.run_on_pool_until(
            ProbePool::for_lane(lane),
            || {},
            move |cancelled| work(cancelled, deadline),
        )
    }
}

#[cfg(windows)]
fn bounded_canonicalize_path(
    path: &Path,
    remote_lane: ProbeLane,
    budget: &ProbeBudget<'_>,
) -> io::Result<PathBuf> {
    let owned = path.to_path_buf();
    budget.run_cancellable_in(remote_lane, move |cancelled, deadline| {
        let chk = || probe_step_check(cancelled, deadline);
        crate::win_fs::canonicalize_checked(&owned, &chk)
    })
}

#[cfg(windows)]
fn bounded_same_dir(
    a: &Path,
    b: &Path,
    remote_lane: ProbeLane,
    budget: &ProbeBudget<'_>,
) -> io::Result<bool> {
    let left = a.to_path_buf();
    let right = b.to_path_buf();
    budget.run_cancellable_in(remote_lane, move |cancelled, deadline| {
        let stop = || probe_step_check(cancelled, deadline).is_err();
        crate::session_credential::same_dir_checked_with(&left, &right, &stop, None, None, None)
            .ok_or_else(probe_timed_out)
    })
}

#[cfg(windows)]
fn bounded_file_identity(
    file: &fs::File,
    path: &Path,
    budget: &ProbeBudget<'_>,
) -> io::Result<crate::win_fs::FileIdentity> {
    let lane = classify_no_follow_lane_budget(path, budget)?;
    budget.check()?;
    let cloned = clone_probe_handle(file)?;
    budget.run_cancellable_in(lane, move |cancelled, deadline| {
        let chk = || probe_step_check(cancelled, deadline);
        crate::win_fs::file_identity_checked(&cloned, &chk)
    })
}

#[cfg(windows)]
fn windows_canonicalize_probe(path: &Path) -> io::Result<PathBuf> {
    let owned = path.to_path_buf();
    run_cancellable_probe_until(
        active_remote_lane(),
        active_probe_deadline(),
        move |cancelled, deadline| {
            let chk = || probe_step_check(cancelled, deadline);
            crate::win_fs::canonicalize_checked(&owned, &chk)
        },
    )
}

#[cfg(windows)]
fn windows_plainly_absent_probe_step(
    path: &Path,
    chk: crate::win_fs::Step<'_>,
) -> io::Result<Option<PathBuf>> {
    match resolve_plainly_absent_root_checked(path, chk) {
        AbsentRootCheck::ConfirmedAbsent(found) => Ok(Some(found)),
        AbsentRootCheck::Indeterminate => Ok(None),
        AbsentRootCheck::TimedOut => Err(probe_timed_out()),
    }
}

#[cfg(windows)]
fn windows_plainly_absent_probe(path: &Path) -> io::Result<Option<PathBuf>> {
    let owned = path.to_path_buf();
    run_cancellable_probe_until(
        active_remote_lane(),
        active_probe_deadline(),
        move |cancelled, deadline| {
            let chk = || probe_step_check(cancelled, deadline);
            windows_plainly_absent_probe_step(&owned, &chk)
        },
    )
}

#[cfg(windows)]
fn windows_lookup_entry_probe(path: &Path) -> io::Result<(bool, crate::win_fs::StableFileId)> {
    let deadline = active_probe_deadline();
    let lane = classify_no_follow_lane_with_remote_checked(path, active_remote_lane(), || {
        if std::time::Instant::now() >= deadline {
            Err(probe_timed_out())
        } else {
            Ok(())
        }
    })?;
    let owned = path.to_path_buf();
    run_cancellable_probe_until(lane, deadline, move |cancelled, deadline| {
        let chk = || probe_step_check(cancelled, deadline);
        windows_lookup_entry_checked(&owned, &chk)
    })
}

#[cfg(windows)]
fn windows_lookup_ancestors_probe(
    anchor: &Path,
    candidate_handle: Option<&fs::File>,
) -> io::Result<CandidateAncestry> {
    let deadline = active_probe_deadline();
    let lane =
        classify_no_follow_lane_with_remote_checked(anchor, ProbeLane::RemoteCandidate, || {
            if std::time::Instant::now() >= deadline {
                Err(probe_timed_out())
            } else {
                Ok(())
            }
        })?;
    if std::time::Instant::now() >= deadline {
        return Err(probe_timed_out());
    }
    let owned = anchor.to_path_buf();
    let cloned = candidate_handle.map(clone_probe_handle).transpose()?;
    run_cancellable_probe_until(lane, deadline, move |cancelled, deadline| {
        let chk = || probe_step_check(cancelled, deadline);
        windows_lookup_ancestors_checked(&owned, cloned.as_ref(), &chk)
    })
}

/// Validates an absolute attachment or reference path without reading file contents.
///
/// # Errors
/// Refuses an unresolved path or home, and any path into a protected store.
pub fn checked_path(path: &Path, fleet_home: &Path) -> io::Result<PathBuf> {
    let home = std::env::home_dir().ok_or_else(|| io::Error::other("user home unavailable"))?;
    check_in_home(path, fleet_home, &home, None)
}

/// Checks a reference for the checkout selected by the session registry.
///
/// # Errors
/// Returns an error for unresolved paths, protected stores, and unsupported mounts.
pub fn checked_reference(
    path: &Path,
    fleet_home: &Path,
    checkout: Option<&Path>,
) -> io::Result<PathBuf> {
    #[cfg(windows)]
    {
        let budget = ProbeBudget::system();
        SourceLocation::resolve_with_budget(path, &budget)?
            .admit_reference_with_budget(fleet_home, checkout, &budget)?
            .map(AdmittedSource::into_path)
            .ok_or_else(|| io::ErrorKind::NotFound.into())
    }
    #[cfg(not(windows))]
    {
        SourceLocation::resolve(path)?
            .reference(fleet_home, checkout)?
            .ok_or_else(|| io::ErrorKind::NotFound.into())
    }
}

#[cfg_attr(
    not(unix),
    expect(
        clippy::unnecessary_wraps,
        reason = "matches the Unix signature while non-Unix mount checks are unimplemented"
    )
)]
fn reference_mount(real: &Path) -> io::Result<()> {
    #[cfg(not(unix))]
    let _ = real;
    #[cfg(unix)]
    if ["/dev", "/proc", "/sys"]
        .iter()
        .any(|root| real.starts_with(root))
    {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    #[cfg(target_os = "macos")]
    {
        let name = rustix::fs::statfs(real)?
            .f_fstypename
            .map(|byte| byte.to_ne_bytes()[0]);
        if matches!(
            name.split(|byte| *byte == 0).next(),
            Some(b"devfs" | b"fdesc" | b"procfs" | b"kernfs")
        ) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
    }
    #[cfg(target_os = "linux")]
    {
        use rustix::fs::OFlags;
        let file = open_without_links(real, OFlags::PATH)?;
        if file.metadata()?.file_type().is_symlink() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        check_filesystem(&file)?;
    }
    Ok(())
}

fn check_in_home(
    path: &Path,
    fleet_home: &Path,
    home: &Path,
    checkout: Option<&Path>,
) -> io::Result<PathBuf> {
    #[cfg(windows)]
    {
        let budget = ProbeBudget::system();
        let location = SourceLocation::resolve_with_budget(path, &budget)?;
        source_policy_with_budget(
            &location,
            fleet_home,
            home,
            checkout,
            None,
            &PolicyOps::system(),
            &budget,
        )?;
        location.verify_existing_with_budget(&budget)
    }
    #[cfg(not(windows))]
    {
        let location = SourceLocation::resolve(path)?;
        source_policy(&location, fleet_home, home, checkout, None)?;
        location.verify_existing()
    }
}

/// A policy-admitted attachment or reference source retaining Windows handle identity.
#[derive(Debug)]
pub struct AdmittedSource {
    path: PathBuf,
    #[cfg(windows)]
    _handle: fs::File,
    #[cfg(windows)]
    id: crate::win_fs::StableFileId,
    #[cfg(windows)]
    deadline: std::time::Instant,
}

impl AdmittedSource {
    /// The canonical path admitted by source policy.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Consumes the admitted source and returns its canonical path.
    #[must_use]
    pub fn into_path(self) -> PathBuf {
        self.path
    }

    /// Verifies that an opened handle matches the admitted file identity on Windows.
    /// On non-Windows platforms this checks only that the admitted path is absolute.
    ///
    /// # Errors
    /// Returns an error if the handle no longer matches the admitted file identity.
    pub fn verify_file(&self, file: &fs::File) -> io::Result<()> {
        #[cfg(windows)]
        {
            self.verify_file_with_budget(file, &ProbeBudget::from_deadline(self.deadline))
        }
        #[cfg(not(windows))]
        {
            if !self.path.is_absolute() {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            let _ = file;
            Ok(())
        }
    }

    #[cfg(windows)]
    fn verify_file_with_budget(&self, file: &fs::File, budget: &ProbeBudget<'_>) -> io::Result<()> {
        if !self.path.is_absolute() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let opened_id = bounded_file_identity(file, &self.path, budget)?
            .stable_id()
            .map_err(|_| io::Error::other("attachment changed before it was opened"))?;
        if opened_id != self.id {
            return Err(io::Error::other("attachment changed before it was opened"));
        }
        Ok(())
    }

    /// Opens the admitted regular file and verifies its identity before returning.
    ///
    /// # Errors
    /// Returns an error for links, non-regular files, identity changes, or OS errors.
    pub fn open_regular(&self) -> io::Result<fs::File> {
        #[cfg(windows)]
        {
            let budget = ProbeBudget::from_deadline(self.deadline);
            self.open_regular_with_budget(&budget)
        }
        #[cfg(not(windows))]
        {
            let file = open_regular(&self.path)?;
            self.verify_file(&file)?;
            Ok(file)
        }
    }

    #[cfg(windows)]
    fn open_regular_with_budget(&self, budget: &ProbeBudget<'_>) -> io::Result<fs::File> {
        let file = open_regular_with_budget(&self.path, budget)?;
        self.verify_file_with_budget(&file, budget)?;
        Ok(file)
    }
}

/// A candidate location for attachment source policy.
#[derive(Debug)]
pub struct SourceLocation<'a> {
    original: &'a Path,
    real: PathBuf,
    missing: Option<(PathBuf, io::Error)>,
    #[cfg(windows)]
    handle: Option<fs::File>,
    #[cfg(windows)]
    deferred_error: Option<io::Error>,
    #[cfg(windows)]
    deadline: std::time::Instant,
    #[cfg(windows)]
    traversed_dirs: Vec<(PathBuf, fs::File)>,
}

/// Rejects relative paths and, on Windows, UNC, device, non-disk verbatim, and non-local drives.
///
/// # Errors
/// Returns `InvalidInput` for non-absolute paths or non-local Windows path prefixes.
pub fn reject_unc_or_device(path: &Path) -> io::Result<()> {
    if !path.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the path must be absolute",
        ));
    }
    #[cfg(windows)]
    {
        use std::path::{Component, Prefix};
        let raw = path.as_os_str().as_encoded_bytes();
        let double_sep =
            raw.len() >= 2 && matches!(raw[0], b'/' | b'\\') && matches!(raw[1], b'/' | b'\\');
        let non_local = || {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "attachment path must be on a local drive",
            )
        };
        let Some(Component::Prefix(prefix)) = path.components().next() else {
            return Err(non_local());
        };
        let drive = match prefix.kind() {
            Prefix::Disk(drive) if !double_sep => drive,
            Prefix::VerbatimDisk(drive) if raw.starts_with(br"\\?\") => drive,
            _ => return Err(non_local()),
        };
        #[cfg(test)]
        DRIVE_CLASSIFY_COUNT.with(|count| count.set(count.get() + 1));
        crate::win_fs::ensure_local_drive_letter(drive).map_err(|_| non_local())?;
    }
    Ok(())
}

impl<'a> SourceLocation<'a> {
    /// Resolves a name or its existing prefix.
    ///
    /// # Errors
    /// Returns an error if the location is uncertain.
    pub fn resolve(path: &'a Path) -> io::Result<Self> {
        #[cfg(windows)]
        {
            Self::resolve_with_budget(path, &ProbeBudget::system())
        }
        #[cfg(not(windows))]
        {
            reject_unc_or_device(path)?;
            let (real, missing) = match path.canonicalize() {
                Ok(real) => (real, None),
                Err(error) if unresolved(&error) => {
                    let (base, name) =
                        missing_location(path, is_loop(&error)).map_err(|_| protected())?;
                    (name, Some((base, error)))
                }
                Err(error) => return Err(error),
            };
            Ok(Self {
                original: path,
                real,
                missing,
            })
        }
    }

    #[cfg(windows)]
    fn resolve_with_budget(path: &'a Path, budget: &ProbeBudget<'_>) -> io::Result<Self> {
        budget.check()?;
        reject_unc_or_device(path)?;
        budget.check()?;
        let (mut handle, mut deferred_error, mut traversed_dirs) = (None, None, Vec::new());
        let resolved = open_source_for_location_bounded(path, budget).map(|opened| {
            handle = Some(opened.file);
            deferred_error = opened.deferred;
            traversed_dirs = opened.traversed_dirs;
            opened.real
        });
        let (real, missing) = match resolved {
            Ok(real) => (real, None),
            Err(error) if error.kind() == io::ErrorKind::TimedOut => return Err(probe_timed_out()),
            Err(error) if unresolved(&error) => {
                let (base, name) =
                    missing_location_windows_bounded(path, ProbeLane::RemoteCandidate, budget)
                        .map_err(|err| {
                            if err.kind() == io::ErrorKind::TimedOut {
                                probe_timed_out()
                            } else {
                                protected()
                            }
                        })?;
                (name, Some((base, error)))
            }
            Err(error) => return Err(error),
        };
        Ok(Self {
            original: path,
            real,
            missing,
            handle,
            deferred_error,
            deadline: budget.deadline,
            traversed_dirs,
        })
    }

    /// The candidate for receiving-checkout selection.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.real
    }

    /// The resolved path when the entry existed and was opened cleanly.
    #[cfg(windows)]
    #[must_use]
    pub fn existing_path(self) -> Option<PathBuf> {
        (self.deferred_error.is_none() && self.handle.is_some()).then_some(self.real)
    }

    #[cfg(not(windows))]
    fn into_admitted(self, check_single_link: bool) -> io::Result<AdmittedSource> {
        if let Some((_, error)) = self.missing {
            return Err(error);
        }
        if check_single_link {
            check_link_count_path(&self.real)?;
        }
        Ok(AdmittedSource { path: self.real })
    }

    #[cfg(windows)]
    fn into_admitted_with_budget(
        self,
        check_single_link: bool,
        budget: &ProbeBudget<'_>,
    ) -> io::Result<AdmittedSource> {
        if let Some(error) = self.deferred_error {
            return Err(error);
        }
        if let Some((_, error)) = self.missing {
            return Err(error);
        }
        let handle = self.handle.ok_or_else(|| {
            io::Error::new(io::ErrorKind::PermissionDenied, "missing source handle")
        })?;
        let real = self.real;
        let lane = classify_no_follow_lane_budget(&real, budget)?;
        let (handle, id, real) = budget.run_cancellable_in(lane, move |cancelled, deadline| {
            let chk = || probe_step_check(cancelled, deadline);
            check_handle_identity_checked(&handle, check_single_link, &chk)?;
            if !is_unnamed_source_stream_checked(&handle, &real, &chk)? {
                return Err(protected());
            }
            let id = crate::win_fs::file_identity_checked(&handle, &chk)?.stable_id()?;
            Ok((handle, id, real))
        })?;
        Ok(AdmittedSource {
            path: real,
            _handle: handle,
            id,
            deadline: budget.deadline,
        })
    }

    #[cfg(windows)]
    fn verify_existing_with_budget(self, budget: &ProbeBudget<'_>) -> io::Result<PathBuf> {
        budget.check()?;
        self.into_admitted_with_budget(true, budget)
            .map(AdmittedSource::into_path)
    }

    #[cfg(any(not(windows), test))]
    fn verify_existing(self) -> io::Result<PathBuf> {
        #[cfg(windows)]
        {
            let budget = ProbeBudget::from_deadline(self.deadline);
            budget.check()?;
            self.verify_existing_with_budget(&budget)
        }
        #[cfg(not(windows))]
        {
            self.into_admitted(true).map(AdmittedSource::into_path)
        }
    }

    /// Applies source policy for an attachment request and retains handle identity.
    ///
    /// # Errors
    /// Returns an error if the source cannot be admitted.
    pub fn admit_attachment(
        self,
        fleet_home: &Path,
        session: crate::SessionId,
    ) -> io::Result<AdmittedSource> {
        #[cfg(windows)]
        {
            let budget = ProbeBudget::from_deadline(self.deadline);
            budget.check()?;
            let home = std::env::home_dir().ok_or_else(protected)?;
            self.admit_attachment_in_with_budget(
                fleet_home,
                &home,
                session,
                &PolicyOps::system(),
                &budget,
            )
        }
        #[cfg(not(windows))]
        {
            let home = std::env::home_dir().ok_or_else(protected)?;
            self.admit_attachment_in(fleet_home, &home, session, &PolicyOps::system())
        }
    }

    #[cfg(windows)]
    fn admit_attachment_in_with_budget(
        self,
        fleet_home: &Path,
        home: &Path,
        session: crate::SessionId,
        ops: &PolicyOps<'_>,
        budget: &ProbeBudget<'_>,
    ) -> io::Result<AdmittedSource> {
        budget.check()?;
        let policy =
            source_policy_with_budget(&self, fleet_home, home, None, Some(session), ops, budget);
        map_attachment_policy_error(policy, true)?;
        self.into_admitted_with_budget(false, budget)
    }

    #[cfg(any(not(windows), test))]
    fn admit_attachment_in(
        self,
        fleet_home: &Path,
        home: &Path,
        session: crate::SessionId,
        ops: &PolicyOps<'_>,
    ) -> io::Result<AdmittedSource> {
        #[cfg(windows)]
        {
            let budget = ProbeBudget::from_ops(ops);
            self.admit_attachment_in_with_budget(fleet_home, home, session, ops, &budget)
        }
        #[cfg(not(windows))]
        {
            let policy = source_policy_with(&self, fleet_home, home, None, Some(session), ops);
            map_attachment_policy_error(policy, false)?;
            self.into_admitted(false)
        }
    }

    /// Applies source policy for an attachment request.
    ///
    /// # Errors
    /// Returns an error if the source cannot be admitted.
    pub fn attachment(self, fleet_home: &Path, session: crate::SessionId) -> io::Result<PathBuf> {
        self.admit_attachment(fleet_home, session)
            .map(AdmittedSource::into_path)
    }

    /// Returns the admitted reference retaining handle identity, or none for an authorized literal.
    ///
    /// # Errors
    /// Returns an error when source policy refuses the location.
    pub fn admit_reference(
        self,
        fleet_home: &Path,
        checkout: Option<&Path>,
    ) -> io::Result<Option<AdmittedSource>> {
        #[cfg(windows)]
        {
            let budget = ProbeBudget::from_deadline(self.deadline);
            budget.check()?;
            self.admit_reference_with_budget(fleet_home, checkout, &budget)
        }
        #[cfg(not(windows))]
        {
            let home = std::env::home_dir().ok_or_else(protected)?;
            source_policy(&self, fleet_home, &home, checkout, None)?;
            if let Some((base, _)) = &self.missing {
                reference_mount(base)?;
                return Ok(None);
            }
            let admitted = self.into_admitted(true)?;
            reference_mount(admitted.path())?;
            Ok(Some(admitted))
        }
    }

    #[cfg(windows)]
    fn admit_reference_with_budget(
        self,
        fleet_home: &Path,
        checkout: Option<&Path>,
        budget: &ProbeBudget<'_>,
    ) -> io::Result<Option<AdmittedSource>> {
        budget.check()?;
        let home = std::env::home_dir().ok_or_else(protected)?;
        source_policy_with_budget(
            &self,
            fleet_home,
            &home,
            checkout,
            None,
            &PolicyOps::system(),
            budget,
        )?;
        if let Some((base, _)) = &self.missing {
            reference_mount(base)?;
            budget.check()?;
            return Ok(None);
        }
        let admitted = self.into_admitted_with_budget(true, budget)?;
        reference_mount(admitted.path())?;
        Ok(Some(admitted))
    }

    /// Returns the admitted reference or none for an authorized literal.
    ///
    /// # Errors
    /// Returns an error when source policy refuses the location.
    pub fn reference(
        self,
        fleet_home: &Path,
        checkout: Option<&Path>,
    ) -> io::Result<Option<PathBuf>> {
        Ok(self
            .admit_reference(fleet_home, checkout)?
            .map(AdmittedSource::into_path))
    }
}

fn map_attachment_policy_error(result: io::Result<()>, keep_native: bool) -> io::Result<()> {
    if keep_native {
        result
    } else {
        result.map_err(|_| protected())
    }
}

#[cfg(windows)]
type AncestorLookupFn<'a> = &'a dyn Fn(&Path, Option<&fs::File>) -> io::Result<CandidateAncestry>;

struct PolicyOps<'a> {
    env_var: &'a dyn Fn(&str) -> Option<std::ffi::OsString>,
    canonicalize: &'a dyn Fn(&Path) -> io::Result<PathBuf>,
    #[cfg(windows)]
    plainly_absent: &'a dyn Fn(&Path) -> io::Result<Option<PathBuf>>,
    #[cfg(windows)]
    lookup_entry: &'a dyn Fn(&Path) -> io::Result<(bool, crate::win_fs::StableFileId)>,
    #[cfg(windows)]
    lookup_ancestors: AncestorLookupFn<'a>,
    #[cfg(all(windows, test))]
    clock: &'a dyn Fn() -> std::time::Instant,
    #[cfg(all(windows, test))]
    probe_timeout: std::time::Duration,
}

impl PolicyOps<'static> {
    fn system() -> Self {
        Self {
            env_var: &|name| std::env::var_os(name),
            #[cfg(windows)]
            canonicalize: &windows_canonicalize_probe,
            #[cfg(not(windows))]
            canonicalize: &|p| fs::canonicalize(p),
            #[cfg(windows)]
            plainly_absent: &windows_plainly_absent_probe,
            #[cfg(windows)]
            lookup_entry: &windows_lookup_entry_probe,
            #[cfg(windows)]
            lookup_ancestors: &windows_lookup_ancestors_probe,
            #[cfg(all(windows, test))]
            clock: &std::time::Instant::now,
            #[cfg(all(windows, test))]
            probe_timeout: WINDOWS_PROBE_TIMEOUT,
        }
    }
}

#[cfg(not(windows))]
fn source_policy(
    location: &SourceLocation<'_>,
    fleet_home: &Path,
    home: &Path,
    checkout: Option<&Path>,
    session: Option<crate::SessionId>,
) -> io::Result<()> {
    source_policy_with(
        location,
        fleet_home,
        home,
        checkout,
        session,
        &PolicyOps::system(),
    )
}

#[cfg(any(not(windows), test))]
fn source_policy_with(
    location: &SourceLocation<'_>,
    fleet_home: &Path,
    home: &Path,
    checkout: Option<&Path>,
    session: Option<crate::SessionId>,
    ops: &PolicyOps<'_>,
) -> io::Result<()> {
    #[cfg(windows)]
    {
        let budget = ProbeBudget::from_ops(ops);
        source_policy_with_budget(location, fleet_home, home, checkout, session, ops, &budget)
    }
    #[cfg(not(windows))]
    {
        source_policy_with_impl(location, fleet_home, home, checkout, session, ops)
    }
}

#[cfg(windows)]
fn source_policy_with_budget(
    location: &SourceLocation<'_>,
    fleet_home: &Path,
    home: &Path,
    checkout: Option<&Path>,
    session: Option<crate::SessionId>,
    ops: &PolicyOps<'_>,
    budget: &ProbeBudget<'_>,
) -> io::Result<()> {
    source_policy_with_impl(location, fleet_home, home, checkout, session, ops, budget)
}

fn source_policy_with_impl(
    location: &SourceLocation<'_>,
    fleet_home: &Path,
    home: &Path,
    checkout: Option<&Path>,
    session: Option<crate::SessionId>,
    ops: &PolicyOps<'_>,
    #[cfg(windows)] budget: &ProbeBudget<'_>,
) -> io::Result<()> {
    let env_var = ops.env_var;
    let real = &location.real;
    #[cfg(windows)]
    let remote_lane = policy_remote_lane_for_candidate_budget(
        location
            .missing
            .as_ref()
            .map_or(real.as_path(), |(base, _)| base.as_path()),
        budget,
    )?;
    #[cfg(windows)]
    let fleet_home = match bounded_canonicalize_path(fleet_home, remote_lane, budget) {
        Ok(path) => path,
        Err(err) if err.kind() == io::ErrorKind::TimedOut => return Err(probe_timed_out()),
        Err(_) => return Err(protected()),
    };
    #[cfg(not(windows))]
    let fleet_home = fleet_home.canonicalize().map_err(|_| protected())?;
    let own_checkout = checkout.filter(|root| {
        root.strip_prefix(fleet_home.join("worktrees"))
            .is_ok_and(|suffix| suffix.components().count() == 2)
    });
    let own = own_checkout.is_some_and(|root| real.starts_with(root))
        || session.is_some_and(|id| {
            let dir = fleet_home.join("attachments").join(id.to_string());
            real.parent()
                .is_some_and(|parent| parent == dir || parent == dir.join("staged"))
        });
    let default_home = home.join(".fleet");
    #[cfg(windows)]
    let inside_default = if own {
        match bounded_canonicalize_path(&default_home, remote_lane, budget) {
            Ok(default) => fleet_home.starts_with(default),
            Err(err) if err.kind() == io::ErrorKind::TimedOut => return Err(probe_timed_out()),
            Err(_) => false,
        }
    } else {
        false
    };
    #[cfg(not(windows))]
    let inside_default = own
        && default_home
            .canonicalize()
            .is_ok_and(|default| fleet_home.starts_with(default));
    let overrides = [
        "CODEX_HOME",
        "CLAUDE_CONFIG_DIR",
        "AGY_CONFIG_DIR",
        "GH_CONFIG_DIR",
        "GNUPGHOME",
        "CLOUDSDK_CONFIG",
        "AZURE_CONFIG_DIR",
        "AWS_SHARED_CREDENTIALS_FILE",
        "AWS_CONFIG_FILE",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
        "AWS_CREDENTIAL_FILE",
        "NPM_CONFIG_USERCONFIG",
        "npm_config_userconfig",
    ]
    .into_iter()
    .filter_map(|name| configured_with(env_var, name));
    let config = std::iter::once(home.join(".config"))
        .chain(configured_with(env_var, "XDG_CONFIG_HOME"))
        .flat_map(|base| CONFIG_STORES.iter().map(move |name| base.join(name)));
    let cargo = configured_with(env_var, "CARGO_HOME")
        .into_iter()
        .flat_map(|base| [base.join("credentials"), base.join("credentials.toml")]);
    let kube = env_var("KUBECONFIG").map(|value| {
        std::env::split_paths(&value)
            .filter(|path| !path.as_os_str().is_empty())
            .collect::<Vec<_>>()
    });
    #[cfg(windows)]
    let (extra_roots, alt_default_fleet): (Vec<PathBuf>, Option<PathBuf>) = {
        let appdata_for = |base: &Path| {
            let roaming = base.join("AppData").join("Roaming");
            let local = base.join("AppData").join("Local");
            [
                roaming.join("Microsoft").join("Credentials"),
                roaming.join("Microsoft").join("Protect"),
                roaming.join("GitHub CLI"),
                roaming.join("gcloud"),
                local.join("Microsoft").join("Credentials"),
                local.join("agy"),
            ]
        };
        let env_roaming = configured_with(env_var, "APPDATA")
            .filter(|p| p.is_absolute())
            .into_iter()
            .flat_map(|roaming| {
                [
                    roaming.join("Microsoft").join("Credentials"),
                    roaming.join("Microsoft").join("Protect"),
                    roaming.join("GitHub CLI"),
                    roaming.join("gcloud"),
                ]
            });
        let env_local = configured_with(env_var, "LOCALAPPDATA")
            .filter(|p| p.is_absolute())
            .into_iter()
            .flat_map(|local| {
                [
                    local.join("Microsoft").join("Credentials"),
                    local.join("agy"),
                ]
            });
        let mut alt_home = Vec::new();
        let mut alt_default_fleet = None;
        if let Some(alt) = configured_with(env_var, "HOME").filter(|path| path.is_absolute())
            && !bounded_same_dir(&alt, home, remote_lane, budget)?
        {
            let alt_fleet = alt.join(".fleet");
            let inside_alt = if own {
                match bounded_canonicalize_path(&alt_fleet, remote_lane, budget) {
                    Ok(default) => fleet_home.starts_with(default),
                    Err(err) if err.kind() == io::ErrorKind::TimedOut => {
                        return Err(probe_timed_out());
                    }
                    Err(_) => false,
                }
            } else {
                false
            };
            if inside_alt {
                alt_default_fleet = Some(alt_fleet);
            }
            alt_home.extend(
                PROTECTED_HOME_PATHS
                    .iter()
                    .copied()
                    .filter(|name| !(inside_alt && *name == ".fleet"))
                    .map(|name| alt.join(name)),
            );
            alt_home.extend(
                CONFIG_STORES
                    .iter()
                    .map(|name| alt.join(".config").join(name)),
            );
            alt_home.extend(appdata_for(&alt));
        }
        (
            appdata_for(home)
                .into_iter()
                .chain(env_roaming)
                .chain(env_local)
                .chain(alt_home)
                .collect(),
            alt_default_fleet,
        )
    };
    let roots = (!own)
        .then(|| fleet_home.clone())
        .into_iter()
        .chain(
            PROTECTED_HOME_PATHS
                .iter()
                .copied()
                .filter(|name| !(inside_default && *name == ".fleet"))
                .map(|name| home.join(name)),
        )
        .chain(overrides)
        .chain(config)
        .chain(cargo)
        .chain(kube.into_iter().flatten())
        .chain(configured_with(env_var, "DOCKER_CONFIG").map(|dir| dir.join("config.json")))
        .chain(configured_with(env_var, "XDG_DATA_HOME").map(|dir| dir.join("keyrings")));
    #[cfg(windows)]
    let roots = roots.chain(extra_roots);
    #[cfg(target_os = "macos")]
    let roots = roots.chain([
        PathBuf::from("/Library/Keychains"),
        PathBuf::from("/System/Library/Keychains"),
    ]);
    #[cfg(windows)]
    {
        if !location.traversed_dirs.is_empty() {
            let roots: Vec<PathBuf> = roots.collect();
            check_against_with_ops_and_budget(
                location.original,
                real,
                location.missing.as_ref().map(|(base, _)| base.as_path()),
                location.handle.as_ref(),
                roots.iter().cloned(),
                ops,
                budget,
            )?;
            for (dir_real, dir_handle) in &location.traversed_dirs {
                let own_dir = own
                    && (own_checkout.is_some_and(|root| dir_real.starts_with(root))
                        || session.is_some_and(|id| {
                            let dir = fleet_home.join("attachments").join(id.to_string());
                            dir_real == &dir || dir_real == &dir.join("staged")
                        }));
                let extra_fleet = (own && !own_dir)
                    .then(|| {
                        std::iter::once(fleet_home.clone())
                            .chain(inside_default.then(|| default_home.clone()))
                            .chain(alt_default_fleet.clone())
                    })
                    .into_iter()
                    .flatten();
                check_against_with_ops_and_budget(
                    dir_real,
                    dir_real,
                    None,
                    Some(dir_handle),
                    roots.iter().cloned().chain(extra_fleet),
                    ops,
                    budget,
                )?;
            }
            return Ok(());
        }
        check_against_with_ops_and_budget(
            location.original,
            real,
            location.missing.as_ref().map(|(base, _)| base.as_path()),
            location.handle.as_ref(),
            roots,
            ops,
            budget,
        )
    }
    #[cfg(not(windows))]
    {
        check_against_with_ops(
            location.original,
            real,
            location.missing.as_ref().map(|(base, _)| base.as_path()),
            roots,
            ops,
        )
    }
}

fn unresolved(error: &io::Error) -> bool {
    absent(error) || error.kind() == io::ErrorKind::InvalidFilename || is_loop(error)
}

fn is_loop(error: &io::Error) -> bool {
    #[cfg(unix)]
    {
        error.raw_os_error() == Some(rustix::io::Errno::LOOP.raw_os_error())
    }
    #[cfg(windows)]
    {
        const ERROR_CANT_RESOLVE_FILENAME: i32 = 1921;
        error.raw_os_error() == Some(ERROR_CANT_RESOLVE_FILENAME)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = error;
        false
    }
}

fn absent(error: &io::Error) -> bool {
    #[cfg(windows)]
    if matches!(error.raw_os_error(), Some(53 | 67)) {
        return false;
    }
    matches!(
        error.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
    )
}

fn protected() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "the path is in a protected store",
    )
}

#[cfg(any(not(windows), test))]
fn missing_location(path: &Path, self_link: bool) -> io::Result<(PathBuf, PathBuf)> {
    #[cfg(windows)]
    {
        let _ = self_link;
        missing_location_windows_checked(path, &|| Ok(()))
    }
    #[cfg(not(windows))]
    missing_location_non_windows(path, self_link)
}

#[cfg(not(windows))]
fn missing_location_non_windows(path: &Path, self_link: bool) -> io::Result<(PathBuf, PathBuf)> {
    for ancestor in path.ancestors().skip(1) {
        let base = match ancestor.canonicalize() {
            Ok(base) => base,
            Err(error) if absent(&error) => continue,
            Err(error) => return Err(error),
        };
        let suffix = path.strip_prefix(ancestor).map_err(io::Error::other)?;
        if suffix
            .components()
            .any(|part| !matches!(part, std::path::Component::Normal(_)))
        {
            return Err(protected());
        }
        let first = suffix
            .components()
            .next()
            .ok_or_else(protected)?
            .as_os_str();
        #[cfg(unix)]
        {
            use rustix::fs::{AtFlags, FileType, OFlags, readlinkat, statat};
            match open_without_links(&base, search_flags() | OFlags::DIRECTORY) {
                Ok(parent) => match statat(&parent, first, AtFlags::SYMLINK_NOFOLLOW) {
                    Err(rustix::io::Errno::NOENT | rustix::io::Errno::NAMETOOLONG) => (),
                    Ok(stat)
                        if self_link
                            && FileType::from_raw_mode(stat.st_mode) == FileType::Symlink
                            && readlinkat(&parent, first, Vec::new())?.to_bytes()
                                == first.as_encoded_bytes() => {}
                    _ => return Err(protected()),
                },
                Err(error) if error.kind() == io::ErrorKind::NotADirectory => {
                    let parent = open_without_links(
                        base.parent().ok_or_else(protected)?,
                        search_flags() | OFlags::DIRECTORY,
                    )?;
                    let entry = statat(
                        parent,
                        base.file_name().ok_or_else(protected)?,
                        AtFlags::SYMLINK_NOFOLLOW,
                    )?;
                    if FileType::from_raw_mode(entry.st_mode) != FileType::RegularFile {
                        return Err(protected());
                    }
                }
                Err(error) => return Err(error),
            }
            let name = base.join(suffix);
            return Ok((base, name));
        }
        #[cfg(not(unix))]
        {
            let _ = (base, first, self_link);
            return Err(protected());
        }
    }
    Err(protected())
}

#[cfg(windows)]
fn normalize_ordinary_curdir(path: &Path) -> io::Result<PathBuf> {
    if path.as_os_str().as_encoded_bytes().starts_with(br"\\?\") {
        return Ok(path.to_path_buf());
    }
    if path
        .components()
        .any(|p| matches!(p, std::path::Component::ParentDir))
    {
        return Err(protected());
    }
    Ok(path.components().collect())
}

#[cfg(windows)]
fn missing_location_windows_checked(
    path: &Path,
    chk: crate::win_fs::Step<'_>,
) -> io::Result<(PathBuf, PathBuf)> {
    let path = normalize_ordinary_curdir(path)?;
    match crate::win_fs::walk_existing_prefix_pinned_no_follow_short_checked(&path, chk) {
        Ok((pinned, tail)) => {
            let parent = pinned.last().ok_or_else(protected)?;
            let first = tail.first().ok_or_else(protected)?;
            match crate::win_fs::open_child_metadata_allow_reparse_checked(parent, first, chk) {
                Err(error) if is_timed_out(&error) => return Err(probe_timed_out()),
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::InvalidFilename
                    ) => {}
                _ => return Err(protected()),
            }
            let base = crate::win_fs::handle_final_path_checked(parent, chk)?;
            let mut name = base.clone();
            for part in &tail {
                name.push(part);
            }
            Ok((base, name))
        }
        Err(error) if is_timed_out(&error) => Err(probe_timed_out()),
        Err(error) if error.kind() == io::ErrorKind::NotADirectory => {
            for ancestor in path.ancestors().skip(1) {
                chk()?;
                match open_source_no_follow_checked(ancestor, chk) {
                    Ok((file, base)) => {
                        chk()?;
                        if !file.metadata()?.is_file() {
                            return Err(protected());
                        }
                        let suffix = path.strip_prefix(ancestor).map_err(|_| protected())?;
                        if suffix.as_os_str().is_empty()
                            || suffix
                                .components()
                                .any(|part| !matches!(part, std::path::Component::Normal(_)))
                        {
                            return Err(protected());
                        }
                        let name = base.join(suffix);
                        return Ok((base, name));
                    }
                    Err(err) if is_timed_out(&err) => return Err(probe_timed_out()),
                    Err(err) if absent(&err) => {}
                    Err(_) => return Err(protected()),
                }
            }
            Err(protected())
        }
        Err(_) => Err(protected()),
    }
}

#[cfg(windows)]
fn missing_location_windows_bounded(
    path: &Path,
    remote_lane: ProbeLane,
    budget: &ProbeBudget<'_>,
) -> io::Result<(PathBuf, PathBuf)> {
    let lane = classify_no_follow_lane_with_budget(path, remote_lane, budget)?;
    let owned = path.to_path_buf();
    budget.run_cancellable_in(lane, move |cancelled, deadline| {
        #[cfg(test)]
        if let Some((target, lanes)) = OBSERVED_MISSING_LOCATION_LANES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_mut()
            && *target == owned
        {
            lanes.push(CURRENT_PROBE_LANE.with(std::cell::Cell::get));
        }
        let chk = || probe_step_check(cancelled, deadline);
        missing_location_windows_checked(&owned, &chk)
    })
}

#[cfg(not(windows))]
fn path_within(path: &Path, root: &Path) -> bool {
    path.starts_with(root)
}

#[cfg(windows)]
fn path_within_windows_bounded(
    path: &Path,
    root: &Path,
    remote_lane: ProbeLane,
    budget: &ProbeBudget<'_>,
) -> io::Result<bool> {
    path_within_windows_bounded_on_pool(path, root, ProbePool::for_lane(remote_lane), budget)
}

#[cfg(windows)]
fn path_within_windows_bounded_on_pool(
    path: &Path,
    root: &Path,
    pool: &ProbePool,
    budget: &ProbeBudget<'_>,
) -> io::Result<bool> {
    if path.starts_with(root) {
        return Ok(true);
    }
    if !crate::win_fs::path_starts_with_ci(path, root) {
        return Ok(false);
    }
    let cand_owned = path.to_path_buf();
    let root_owned = root.to_path_buf();
    let deadline = budget.deadline;
    budget.run_on_pool_until(
        pool,
        || {},
        move |cancelled| {
            let chk = || probe_step_check(cancelled, deadline);
            path_within_windows_checked(&cand_owned, &root_owned, &chk)
        },
    )
}

#[cfg(all(windows, test))]
type ContainmentWalkHook = Arc<dyn Fn(&Path) -> Option<Box<dyn std::any::Any>> + Send + Sync>;

#[cfg(all(windows, test))]
static ON_CONTAINMENT_WALK: std::sync::Mutex<Option<ContainmentWalkHook>> =
    std::sync::Mutex::new(None);

#[cfg(windows)]
fn path_within_windows_checked(
    path: &Path,
    root: &Path,
    chk: crate::win_fs::Step<'_>,
) -> io::Result<bool> {
    use std::path::Component;
    if path.starts_with(root) {
        return Ok(true);
    }
    if !crate::win_fs::path_starts_with_ci(path, root) {
        return Ok(false);
    }
    let root_parts: Vec<_> = root.components().collect();
    let cand_parts: Vec<_> = path.components().take(root_parts.len()).collect();
    let mut distinct_prefix = false;
    for (idx, (c, r)) in cand_parts.iter().zip(&root_parts).enumerate() {
        if matches!((c, r), (Component::Normal(a), Component::Normal(b)) if a != b) {
            let cand_prefix: PathBuf = cand_parts[..=idx].iter().collect();
            let root_prefix: PathBuf = root_parts[..=idx].iter().collect();
            #[cfg(test)]
            let _walk_guard = {
                let hook = ON_CONTAINMENT_WALK
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                hook.and_then(|cb| cb(&cand_prefix))
            };
            if distinct_case_sensitive_entries_checked(&cand_prefix, &root_prefix, chk)? {
                distinct_prefix = true;
                break;
            }
        }
    }
    if !distinct_prefix {
        return Ok(true);
    }
    Ok(!protected_root_allows_sibling_exception_checked(
        path, root, chk,
    )?)
}

#[cfg(windows)]
fn handle_proven_distinct_checked(
    cf: &fs::File,
    csid: crate::win_fs::StableFileId,
    rf: &fs::File,
    rid: crate::win_fs::FileIdentity,
    rsid: crate::win_fs::StableFileId,
    chk: crate::win_fs::Step<'_>,
) -> io::Result<bool> {
    if csid == rsid {
        return Ok(false);
    }
    let res = if rid.is_dir() {
        crate::win_fs::is_proven_outside_dir_handle_checked(cf, rf, chk)
    } else {
        crate::win_fs::is_proven_distinct_file_handle_checked(cf, rf, chk)
    };
    match res {
        Ok(outside) => Ok(outside),
        Err(err) if is_timed_out(&err) => Err(probe_timed_out()),
        Err(_) => Ok(false),
    }
}

#[cfg(windows)]
fn open_candidate_anchor_no_follow_checked(
    path: &Path,
    chk: crate::win_fs::Step<'_>,
) -> io::Result<(fs::File, crate::win_fs::StableFileId)> {
    match open_source_no_follow_checked(path, chk) {
        Ok((f, _)) => {
            let id = crate::win_fs::file_identity_checked(&f, chk)?.stable_id()?;
            Ok((f, id))
        }
        Err(err) if is_timed_out(&err) => Err(probe_timed_out()),
        Err(err) if absent(&err) => {
            let norm = normalize_ordinary_curdir(path)?;
            let (mut pinned, _) =
                crate::win_fs::walk_existing_prefix_pinned_no_follow_no_retry_checked(&norm, chk)?;
            let anc = pinned.pop().ok_or_else(protected)?;
            let id = crate::win_fs::file_identity_checked(&anc, chk)?.stable_id()?;
            Ok((anc, id))
        }
        Err(err) => Err(err),
    }
}

#[cfg(windows)]
#[derive(Debug, PartialEq, Eq)]
enum AbsentRootCheck {
    ConfirmedAbsent(PathBuf),
    Indeterminate,
    TimedOut,
}

#[cfg(windows)]
fn check_blocking_regular_entry(
    entry: &fs::File,
    suffix: &Path,
    chk: crate::win_fs::Step<'_>,
) -> AbsentRootCheck {
    let id = match crate::win_fs::file_identity_checked(entry, chk) {
        Ok(id) => id,
        Err(err) if is_timed_out(&err) => return AbsentRootCheck::TimedOut,
        Err(_) => return AbsentRootCheck::Indeterminate,
    };
    if id.is_reparse_point() || id.is_dir() || id.stable_id().is_err() {
        return AbsentRootCheck::Indeterminate;
    }
    match crate::win_fs::handle_final_path_checked(entry, chk) {
        Ok(base) => AbsentRootCheck::ConfirmedAbsent(base.join(suffix)),
        Err(err) if is_timed_out(&err) => AbsentRootCheck::TimedOut,
        Err(_) => AbsentRootCheck::Indeterminate,
    }
}

#[cfg(windows)]
fn resolve_blocking_regular_file_ancestor_checked(
    norm: &Path,
    chk: crate::win_fs::Step<'_>,
) -> AbsentRootCheck {
    for ancestor in norm.ancestors().skip(1) {
        match chk() {
            Ok(()) => {}
            Err(err) if is_timed_out(&err) => return AbsentRootCheck::TimedOut,
            Err(_) => return AbsentRootCheck::Indeterminate,
        }
        let Ok(suffix) = norm.strip_prefix(ancestor) else {
            return AbsentRootCheck::Indeterminate;
        };
        if suffix.as_os_str().is_empty()
            || suffix
                .components()
                .any(|part| !matches!(part, std::path::Component::Normal(_)))
        {
            return AbsentRootCheck::Indeterminate;
        }
        match crate::win_fs::open_entry_walk_pinned_no_follow_checked(ancestor, true, chk) {
            Ok((_pin, entry)) => return check_blocking_regular_entry(&entry, suffix, chk),
            Err(err) if is_timed_out(&err) => return AbsentRootCheck::TimedOut,
            Err(err) if absent(&err) => {}
            Err(_) => return AbsentRootCheck::Indeterminate,
        }
    }
    AbsentRootCheck::Indeterminate
}

#[cfg(all(test, windows))]
fn resolve_plainly_absent_root(root: &Path) -> Option<PathBuf> {
    match resolve_plainly_absent_root_checked(root, &|| Ok(())) {
        AbsentRootCheck::ConfirmedAbsent(path) => Some(path),
        AbsentRootCheck::Indeterminate | AbsentRootCheck::TimedOut => None,
    }
}

#[cfg(windows)]
fn resolve_plainly_absent_root_checked(
    root: &Path,
    chk: crate::win_fs::Step<'_>,
) -> AbsentRootCheck {
    let Ok(norm) = normalize_ordinary_curdir(root) else {
        return AbsentRootCheck::Indeterminate;
    };
    match crate::win_fs::walk_existing_prefix_pinned_no_follow_no_retry_allow_short_checked(
        &norm, chk,
    ) {
        Ok((pinned, tail)) => {
            let (Some(parent), Some(first)) = (pinned.last(), tail.first()) else {
                return AbsentRootCheck::Indeterminate;
            };
            match crate::win_fs::open_child_metadata_allow_reparse_checked(parent, first, chk) {
                Err(err) if is_timed_out(&err) => return AbsentRootCheck::TimedOut,
                Err(err) if absent(&err) => {}
                _ => return AbsentRootCheck::Indeterminate,
            }
            let mut resolved = match crate::win_fs::handle_final_path_checked(parent, chk) {
                Ok(path) => path,
                Err(err) if is_timed_out(&err) => return AbsentRootCheck::TimedOut,
                Err(_) => return AbsentRootCheck::Indeterminate,
            };
            for part in &tail {
                resolved.push(part);
            }
            return AbsentRootCheck::ConfirmedAbsent(resolved);
        }
        Err(err) if is_timed_out(&err) => return AbsentRootCheck::TimedOut,
        Err(err) if err.kind() == io::ErrorKind::NotADirectory => {
            return resolve_blocking_regular_file_ancestor_checked(&norm, chk);
        }
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {}
        Err(_) => return AbsentRootCheck::Indeterminate,
    }
    for ancestor in norm.ancestors().skip(1) {
        match chk() {
            Ok(()) => {}
            Err(err) if is_timed_out(&err) => return AbsentRootCheck::TimedOut,
            Err(_) => return AbsentRootCheck::Indeterminate,
        }
        let Ok(suffix) = norm.strip_prefix(ancestor) else {
            return AbsentRootCheck::Indeterminate;
        };
        if suffix.as_os_str().is_empty()
            || suffix
                .components()
                .any(|part| !matches!(part, std::path::Component::Normal(_)))
        {
            return AbsentRootCheck::Indeterminate;
        }
        let canonical_parent = match crate::win_fs::canonicalize_checked(ancestor, chk) {
            Ok(dir) => dir,
            Err(err) if is_timed_out(&err) => return AbsentRootCheck::TimedOut,
            Err(err) if absent(&err) => continue,
            Err(_) => return AbsentRootCheck::Indeterminate,
        };
        let parent_pin = match crate::win_fs::open_dir_walk_pinned_traverse_no_follow_checked(
            &canonical_parent,
            false,
            chk,
        ) {
            Ok(pin) => pin,
            Err(err) if is_timed_out(&err) => return AbsentRootCheck::TimedOut,
            Err(err) if err.kind() == io::ErrorKind::NotADirectory => {
                return match crate::win_fs::open_entry_walk_pinned_no_follow_checked(
                    &canonical_parent,
                    true,
                    chk,
                ) {
                    Ok((_pin, entry)) => check_blocking_regular_entry(&entry, suffix, chk),
                    Err(e) if is_timed_out(&e) => AbsentRootCheck::TimedOut,
                    Err(_) => AbsentRootCheck::Indeterminate,
                };
            }
            Err(_) => return AbsentRootCheck::Indeterminate,
        };
        match crate::win_fs::file_identity_checked(parent_pin.dir(), chk)
            .and_then(|id| id.stable_id())
        {
            Ok(_) => {}
            Err(err) if is_timed_out(&err) => return AbsentRootCheck::TimedOut,
            Err(_) => return AbsentRootCheck::Indeterminate,
        }
        let Some(first) = suffix
            .components()
            .next()
            .map(std::path::Component::as_os_str)
        else {
            return AbsentRootCheck::Indeterminate;
        };
        match crate::win_fs::open_child_metadata_allow_reparse_checked(parent_pin.dir(), first, chk)
        {
            Err(err) if is_timed_out(&err) => return AbsentRootCheck::TimedOut,
            Err(err) if absent(&err) => {}
            _ => return AbsentRootCheck::Indeterminate,
        }
        return match crate::win_fs::handle_final_path_checked(parent_pin.dir(), chk) {
            Ok(base) => AbsentRootCheck::ConfirmedAbsent(base.join(suffix)),
            Err(err) if is_timed_out(&err) => AbsentRootCheck::TimedOut,
            Err(_) => AbsentRootCheck::Indeterminate,
        };
    }
    AbsentRootCheck::Indeterminate
}

#[cfg(windows)]
fn protected_root_allows_sibling_exception_checked(
    cand_path: &Path,
    root: &Path,
    chk: crate::win_fs::Step<'_>,
) -> io::Result<bool> {
    let (cf, csid) = match open_candidate_anchor_no_follow_checked(cand_path, chk) {
        Ok(anchor) => anchor,
        Err(err) if is_timed_out(&err) => return Err(probe_timed_out()),
        Err(_) => return Ok(false),
    };
    let check_resolved = || -> io::Result<bool> {
        let dest = match crate::win_fs::canonicalize_checked(root, chk) {
            Ok(dest) => dest,
            Err(err) if is_timed_out(&err) => return Err(probe_timed_out()),
            Err(_) => return Ok(false),
        };
        let (df, _) = match open_source_no_follow_checked(&dest, chk) {
            Ok(pair) => pair,
            Err(err) if is_timed_out(&err) => return Err(probe_timed_out()),
            Err(_) => return Ok(false),
        };
        let did = match crate::win_fs::file_identity_checked(&df, chk) {
            Ok(id) => id,
            Err(err) if is_timed_out(&err) => return Err(probe_timed_out()),
            Err(_) => return Ok(false),
        };
        let Ok(dsid) = did.stable_id() else {
            return Ok(false);
        };
        handle_proven_distinct_checked(&cf, csid, &df, did, dsid, chk)
    };
    let check_handle = |rf: &fs::File| -> io::Result<bool> {
        let rid = match crate::win_fs::file_identity_checked(rf, chk) {
            Ok(id) => id,
            Err(err) if is_timed_out(&err) => return Err(probe_timed_out()),
            Err(_) => return Ok(false),
        };
        let Ok(rsid) = rid.stable_id() else {
            return Ok(false);
        };
        handle_proven_distinct_checked(&cf, csid, rf, rid, rsid, chk)
    };
    let Ok(norm_root) = normalize_ordinary_curdir(root) else {
        return Ok(false);
    };
    match crate::win_fs::inspect_walk_no_follow_checked(&norm_root, chk) {
        Ok(
            crate::win_fs::WalkProbe::Entry(rf)
            | crate::win_fs::WalkProbe::BlockedByRegularFile(rf),
        ) => check_handle(&rf),
        Ok(crate::win_fs::WalkProbe::ReparseEntry(rf)) => {
            let rid = match crate::win_fs::file_identity_checked(&rf, chk) {
                Ok(id) => id,
                Err(err) if is_timed_out(&err) => return Err(probe_timed_out()),
                Err(_) => return Ok(false),
            };
            let Ok(rsid) = rid.stable_id() else {
                return Ok(false);
            };
            if csid == rsid {
                Ok(false)
            } else {
                check_resolved()
            }
        }
        Ok(crate::win_fs::WalkProbe::IntermediateReparse) => check_resolved(),
        Ok(crate::win_fs::WalkProbe::AbsentOrdinary) => Ok(true),
        Err(err) if is_timed_out(&err) => Err(probe_timed_out()),
        Err(_) => Ok(false),
    }
}

#[cfg(windows)]
fn distinct_case_sensitive_entries_checked(
    cand_prefix: &Path,
    root_prefix: &Path,
    chk: crate::win_fs::Step<'_>,
) -> io::Result<bool> {
    let open_id = |p: &Path| -> io::Result<_> {
        let (f, final_path) = open_source_no_follow_checked(p, chk)?;
        let id = crate::win_fs::file_identity_checked(&f, chk)?;
        Ok((f, final_path, id, id.stable_id()?))
    };
    let (cf, cand_final, _, csid) = match open_id(cand_prefix) {
        Ok(info) => info,
        Err(err) if is_timed_out(&err) => return Err(probe_timed_out()),
        Err(_) => return Ok(false),
    };
    let Ok(norm_root) = normalize_ordinary_curdir(root_prefix) else {
        return Ok(false);
    };
    match crate::win_fs::open_entry_walk_pinned_no_follow_checked(&norm_root, true, chk) {
        Ok((_pin, rf)) => {
            let rid = match crate::win_fs::file_identity_checked(&rf, chk) {
                Ok(id) => id,
                Err(err) if is_timed_out(&err) => return Err(probe_timed_out()),
                Err(_) => return Ok(false),
            };
            let Ok(rsid) = rid.stable_id() else {
                return Ok(false);
            };
            if !rid.is_reparse_point() {
                return handle_proven_distinct_checked(&cf, csid, &rf, rid, rsid, chk);
            }
            if csid == rsid {
                return Ok(false);
            }
            let dest = match crate::win_fs::canonicalize_checked(root_prefix, chk) {
                Ok(dest) => dest,
                Err(err) if is_timed_out(&err) => return Err(probe_timed_out()),
                Err(_) => return Ok(false),
            };
            match open_id(&dest) {
                Ok((df, _, did, dsid)) => {
                    handle_proven_distinct_checked(&cf, csid, &df, did, dsid, chk)
                }
                Err(err) if is_timed_out(&err) => Err(probe_timed_out()),
                Err(_) => Ok(false),
            }
        }
        Err(err) if is_timed_out(&err) => Err(probe_timed_out()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            if cand_final.file_name() != cand_prefix.file_name() {
                return Ok(false);
            }
            let (Some(cp), Some(rp)) = (cand_prefix.parent(), root_prefix.parent()) else {
                return Ok(false);
            };
            let (_, _, ci, c_id) = match open_id(cp) {
                Ok(info) => info,
                Err(err) if is_timed_out(&err) => return Err(probe_timed_out()),
                Err(_) => return Ok(false),
            };
            let (_, _, ri, r_id) = match open_id(rp) {
                Ok(info) => info,
                Err(err) if is_timed_out(&err) => return Err(probe_timed_out()),
                Err(_) => return Ok(false),
            };
            Ok(ci.is_dir() && ri.is_dir() && c_id == r_id)
        }
        Err(_) => Ok(false),
    }
}

#[cfg(all(test, windows))]
fn check_against(
    path: &Path,
    real: &Path,
    existing: Option<&Path>,
    roots: impl Iterator<Item = PathBuf>,
) -> io::Result<()> {
    check_against_inner(path, real, existing, None, roots)
}

#[cfg(windows)]
enum CachedFileId {
    Pending,
    Known(crate::win_fs::StableFileId),
    Unavailable,
}

#[cfg(windows)]
enum CachedAncestors {
    Pending,
    Known(CandidateAncestry),
    Unavailable,
}

#[cfg(windows)]
fn is_unc_path(path: &Path) -> bool {
    use std::path::{Component, Prefix};
    matches!(
        path.components().next(),
        Some(Component::Prefix(prefix))
            if matches!(
                prefix.kind(),
                Prefix::UNC(..) | Prefix::VerbatimUNC(..) | Prefix::DeviceNS(..)
            )
    )
}

#[cfg(windows)]
fn is_local_drive_root_path(path: &Path) -> bool {
    use std::path::{Component, Prefix};
    let mut parts = path.components();
    matches!(
        (parts.next(), parts.next(), parts.next()),
        (
            Some(Component::Prefix(prefix)),
            Some(Component::RootDir),
            None
        ) if matches!(prefix.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_))
    )
}

#[cfg(windows)]
fn handle_is_local_volume_root_checked(
    norm: &Path,
    root_handle: &fs::File,
    chk: crate::win_fs::Step<'_>,
) -> io::Result<bool> {
    if is_unc_path(norm) {
        return Ok(false);
    }
    match crate::win_fs::ensure_handle_on_local_disk_checked(root_handle, chk) {
        Ok(()) => {}
        Err(err) if is_timed_out(&err) => return Err(probe_timed_out()),
        Err(_) => return Ok(false),
    }
    match crate::win_fs::handle_final_path_checked(root_handle, chk) {
        Ok(final_root) => Ok(is_local_drive_root_path(&final_root)),
        Err(err) if is_timed_out(&err) => Err(probe_timed_out()),
        Err(_) => Ok(false),
    }
}

#[cfg(all(test, windows))]
fn windows_lookup_entry(path: &Path) -> io::Result<(bool, crate::win_fs::StableFileId)> {
    windows_lookup_entry_checked(path, &|| Ok(()))
}

#[cfg(windows)]
fn windows_lookup_entry_checked(
    path: &Path,
    chk: crate::win_fs::Step<'_>,
) -> io::Result<(bool, crate::win_fs::StableFileId)> {
    let (_pin, file) = crate::win_fs::open_entry_walk_pinned_no_follow_checked(path, false, chk)?;
    let id = crate::win_fs::file_identity_checked(&file, chk)?;
    Ok((id.is_dir(), id.stable_id()?))
}

#[cfg(windows)]
fn windows_lookup_ancestors_checked(
    anchor: &Path,
    candidate_handle: Option<&fs::File>,
    chk: crate::win_fs::Step<'_>,
) -> io::Result<CandidateAncestry> {
    windows_lookup_ancestors_counted_checked(anchor, candidate_handle, chk)
        .map(|(ancestry, _)| ancestry)
}

#[cfg(all(test, windows))]
fn windows_lookup_ancestors_counted(
    anchor: &Path,
    candidate_handle: Option<&fs::File>,
) -> io::Result<(CandidateAncestry, usize)> {
    windows_lookup_ancestors_counted_checked(anchor, candidate_handle, &|| Ok(()))
}

#[cfg(windows)]
fn windows_lookup_ancestors_counted_checked(
    anchor: &Path,
    candidate_handle: Option<&fs::File>,
    chk: crate::win_fs::Step<'_>,
) -> io::Result<(CandidateAncestry, usize)> {
    let norm = normalize_ordinary_curdir(anchor)?;
    if norm.parent().is_none() {
        let (id, complete_local_volume, opens) = if let Some(handle) = candidate_handle {
            let id = crate::win_fs::file_identity_checked(handle, chk)?.stable_id()?;
            (
                id,
                handle_is_local_volume_root_checked(&norm, handle, chk)?,
                0,
            )
        } else {
            let (_pin, file) =
                crate::win_fs::open_entry_walk_pinned_no_follow_checked(&norm, false, chk)?;
            let id = crate::win_fs::file_identity_checked(&file, chk)?.stable_id()?;
            (
                id,
                handle_is_local_volume_root_checked(&norm, &file, chk)?,
                1,
            )
        };
        return Ok((
            CandidateAncestry {
                ids: vec![id],
                complete_local_volume,
            },
            opens,
        ));
    }
    let mut open_attempts = 0usize;
    let (pinned, tail) =
        crate::win_fs::walk_existing_prefix_pinned_no_follow_no_retry_allow_short_counted_checked(
            &norm,
            || open_attempts += 1,
            chk,
        )?;
    if tail.len() != 1 {
        return Err(io::ErrorKind::NotFound.into());
    }
    let root_is_local = match pinned.first() {
        Some(root) => handle_is_local_volume_root_checked(&norm, root, chk)?,
        None => false,
    };
    let mut ids = Vec::with_capacity(pinned.len() + 1);
    for dir in &pinned {
        ids.push(crate::win_fs::file_identity_checked(dir, chk)?.stable_id()?);
    }
    let (leaf_id, leaf_is_local) = if let Some(handle) = candidate_handle {
        let id = crate::win_fs::file_identity_checked(handle, chk)?.stable_id()?;
        let local = match crate::win_fs::ensure_handle_on_local_disk_checked(handle, chk) {
            Ok(()) => true,
            Err(err) if is_timed_out(&err) => return Err(probe_timed_out()),
            Err(_) => false,
        };
        (id, local)
    } else {
        let parent = pinned.last().ok_or_else(protected)?;
        chk()?;
        open_attempts += 1;
        let leaf = crate::win_fs::open_rel_checked(
            parent,
            Some(&tail[0]),
            (
                crate::win_fs::FILE_READ_ATTRIBUTES | crate::win_fs::SYNCHRONIZE,
                crate::win_fs::SHARE_ALL,
                crate::win_fs::ChildKind::Any,
                true,
            ),
            chk,
        )?;
        let id = crate::win_fs::file_identity_checked(&leaf, chk)?.stable_id()?;
        let local = match crate::win_fs::ensure_handle_on_local_disk_checked(&leaf, chk) {
            Ok(()) => true,
            Err(err) if is_timed_out(&err) => return Err(probe_timed_out()),
            Err(_) => false,
        };
        (id, local)
    };
    ids.push(leaf_id);
    Ok((
        CandidateAncestry {
            ids,
            complete_local_volume: root_is_local && leaf_is_local,
        },
        open_attempts,
    ))
}

#[cfg(all(test, windows))]
fn check_against_inner(
    path: &Path,
    real: &Path,
    existing: Option<&Path>,
    candidate_handle: Option<&fs::File>,
    roots: impl Iterator<Item = PathBuf>,
) -> io::Result<()> {
    check_against_with_ops(
        path,
        real,
        existing,
        candidate_handle,
        roots,
        &PolicyOps::system(),
    )
}

#[cfg(all(test, windows))]
fn check_against_with(
    path: &Path,
    real: &Path,
    existing: Option<&Path>,
    candidate_handle: Option<&fs::File>,
    roots: impl Iterator<Item = PathBuf>,
    canonicalize: &dyn Fn(&Path) -> io::Result<PathBuf>,
) -> io::Result<()> {
    let ops = PolicyOps {
        canonicalize,
        ..PolicyOps::system()
    };
    check_against_with_ops(path, real, existing, candidate_handle, roots, &ops)
}

#[cfg(windows)]
fn run_ops_canonicalize(
    ops: &PolicyOps<'_>,
    root: &Path,
    remote_lane: ProbeLane,
    budget: &ProbeBudget<'_>,
) -> io::Result<PathBuf> {
    budget.check()?;
    let guard = ActiveProbeGuard::set(budget.deadline, remote_lane);
    let res = (ops.canonicalize)(root);
    drop(guard);
    match res {
        Err(err) if err.kind() == io::ErrorKind::TimedOut => Err(probe_timed_out()),
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => Err(err),
        Ok(path) => {
            budget.check()?;
            Ok(path)
        }
        Err(err) => {
            if absent(&err) {
                budget.check()?;
            }
            Err(err)
        }
    }
}

#[cfg(windows)]
fn run_ops_plainly_absent(
    ops: &PolicyOps<'_>,
    root: &Path,
    remote_lane: ProbeLane,
    budget: &ProbeBudget<'_>,
) -> io::Result<Option<PathBuf>> {
    budget.check()?;
    let guard = ActiveProbeGuard::set(budget.deadline, remote_lane);
    let res = (ops.plainly_absent)(root);
    drop(guard);
    match res {
        Err(err) if err.kind() == io::ErrorKind::TimedOut => Err(probe_timed_out()),
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => Err(err),
        Ok(found) => {
            budget.check()?;
            Ok(found)
        }
        Err(_) => {
            budget.check()?;
            Ok(None)
        }
    }
}

#[cfg(windows)]
fn run_ops_lookup_entry(
    ops: &PolicyOps<'_>,
    path: &Path,
    remote_lane: ProbeLane,
    budget: &ProbeBudget<'_>,
) -> io::Result<(bool, crate::win_fs::StableFileId)> {
    budget.check()?;
    let guard = ActiveProbeGuard::set(budget.deadline, remote_lane);
    let res = (ops.lookup_entry)(path);
    drop(guard);
    match res {
        Err(err) if err.kind() == io::ErrorKind::TimedOut => Err(probe_timed_out()),
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => Err(err),
        Ok(info) => {
            budget.check()?;
            Ok(info)
        }
        Err(err) => {
            if absent(&err) {
                budget.check()?;
            }
            Err(err)
        }
    }
}

#[cfg(windows)]
fn run_ops_lookup_ancestors(
    ops: &PolicyOps<'_>,
    anchor: &Path,
    candidate_handle: Option<&fs::File>,
    remote_lane: ProbeLane,
    budget: &ProbeBudget<'_>,
) -> io::Result<CandidateAncestry> {
    budget.check()?;
    let guard = ActiveProbeGuard::set(budget.deadline, remote_lane);
    let res = (ops.lookup_ancestors)(anchor, candidate_handle);
    drop(guard);
    match res {
        Err(err) if err.kind() == io::ErrorKind::TimedOut => Err(probe_timed_out()),
        Ok(ancestry) => {
            budget.check()?;
            Ok(ancestry)
        }
        Err(err) => Err(err),
    }
}

#[cfg(any(not(windows), test))]
fn check_against_with_ops(
    path: &Path,
    real: &Path,
    existing: Option<&Path>,
    #[cfg(windows)] candidate_handle: Option<&fs::File>,
    roots: impl Iterator<Item = PathBuf>,
    ops: &PolicyOps<'_>,
) -> io::Result<()> {
    #[cfg(windows)]
    {
        let budget = ProbeBudget::from_ops(ops);
        check_against_with_ops_and_budget(
            path,
            real,
            existing,
            candidate_handle,
            roots,
            ops,
            &budget,
        )
    }
    #[cfg(not(windows))]
    {
        check_against_with_ops_impl(path, real, existing, roots, ops)
    }
}

#[cfg(windows)]
fn check_against_with_ops_and_budget(
    path: &Path,
    real: &Path,
    existing: Option<&Path>,
    candidate_handle: Option<&fs::File>,
    roots: impl Iterator<Item = PathBuf>,
    ops: &PolicyOps<'_>,
    budget: &ProbeBudget<'_>,
) -> io::Result<()> {
    check_against_with_ops_impl(path, real, existing, candidate_handle, roots, ops, budget)
}

fn check_against_with_ops_impl(
    path: &Path,
    real: &Path,
    existing: Option<&Path>,
    #[cfg(windows)] candidate_handle: Option<&fs::File>,
    roots: impl Iterator<Item = PathBuf>,
    ops: &PolicyOps<'_>,
    #[cfg(windows)] budget: &ProbeBudget<'_>,
) -> io::Result<()> {
    #[cfg(unix)]
    let ancestors: Vec<_> = existing
        .unwrap_or(real)
        .ancestors()
        .map(|ancestor| fs::metadata(ancestor).map(|meta| identity(&meta)))
        .collect::<io::Result<_>>()?;
    #[cfg(windows)]
    let remote_lane = policy_remote_lane_for_candidate_budget(existing.unwrap_or(real), budget)?;
    #[cfg(windows)]
    let mut candidate_state = WindowsCandidateState {
        real,
        existing,
        handle: candidate_handle,
        remote_lane,
        id: CachedFileId::Pending,
        ancestors: CachedAncestors::Pending,
    };
    #[cfg(windows)]
    let mut seen_roots = std::collections::HashSet::new();
    for root in roots {
        #[cfg(windows)]
        if !seen_roots.insert(root.clone()) {
            continue;
        }
        #[cfg(windows)]
        budget.check()?;
        if !root.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "protected store location is not absolute",
            ));
        }
        #[cfg(windows)]
        if path_within_windows_bounded(path, &root, remote_lane, budget)?
            || path_within_windows_bounded(real, &root, remote_lane, budget)?
        {
            return Err(protected());
        }
        #[cfg(not(windows))]
        if path_within(path, &root) || path_within(real, &root) {
            return Err(protected());
        }
        #[cfg(windows)]
        let canon_res = run_ops_canonicalize(ops, &root, remote_lane, budget);
        #[cfg(not(windows))]
        let canon_res = (ops.canonicalize)(&root);
        let protected_root = match canon_res {
            Ok(protected) => protected,
            Err(error) if absent(&error) => {
                #[cfg(windows)]
                {
                    let missing_root = run_ops_plainly_absent(ops, &root, remote_lane, budget)?
                        .ok_or_else(protected)?;
                    if existing.is_some() {
                        if needs_cross_authority_handle_check(real, &missing_root) {
                            let missing_base = match missing_location_windows_bounded(
                                &missing_root,
                                remote_lane,
                                budget,
                            ) {
                                Ok((base, _)) => base,
                                Err(err) if is_timed_out(&err) => {
                                    return Err(probe_timed_out());
                                }
                                Err(_) => missing_root.clone(),
                            };
                            if windows_matches_protected_handle_bounded(
                                real,
                                existing,
                                &missing_base,
                                remote_lane,
                                budget,
                            )? {
                                return Err(protected());
                            }
                        }
                        if path_within_windows_bounded(real, &missing_root, remote_lane, budget)? {
                            return Err(protected());
                        }
                    }
                }
                #[cfg(not(windows))]
                if existing.is_some() && path_within(real, &missing_location(&root, false)?.1) {
                    return Err(protected());
                }
                continue;
            }
            Err(error) => return Err(error),
        };
        #[cfg(windows)]
        let inside = path_within_windows_bounded(real, &protected_root, remote_lane, budget)?
            || windows_matches_protected_root(&mut candidate_state, &protected_root, ops, budget)?
            || (needs_cross_authority_handle_check(real, &protected_root)
                && windows_matches_protected_handle_bounded(
                    real,
                    existing,
                    &protected_root,
                    remote_lane,
                    budget,
                )?);
        #[cfg(not(windows))]
        let inside = path_within(real, &protected_root);
        #[cfg(unix)]
        let inside = inside || ancestors.contains(&identity(&fs::metadata(protected_root)?));
        if inside {
            return Err(protected());
        }
    }
    Ok(())
}

#[cfg(not(windows))]
#[cfg_attr(
    not(any(unix, windows)),
    expect(
        clippy::unnecessary_wraps,
        reason = "matches the Unix and Windows signature on other platforms"
    )
)]
fn check_link_count_path(real: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        check_link_count(&fs::metadata(real)?)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = real;
        Ok(())
    }
}

#[cfg(windows)]
struct WindowsCandidateState<'a> {
    real: &'a Path,
    existing: Option<&'a Path>,
    handle: Option<&'a fs::File>,
    remote_lane: ProbeLane,
    id: CachedFileId,
    ancestors: CachedAncestors,
}

#[cfg(windows)]
fn windows_matches_protected_root(
    candidate: &mut WindowsCandidateState<'_>,
    protected_root: &Path,
    ops: &PolicyOps<'_>,
    budget: &ProbeBudget<'_>,
) -> io::Result<bool> {
    let remote_lane = candidate.remote_lane;
    let (is_dir, psid) = match run_ops_lookup_entry(ops, protected_root, remote_lane, budget) {
        Ok(info) => info,
        Err(err) if absent(&err) => {
            if run_ops_plainly_absent(ops, protected_root, remote_lane, budget)?.is_some() {
                return Ok(false);
            }
            return Err(protected());
        }
        Err(err) => return Err(err),
    };
    if !is_dir {
        if candidate.existing.is_some() {
            return Ok(false);
        }
        if matches!(candidate.id, CachedFileId::Pending) {
            let resolved = if let Some(handle) = candidate.handle {
                match bounded_file_identity(handle, candidate.real, budget) {
                    Ok(cid) => cid.stable_id().ok(),
                    Err(err) if err.kind() == io::ErrorKind::TimedOut => {
                        return Err(probe_timed_out());
                    }
                    Err(_) => None,
                }
            } else {
                match run_ops_lookup_entry(ops, candidate.real, remote_lane, budget) {
                    Ok((_, id)) => Some(id),
                    Err(err) if err.kind() == io::ErrorKind::TimedOut => {
                        return Err(probe_timed_out());
                    }
                    Err(_) => None,
                }
            };
            candidate.id = resolved.map_or(CachedFileId::Unavailable, CachedFileId::Known);
        }
        return match candidate.id {
            CachedFileId::Known(id) => Ok(id == psid),
            CachedFileId::Pending | CachedFileId::Unavailable => Err(protected()),
        };
    }
    let anchor = candidate.existing.unwrap_or(candidate.real);
    if matches!(candidate.ancestors, CachedAncestors::Pending) {
        let anchor_handle = candidate
            .existing
            .is_none()
            .then_some(candidate.handle)
            .flatten();
        candidate.ancestors =
            match run_ops_lookup_ancestors(ops, anchor, anchor_handle, remote_lane, budget) {
                Ok(ancestry) if !ancestry.ids.is_empty() => CachedAncestors::Known(ancestry),
                Err(err) if err.kind() == io::ErrorKind::TimedOut => return Err(probe_timed_out()),
                Ok(_) | Err(_) => CachedAncestors::Unavailable,
            };
    }
    match &candidate.ancestors {
        CachedAncestors::Known(ancestry) => {
            if ancestry.ids.contains(&psid) {
                return Ok(true);
            }
            if !ancestry.complete_local_volume || is_unc_path(anchor) {
                return Err(protected());
            }
            Ok(false)
        }
        CachedAncestors::Pending | CachedAncestors::Unavailable => Err(protected()),
    }
}

#[cfg(windows)]
fn needs_cross_authority_handle_check(real: &Path, other: &Path) -> bool {
    !crate::win_fs::same_authority(real, other)
        && (!crate::win_fs::is_local_drive_path(real) || crate::win_fs::is_local_drive_path(other))
}

#[cfg(windows)]
fn open_cross_authority_candidate_checked(
    real: &Path,
    existing: Option<&Path>,
    chk: crate::win_fs::Step<'_>,
) -> io::Result<(fs::File, crate::win_fs::StableFileId)> {
    open_candidate_anchor_no_follow_checked(existing.unwrap_or(real), chk)
}

#[cfg(windows)]
fn windows_matches_protected_handle_bounded(
    real: &Path,
    existing: Option<&Path>,
    protected_root: &Path,
    remote_lane: ProbeLane,
    budget: &ProbeBudget<'_>,
) -> io::Result<bool> {
    budget.check()?;
    let real_owned = real.to_path_buf();
    let existing_owned = existing.map(Path::to_path_buf);
    let root_owned = protected_root.to_path_buf();
    budget.run_cancellable_in(remote_lane, move |cancelled, deadline| {
        let chk = || probe_step_check(cancelled, deadline);
        windows_matches_protected_handle_checked(
            &real_owned,
            existing_owned.as_deref(),
            &root_owned,
            &chk,
        )
    })
}

#[cfg(windows)]
fn windows_matches_protected_handle_checked(
    real: &Path,
    existing: Option<&Path>,
    protected_root: &Path,
    chk: crate::win_fs::Step<'_>,
) -> io::Result<bool> {
    let same_auth = crate::win_fs::same_authority(real, protected_root);
    if same_auth && existing.is_some() {
        return Ok(false);
    }
    let (_p, pf) =
        match crate::win_fs::open_entry_walk_pinned_no_follow_checked(protected_root, false, chk) {
            Ok(pair) => pair,
            Err(err) if is_timed_out(&err) => return Err(probe_timed_out()),
            Err(_) => return Ok(!same_auth),
        };
    let pid = match crate::win_fs::file_identity_checked(&pf, chk) {
        Ok(id) => id,
        Err(err) if is_timed_out(&err) => return Err(probe_timed_out()),
        Err(_) => return Ok(!same_auth),
    };
    if same_auth && pid.is_dir() {
        return Ok(false);
    }
    let Ok(psid) = pid.stable_id() else {
        return Ok(!same_auth);
    };
    let (cf, csid) = match open_cross_authority_candidate_checked(real, existing, chk) {
        Ok(anchor) => anchor,
        Err(err) if is_timed_out(&err) => return Err(probe_timed_out()),
        Err(_) => return Ok(true),
    };
    Ok(!handle_proven_distinct_checked(
        &cf, csid, &pf, pid, psid, chk,
    )?)
}

#[cfg(windows)]
fn is_unnamed_source_stream_checked(
    handle: &fs::File,
    final_path: &Path,
    chk: crate::win_fs::Step<'_>,
) -> io::Result<bool> {
    if is_unnamed_data_stream(final_path) {
        return Ok(true);
    }
    Ok(final_path.file_name().is_none()
        && crate::win_fs::file_identity_checked(handle, chk)?.is_dir())
}

#[cfg(windows)]
fn has_trailing_sep(path: &Path) -> bool {
    use std::os::windows::ffi::OsStrExt as _;
    path.as_os_str()
        .encode_wide()
        .last()
        .is_some_and(|u| u == u16::from(b'\\') || u == u16::from(b'/'))
}

#[cfg(windows)]
struct OpenedSource {
    file: fs::File,
    real: PathBuf,
    deferred: Option<io::Error>,
    traversed_dirs: Vec<(PathBuf, fs::File)>,
}

#[cfg(windows)]
fn open_source_no_follow_checked(
    path: &Path,
    chk: crate::win_fs::Step<'_>,
) -> io::Result<(fs::File, PathBuf)> {
    let opened = open_source_for_location_checked(path, chk)?;
    if let Some(error) = opened.deferred {
        return Err(error);
    }
    Ok((opened.file, opened.real))
}

#[cfg(windows)]
fn open_source_for_location_bounded(
    path: &Path,
    budget: &ProbeBudget<'_>,
) -> io::Result<OpenedSource> {
    let lane = classify_no_follow_lane_budget(path, budget)?;
    let owned = path.to_path_buf();
    budget.run_cancellable_in(lane, move |cancelled, deadline| {
        let chk = || probe_step_check(cancelled, deadline);
        open_source_for_location_checked(&owned, &chk)
    })
}

#[cfg(windows)]
fn open_source_for_location_checked(
    path: &Path,
    chk: crate::win_fs::Step<'_>,
) -> io::Result<OpenedSource> {
    let trailing_sep = has_trailing_sep(path);
    let (_parent, file, popped_dirs) =
        crate::win_fs::open_source_walk_pinned_no_follow_checked(path, chk)?;
    check_handle_identity_checked(&file, false, chk)?;
    let not_a_dir = trailing_sep && !crate::win_fs::file_identity_checked(&file, chk)?.is_dir();
    let real = crate::win_fs::handle_final_path_checked(&file, chk)?;
    if !is_unnamed_source_stream_checked(&file, &real, chk)? {
        return Err(protected());
    }
    let mut traversed_dirs = Vec::with_capacity(popped_dirs.len());
    for dir in popped_dirs {
        check_handle_identity_checked(&dir, false, chk)?;
        let dir_real = crate::win_fs::handle_final_path_checked(&dir, chk)?;
        if !is_unnamed_source_stream_checked(&dir, &dir_real, chk)? {
            return Err(protected());
        }
        traversed_dirs.push((dir_real, dir));
    }
    let deferred = not_a_dir.then(|| io::ErrorKind::NotADirectory.into());
    Ok(OpenedSource {
        file,
        real,
        deferred,
        traversed_dirs,
    })
}

#[cfg(windows)]
fn check_handle_identity_checked(
    file: &fs::File,
    single_link: bool,
    chk: crate::win_fs::Step<'_>,
) -> io::Result<()> {
    let denied = |msg| io::Error::new(io::ErrorKind::PermissionDenied, msg);
    let id = crate::win_fs::file_identity_checked(file, chk)?;
    if id.is_reparse_point() {
        return Err(denied("reparse point"));
    }
    let _ = id.stable_id()?;
    if single_link && !id.is_dir() && id.links != 1 {
        return Err(denied("a file source must have one link"));
    }
    Ok(())
}

#[cfg(unix)]
fn check_link_count(metadata: &fs::Metadata) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt as _;
    if metadata.is_file() && metadata.nlink() != 1 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "a file source must have one link",
        ));
    }
    Ok(())
}

#[cfg(unix)]
fn identity(meta: &fs::Metadata) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt as _;
    (meta.dev(), meta.ino())
}
#[cfg(unix)]
fn search_flags() -> rustix::fs::OFlags {
    use rustix::fs::OFlags;
    #[cfg(target_os = "linux")]
    let search = OFlags::PATH;
    #[cfg(target_os = "macos")]
    let search = OFlags::from_bits_retain(libc::O_SEARCH.cast_unsigned());
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let search = OFlags::RDONLY;
    search
}

#[cfg(unix)]
fn open_without_links(path: &Path, leaf: rustix::fs::OFlags) -> io::Result<fs::File> {
    use rustix::fs::{Mode, OFlags, open, openat};
    use std::path::Component;
    let flags = OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let directory = flags | search_flags() | OFlags::DIRECTORY;
    let mut fd = open("/", directory, Mode::empty())?;
    let mut parts = path.components().peekable();
    while let Some(part) = parts.next() {
        if let Component::Normal(name) = part {
            let mode = if parts.peek().is_some() {
                directory
            } else {
                flags | leaf
            };
            fd = openat(&fd, name, mode, Mode::empty())?;
        }
    }
    Ok(fs::File::from(fd))
}

/// Opens a canonical absolute directory without following links in its ancestry.
///
/// # Errors
/// Refuses a missing directory or a non-canonical component.
#[cfg(unix)]
pub fn open_directory(path: &Path) -> io::Result<fs::File> {
    if !path.is_absolute()
        || path
            .components()
            .any(|part| matches!(part, std::path::Component::ParentDir))
    {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    open_without_links(
        path,
        rustix::fs::OFlags::DIRECTORY | rustix::fs::OFlags::RDONLY,
    )
}

/// An open sent file, held from daemon preparation through adapter delivery.
#[derive(Clone, Debug)]
pub struct PreparedAttachment {
    session: crate::SessionId,
    path: PathBuf,
    file: Arc<fs::File>,
    #[cfg(windows)]
    parent_id: crate::win_fs::StableFileId,
    #[cfg(windows)]
    parent_canonical: PathBuf,
    #[cfg(windows)]
    entry_canonical: PathBuf,
    #[cfg(feature = "test-support")]
    before_read: Option<fn(&Path) -> io::Result<()>>,
}

#[cfg(windows)]
struct PreparedGuard {
    parent: crate::win_fs::PinnedParent,
    entry: fs::File,
    size: u64,
    parent_path: PathBuf,
    entry_path: PathBuf,
}

/// Compares paths, normalizing Windows `\\?\X:` and `X:` drive prefixes.
#[must_use]
pub fn same_path(a: &Path, b: &Path) -> bool {
    #[cfg(not(windows))]
    return a == b;
    #[cfg(windows)]
    {
        use std::path::{Component::Prefix, Prefix as P};
        let k = |c| match c {
            Prefix(x) => match x.kind() {
                P::Disk(d) | P::VerbatimDisk(d) => Err(d.to_ascii_uppercase()),
                _ => Ok(c),
            },
            _ => Ok(c),
        };
        a.components().map(k).eq(b.components().map(k))
    }
}

impl PartialEq for PreparedAttachment {
    fn eq(&self, other: &Self) -> bool {
        #[cfg(windows)]
        if self.parent_id != other.parent_id
            || self.parent_canonical != other.parent_canonical
            || self.entry_canonical != other.entry_canonical
        {
            return false;
        }
        self.session == other.session
            && same_path(&self.path, &other.path)
            && Arc::ptr_eq(&self.file, &other.file)
    }
}

impl Eq for PreparedAttachment {}

impl PreparedAttachment {
    /// Pins the descriptor that Fleet wrote or moved from this session's staging area.
    ///
    /// # Errors
    /// The named file must still be that descriptor in the owning session's directory.
    pub fn bind(
        home: &Path,
        session: crate::SessionId,
        path: &Path,
        file: impl Into<Arc<fs::File>>,
    ) -> io::Result<Self> {
        #[cfg(not(windows))]
        if !path.is_absolute()
            || path.parent()
                != Some(
                    home.canonicalize()?
                        .join("attachments")
                        .join(session.to_string())
                        .as_path(),
                )
        {
            return Err(invalid_copy());
        }
        #[cfg(windows)]
        let budget = ProbeBudget::system();
        #[cfg(windows)]
        let (parent_id, parent_canonical) = {
            if !path.is_absolute() {
                return Err(invalid_copy());
            }
            let session_name = session.to_string();
            bind_expected_parent_id_bounded(home, &session_name, path, &budget)?
        };
        let file = file.into();
        #[cfg(windows)]
        let file = match Arc::try_unwrap(file) {
            Ok(owned) => {
                let lane = classify_no_follow_lane_budget(path, &budget)?;
                let reopened = budget.run_cancellable_in(lane, move |cancelled, deadline| {
                    let chk = || probe_step_check(cancelled, deadline);
                    if crate::win_fs::file_identity_checked(&owned, &chk)
                        .map_err(map_copy_open_err)?
                        .is_dir()
                    {
                        return Err(invalid_copy());
                    }
                    crate::win_fs::reopen_read_handle_checked(&owned, &chk)
                        .map_err(map_copy_open_err)
                })?;
                Arc::new(reopened)
            }
            Err(shared) => shared,
        };
        #[cfg(target_os = "linux")]
        check_filesystem(&file)?;
        #[cfg(windows)]
        let mut copy = Self {
            session,
            path: path.to_owned(),
            file,
            parent_id,
            parent_canonical,
            entry_canonical: PathBuf::new(),
            #[cfg(feature = "test-support")]
            before_read: None,
        };
        #[cfg(windows)]
        {
            let guard = copy.verify_windows_bounded(false, &budget)?;
            copy.parent_canonical = guard.parent_path;
            copy.entry_canonical = guard.entry_path;
            Ok(copy)
        }
        #[cfg(not(windows))]
        {
            let copy = Self {
                session,
                path: path.to_owned(),
                file,
                #[cfg(feature = "test-support")]
                before_read: None,
            };
            copy.verified_size()?;
            Ok(copy)
        }
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn set_before_read(&mut self, hook: fn(&Path) -> io::Result<()>) {
        self.before_read = Some(hook);
    }

    /// Whether this delivery names exactly this copy and its owning session.
    #[must_use]
    pub fn matches(&self, session: crate::SessionId, path: &Path) -> bool {
        self.session == session && same_path(&self.path, path)
    }

    /// Checks the named entry against the pinned descriptor without reading file bytes.
    ///
    /// # Errors
    /// A missing, replaced, linked, or non-regular file is not a delivery.
    pub fn verified_size(&self) -> io::Result<u64> {
        #[cfg(unix)]
        {
            use rustix::fs::{AtFlags, FileType, fstat, statat};
            let parent = open_directory(self.path.parent().ok_or_else(invalid_copy)?)?;
            let entry = statat(
                parent,
                self.path.file_name().ok_or_else(invalid_copy)?,
                AtFlags::SYMLINK_NOFOLLOW,
            )?;
            let pinned = fstat(self.file.as_ref())?;
            if FileType::from_raw_mode(pinned.st_mode) != FileType::RegularFile
                || pinned.st_nlink != 1
                || entry.st_ino != pinned.st_ino
                || entry.st_dev != pinned.st_dev
            {
                return Err(invalid_copy());
            }
            u64::try_from(pinned.st_size).map_err(|_| invalid_copy())
        }
        #[cfg(windows)]
        {
            let budget = ProbeBudget::system();
            self.verify_windows_bounded(true, &budget)
                .map(|guard| guard.size)
        }
        #[cfg(not(any(unix, windows)))]
        Err(io::ErrorKind::Unsupported.into())
    }

    #[cfg(windows)]
    fn verify_windows_bounded(
        &self,
        check_exact_canonical: bool,
        budget: &ProbeBudget<'_>,
    ) -> io::Result<PreparedGuard> {
        let lane = classify_no_follow_lane_budget(&self.path, budget)?;
        let copy = self.clone();
        budget.run_cancellable_in(lane, move |cancelled, deadline| {
            let chk = || probe_step_check(cancelled, deadline);
            copy.verify_windows_checked(check_exact_canonical, &chk)
        })
    }

    #[cfg(windows)]
    fn verify_windows_checked(
        &self,
        check_exact_canonical: bool,
        chk: crate::win_fs::Step<'_>,
    ) -> io::Result<PreparedGuard> {
        let (parent, leaf) =
            crate::win_fs::open_parent_and_leaf_traverse_no_follow_checked(&self.path, chk)
                .map_err(map_copy_open_err)?;
        let parent_id = crate::win_fs::file_identity_checked(parent.dir(), chk)?
            .stable_id()
            .map_err(|_| invalid_copy())?;
        if parent_id != self.parent_id {
            return Err(invalid_copy());
        }
        let access = crate::win_fs::FILE_READ_DATA
            | crate::win_fs::FILE_READ_ATTRIBUTES
            | crate::win_fs::SYNCHRONIZE;
        let entry_file = crate::win_fs::open_rel_checked(
            parent.dir(),
            Some(&leaf),
            (
                access,
                crate::win_fs::SHARE_NO_DELETE,
                crate::win_fs::ChildKind::File,
                true,
            ),
            chk,
        )
        .map_err(map_copy_open_err)?;
        let (size, parent_path, entry_path) = self.validate_handles_windows_checked(
            parent.dir(),
            &entry_file,
            check_exact_canonical,
            None,
            chk,
        )?;
        Ok(PreparedGuard {
            parent,
            entry: entry_file,
            size,
            parent_path,
            entry_path,
        })
    }

    #[cfg(windows)]
    fn validate_handles_windows_checked(
        &self,
        parent_dir: &fs::File,
        entry_file: &fs::File,
        check_exact_canonical: bool,
        expected_size: Option<u64>,
        chk: crate::win_fs::Step<'_>,
    ) -> io::Result<(u64, PathBuf, PathBuf)> {
        let parent_id = crate::win_fs::file_identity_checked(parent_dir, chk)?
            .stable_id()
            .map_err(|_| invalid_copy())?;
        if parent_id != self.parent_id {
            return Err(invalid_copy());
        }
        let entry = crate::win_fs::file_identity_checked(entry_file, chk)?;
        let pinned = crate::win_fs::file_identity_checked(self.file.as_ref(), chk)?;
        chk()?;
        if entry.is_reparse_point()
            || entry.is_dir()
            || entry.links != 1
            || pinned.is_reparse_point()
            || pinned.is_dir()
            || pinned.links != 1
            || !self.file.metadata()?.is_file()
        {
            return Err(invalid_copy());
        }
        if entry.stable_id().map_err(|_| invalid_copy())?
            != pinned.stable_id().map_err(|_| invalid_copy())?
        {
            return Err(invalid_copy());
        }
        if let Some(size) = expected_size
            && (entry.size != size || pinned.size != size)
        {
            return Err(invalid_copy());
        }
        let parent_path = crate::win_fs::handle_final_path_checked(parent_dir, chk)?;
        let entry_path = crate::win_fs::handle_final_path_checked(entry_file, chk)?;
        let pinned_path = crate::win_fs::handle_final_path_checked(self.file.as_ref(), chk)?;
        if !is_unnamed_data_stream(&entry_path)
            || !is_unnamed_data_stream(&pinned_path)
            || pinned_path != entry_path
            || entry_path.parent() != Some(parent_path.as_path())
            || parent_path != self.parent_canonical
            || (check_exact_canonical && entry_path != self.entry_canonical)
        {
            return Err(invalid_copy());
        }
        Ok((pinned.size, parent_path, entry_path))
    }

    #[cfg(windows)]
    fn prefix_windows_with_hook(
        &self,
        limit: usize,
        hook: impl FnOnce(&Path) -> io::Result<()>,
    ) -> io::Result<(u64, Vec<u8>)> {
        let budget = ProbeBudget::system();
        self.prefix_windows_with_hook_bounded(limit, hook, &budget)
    }

    #[cfg(windows)]
    fn prefix_windows_with_hook_bounded(
        &self,
        limit: usize,
        hook: impl FnOnce(&Path) -> io::Result<()>,
        budget: &ProbeBudget<'_>,
    ) -> io::Result<(u64, Vec<u8>)> {
        let guard = self.verify_windows_bounded(true, budget)?;
        let size = guard.size;
        let cap = usize::try_from(size).unwrap_or(usize::MAX).min(limit);
        hook(&self.path)?;
        let lane = classify_no_follow_lane_budget(&self.path, budget)?;
        let file = Arc::clone(&self.file);
        let bytes = budget.run_cancellable_in(lane, move |cancelled, deadline| {
            let chk = || probe_step_check(cancelled, deadline);
            let mut buf = vec![0; cap];
            crate::win_fs::read_exact_at_checked(file.as_ref(), &mut buf, 0, &chk)?;
            Ok(buf)
        })?;
        budget.check()?;
        let copy = self.clone();
        let parent_clone = clone_probe_handle(guard.parent.dir())?;
        budget.check()?;
        let entry_clone = clone_probe_handle(&guard.entry)?;
        budget.run_cancellable_in(lane, move |cancelled, deadline| {
            let chk = || probe_step_check(cancelled, deadline);
            copy.validate_handles_windows_checked(
                &parent_clone,
                &entry_clone,
                true,
                Some(size),
                &chk,
            )
            .map(|_| ())
        })?;
        let recheck = self.verify_windows_bounded(true, budget)?;
        if recheck.size != size {
            return Err(invalid_copy());
        }
        drop(recheck);
        drop(guard);
        Ok((size, bytes))
    }

    /// Reads at most `limit` bytes at offset zero without sharing a seek position.
    ///
    /// # Errors
    /// The copy must remain verified and readable.
    pub fn prefix(&self, limit: usize) -> io::Result<(u64, Vec<u8>)> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt as _;
            let size = self.verified_size()?;
            let mut bytes = vec![0; usize::try_from(size).unwrap_or(usize::MAX).min(limit)];
            #[cfg(feature = "test-support")]
            if let Some(hook) = self.before_read {
                hook(&self.path)?;
            }
            self.file.read_exact_at(&mut bytes, 0)?;
            if self.file.metadata()?.len() != size {
                return Err(invalid_copy());
            }
            Ok((size, bytes))
        }
        #[cfg(windows)]
        {
            self.prefix_windows_with_hook(limit, |path| {
                #[cfg(feature = "test-support")]
                if let Some(hook) = self.before_read {
                    return hook(path);
                }
                let _ = path;
                Ok(())
            })
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = limit;
            Err(io::ErrorKind::Unsupported.into())
        }
    }
}

#[cfg(windows)]
fn map_copy_open_err(err: io::Error) -> io::Error {
    if err.raw_os_error().is_some() {
        return err;
    }
    match err.kind() {
        io::ErrorKind::PermissionDenied if err.get_ref().is_some() => invalid_copy(),
        io::ErrorKind::InvalidInput
        | io::ErrorKind::NotADirectory
        | io::ErrorKind::IsADirectory => invalid_copy(),
        _ => err,
    }
}

#[cfg(windows)]
fn resolve_bind_home(home: &Path, chk: crate::win_fs::Step<'_>) -> io::Result<PathBuf> {
    if home.as_os_str().is_empty() {
        return Err(invalid_copy());
    }
    let raw = home.as_os_str().as_encoded_bytes();
    let prefixed = raw.starts_with(br"\\")
        || raw.starts_with(b"//")
        || matches!(
            home.components().next(),
            Some(std::path::Component::Prefix(_))
        );
    let candidate = if !home.is_absolute() && !prefixed {
        if home
            .components()
            .any(|part| matches!(part, std::path::Component::ParentDir))
        {
            return Err(invalid_copy());
        }
        #[cfg(test)]
        BIND_HOME_ABS_COUNT.with(|c| c.set(c.get() + 1));
        let abs =
            crate::win_fs::full_path_checked(home, &mut || chk()).map_err(map_copy_open_err)?;
        #[cfg(test)]
        ON_LANE_NORM.with(|slot| {
            if let Some(cb) = slot.borrow_mut().as_mut() {
                cb();
            }
        });
        abs
    } else {
        home.to_path_buf()
    };
    normalize_ordinary_curdir(&candidate).map_err(|_| invalid_copy())
}

#[cfg(windows)]
fn bind_expected_parent_id_bounded(
    home: &Path,
    session_name: &str,
    path: &Path,
    budget: &ProbeBudget<'_>,
) -> io::Result<(crate::win_fs::StableFileId, PathBuf)> {
    budget.check()?;
    let norm_home = resolve_bind_home(home, &|| budget.check())?;
    budget.check()?;
    let home_lane = classify_no_follow_lane_budget(&norm_home, budget)?;
    let path_lane = classify_no_follow_lane_budget(path, budget)?;
    let lane = combine_no_follow_lane(home_lane, path_lane);
    let owned_session = session_name.to_owned();
    let owned_path = path.to_path_buf();
    budget.run_cancellable_in(lane, move |cancelled, deadline| {
        let chk = || probe_step_check(cancelled, deadline);
        bind_expected_parent_id_checked(&norm_home, &owned_session, &owned_path, &chk)
    })
}

#[cfg(windows)]
fn bind_expected_parent_id_checked(
    home: &Path,
    session_name: &str,
    path: &Path,
    chk: crate::win_fs::Step<'_>,
) -> io::Result<(crate::win_fs::StableFileId, PathBuf)> {
    if path.file_name().is_none()
        || path.components().any(|part| {
            matches!(
                part,
                std::path::Component::CurDir | std::path::Component::ParentDir
            )
        })
    {
        return Err(invalid_copy());
    }
    let map_missing_copy = |err: io::Error| {
        if err.kind() == io::ErrorKind::NotFound {
            invalid_copy()
        } else {
            map_copy_open_err(err)
        }
    };
    chk()?;
    let norm_home = resolve_bind_home(home, chk)?;
    chk()?;
    let pinned_home =
        crate::win_fs::open_dir_walk_pinned_traverse_no_follow_checked(&norm_home, false, chk)
            .map_err(map_copy_open_err)?;
    let traverse_access = crate::win_fs::FILE_TRAVERSE
        | crate::win_fs::FILE_READ_ATTRIBUTES
        | crate::win_fs::SYNCHRONIZE;
    let attachments_dir = crate::win_fs::open_rel_checked(
        pinned_home.dir(),
        Some(std::ffi::OsStr::new("attachments")),
        (
            traverse_access,
            crate::win_fs::SHARE_NO_DELETE,
            crate::win_fs::ChildKind::Directory,
            true,
        ),
        chk,
    )
    .map_err(map_missing_copy)?;
    let expected_dir = crate::win_fs::open_rel_checked(
        &attachments_dir,
        Some(std::ffi::OsStr::new(session_name)),
        (
            traverse_access,
            crate::win_fs::SHARE_NO_DELETE,
            crate::win_fs::ChildKind::Directory,
            true,
        ),
        chk,
    )
    .map_err(map_missing_copy)?;
    let expected_final = crate::win_fs::handle_final_path_checked(&expected_dir, chk)?;
    let session_ok = expected_final
        .file_name()
        .is_some_and(|n| crate::win_fs::path_eq_ci(Path::new(n), Path::new(session_name)));
    let attachments_ok = expected_final
        .parent()
        .and_then(Path::file_name)
        .is_some_and(|n| crate::win_fs::path_eq_ci(Path::new(n), Path::new("attachments")));
    if !session_ok || !attachments_ok {
        return Err(invalid_copy());
    }
    let expected_id = crate::win_fs::file_identity_checked(&expected_dir, chk)?
        .stable_id()
        .map_err(|_| invalid_copy())?;
    let (pinned_parent, _leaf) =
        crate::win_fs::open_parent_and_leaf_traverse_no_follow_checked(path, chk)
            .map_err(map_missing_copy)?;
    let actual_id = crate::win_fs::file_identity_checked(pinned_parent.dir(), chk)?
        .stable_id()
        .map_err(|_| invalid_copy())?;
    let actual_final = crate::win_fs::handle_final_path_checked(pinned_parent.dir(), chk)?;
    if actual_id != expected_id || !crate::win_fs::path_eq_ci(&actual_final, &expected_final) {
        return Err(invalid_copy());
    }
    Ok((expected_id, expected_final))
}

#[cfg(windows)]
fn is_unnamed_data_stream(final_path: &Path) -> bool {
    use std::os::windows::ffi::OsStrExt as _;
    final_path
        .file_name()
        .is_some_and(|name| !name.encode_wide().any(|unit| unit == u16::from(b':')))
}

fn invalid_copy() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "attachment is not this session's stored copy",
    )
}

fn open_attachment_inner(
    path: &Path,
    fleet_home: &Path,
    before_open: impl FnOnce() -> io::Result<()>,
) -> io::Result<fs::File> {
    let home = std::env::home_dir().ok_or_else(|| io::Error::other("user home unavailable"))?;
    #[cfg(windows)]
    {
        let budget = ProbeBudget::system();
        let location = SourceLocation::resolve_with_budget(path, &budget)?;
        source_policy_with_budget(
            &location,
            fleet_home,
            &home,
            None,
            None,
            &PolicyOps::system(),
            &budget,
        )?;
        let admitted = location.into_admitted_with_budget(true, &budget)?;
        if admitted.path() != path {
            return Err(io::Error::other("attachment changed before it was opened"));
        }
        before_open()?;
        admitted.open_regular_with_budget(&budget)
    }
    #[cfg(not(windows))]
    {
        let location = SourceLocation::resolve(path)?;
        source_policy(&location, fleet_home, &home, None, None)?;
        let admitted = location.into_admitted(true)?;
        if admitted.path() != path {
            return Err(io::Error::other("attachment changed before it was opened"));
        }
        before_open()?;
        admitted.open_regular()
    }
}

/// Opens a canonical attachment source without following replacement links.
///
/// # Errors
/// Refuses unresolved paths, protected stores and non-regular files.
pub fn open_attachment(path: &Path, fleet_home: &Path) -> io::Result<fs::File> {
    open_attachment_inner(path, fleet_home, || Ok(()))
}

#[cfg(windows)]
fn open_regular_windows_checked(path: &Path, chk: crate::win_fs::Step<'_>) -> io::Result<fs::File> {
    if crate::win_fs::is_directory_spelling(path)? {
        let (_parent, entry) =
            crate::win_fs::open_entry_walk_pinned_no_follow_checked(path, false, chk)?;
        check_handle_identity_checked(&entry, false, chk)?;
        if crate::win_fs::file_identity_checked(&entry, chk)?.is_dir() {
            return Err(io::ErrorKind::IsADirectory.into());
        }
        return Err(io::ErrorKind::NotADirectory.into());
    }
    let file = crate::win_fs::open_file_walk_no_follow_checked(
        path,
        crate::win_fs::FILE_GENERIC_READ,
        crate::win_fs::SHARE_ALL,
        chk,
    )?;
    check_handle_identity_checked(&file, true, chk)?;
    chk()?;
    let opened = file.metadata()?;
    if opened.is_dir() {
        return Err(io::ErrorKind::IsADirectory.into());
    }
    if !opened.is_file() {
        return Err(protected());
    }
    let final_path = crate::win_fs::handle_final_path_checked(&file, chk)?;
    if !is_unnamed_data_stream(&final_path) {
        return Err(protected());
    }
    if !crate::win_fs::path_eq_ci(&final_path, path) {
        return Err(io::Error::other("attachment changed before it was opened"));
    }
    Ok(file)
}

#[cfg(windows)]
fn open_regular_with_budget(path: &Path, budget: &ProbeBudget<'_>) -> io::Result<fs::File> {
    budget.check()?;
    if !path.is_absolute() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let lane = classify_no_follow_lane_budget(path, budget)?;
    let owned = path.to_path_buf();
    budget.run_cancellable_in(lane, move |cancelled, deadline| {
        let chk = || probe_step_check(cancelled, deadline);
        open_regular_windows_checked(&owned, &chk)
    })
}

/// Opens a canonical path and checks the open file before a caller can read it.
///
/// # Errors
/// Returns an error for links, non-regular files and Linux kernel filesystems.
pub fn open_regular(path: &Path) -> io::Result<fs::File> {
    if !path.is_absolute() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    #[cfg(unix)]
    {
        use rustix::fs::OFlags;
        let expected = fs::symlink_metadata(path)?;
        if !expected.is_dir() && !expected.is_file() {
            return Err(protected());
        }
        let file = open_without_links(path, OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOCTTY)?;
        let opened = file.metadata()?;
        check_link_count(&opened)?;
        if identity(&opened) != identity(&expected) {
            return Err(io::Error::other("attachment changed before it was opened"));
        }
        if opened.is_dir() {
            return Err(io::ErrorKind::IsADirectory.into());
        }
        if !opened.is_file() {
            return Err(protected());
        }
        #[cfg(target_os = "linux")]
        check_filesystem(&file)?;
        Ok(file)
    }
    #[cfg(windows)]
    {
        open_regular_with_budget(path, &ProbeBudget::system())
    }
    #[cfg(not(any(unix, windows)))]
    {
        let expected = fs::symlink_metadata(path)?;
        if !expected.is_dir() && !expected.is_file() {
            return Err(protected());
        }
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "secure attachment open unavailable",
        ))
    }
}

#[cfg(target_os = "linux")]
fn check_filesystem(file: &fs::File) -> io::Result<()> {
    use rustix::fs::{AtFlags, StatxFlags, statx};
    check_mount(file, || {
        statx(file, "", AtFlags::EMPTY_PATH, StatxFlags::MNT_ID)
            .ok()
            .filter(|stat| stat.stx_mask & StatxFlags::MNT_ID.bits() != 0)
            .map(|stat| stat.stx_mnt_id)
    })
}

#[cfg(target_os = "linux")]
fn check_mount(file: &fs::File, modern_id: impl FnOnce() -> Option<u64>) -> io::Result<()> {
    use rustix::fs::{PROC_SUPER_MAGIC, fstatfs};
    use std::io::BufRead as _;
    use std::os::fd::AsRawFd as _;

    let refused = || {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "attachment filesystem not permitted",
        )
    };
    let magic = fstatfs(file)?.f_type;
    if magic == PROC_SUPER_MAGIC {
        return check_mount_type(b"proc");
    }
    let bytes = magic.to_le_bytes();
    let mut word = [0; 8];
    word[..bytes.len()].copy_from_slice(&bytes);
    let id = descriptor_mount_id(modern_id(), || {
        let info = fs::File::open(format!("/proc/self/fdinfo/{}", file.as_raw_fd()))?;
        if fstatfs(&info)?.f_type != PROC_SUPER_MAGIC {
            return Err(refused());
        }
        Ok(io::BufReader::new(info))
    })
    .ok()
    .map(|id| id.to_string());
    mount_evidence(u64::from_le_bytes(word), |name| {
        let table = fs::File::open(name)?;
        if fstatfs(&table)?.f_type != PROC_SUPER_MAGIC {
            return Ok(None);
        }
        let Some(id) = &id else { return Ok(None) };
        for line in io::BufReader::new(table).split(b'\n') {
            let line = line?;
            let mut fields = line.split(|byte| *byte == b' ');
            if fields.next() == Some(id.as_bytes()) {
                return Ok(fields
                    .skip_while(|field| *field != b"-")
                    .nth(1)
                    .map(<[u8]>::to_vec));
            }
        }
        Ok(None)
    })
}

#[cfg(any(target_os = "linux", test))]
fn mount_evidence(
    magic: u64,
    mut read: impl FnMut(&str) -> io::Result<Option<Vec<u8>>>,
) -> io::Result<()> {
    for path in ["/proc/thread-self/mountinfo", "/proc/self/mountinfo"] {
        if let Ok(record) = read(path) {
            let kind = record.ok_or(io::ErrorKind::PermissionDenied)?;
            return check_mount_type(&kind);
        }
    }
    let kind: &[u8] = match magic {
        0xef53 => b"ext4",
        0x9123_683e => b"btrfs",
        0xca45_1a4e => b"bcachefs",
        0x5846_5342 => b"xfs",
        0xf2f5_2010 => b"f2fs",
        0x2fc1_2fc1 => b"zfs",
        0x3153_464a => b"jfs",
        0x5265_4973 => b"reiserfs",
        0x3434 => b"nilfs2",
        0x2405_1905 => b"ubifs",
        0x72b6 => b"jffs2",
        0x794c_7630 => b"overlay",
        0xe0f5_e1e2 => b"erofs",
        0x7371_7368 => b"squashfs",
        0x9660 => b"iso9660",
        0x1501_3346 => b"udf",
        0x4d44 => b"msdos",
        0x2011_bab0 => b"exfat",
        0x5346_544e => b"ntfs",
        0x7366_746e => b"ntfs3",
        0x4244 => b"hfs",
        0x482b => b"hfsplus",
        0x6969 => b"nfs",
        0xff53_4d42 | 0xfe53_4d42 => b"cifs",
        0xf15f => b"ecryptfs",
        0x786f_4256 => b"vboxsf",
        0x0102_1997 => b"9p",
        0x00c3_6400 => b"ceph",
        0x6573_5546 => b"fuse",
        _ => {
            let reason = if matches!(magic, 0x0102_1994 | 0x8584_58f6) {
                "ambiguous"
            } else {
                "unknown or not allowlisted"
            };
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                RefusedFilesystem(format!("{reason} ({magic:#x})")),
            ));
        }
    };
    check_mount_type(kind)
}

#[cfg(any(target_os = "linux", test))]
fn descriptor_mount_id<R: io::BufRead>(
    modern: Option<u64>,
    info: impl FnOnce() -> io::Result<R>,
) -> io::Result<u64> {
    if let Some(id) = modern {
        return Ok(id);
    }
    for line in info()?.lines() {
        if let Some(value) = line?.strip_prefix("mnt_id:") {
            return value
                .trim()
                .parse()
                .map_err(|_| io::ErrorKind::PermissionDenied.into());
        }
    }
    Err(io::ErrorKind::PermissionDenied.into())
}

#[cfg(any(target_os = "linux", test))]
fn check_mount_type(kind: &[u8]) -> io::Result<()> {
    if attachment_mount(kind) {
        Ok(())
    } else {
        let name = std::str::from_utf8(kind)
            .ok()
            .filter(|name| {
                (1..=64).contains(&name.len())
                    && name
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
            })
            .unwrap_or("unknown");
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            RefusedFilesystem(name.to_owned()),
        ))
    }
}

/// A filesystem refusal safe to display without a source or resolved path.
#[derive(Debug, thiserror::Error)]
#[error("attachment filesystem type is not permitted: {0}")]
pub struct RefusedFilesystem(String);

#[cfg(any(target_os = "linux", test))]
fn attachment_mount(kind: &[u8]) -> bool {
    matches!(
        kind,
        b"ext2"
            | b"ext3"
            | b"ext4"
            | b"btrfs"
            | b"bcachefs"
            | b"xfs"
            | b"f2fs"
            | b"zfs"
            | b"jfs"
            | b"reiserfs"
            | b"nilfs2"
            | b"ubifs"
            | b"jffs2"
            | b"tmpfs"
            | b"ramfs"
            | b"overlay"
            | b"erofs"
            | b"squashfs"
            | b"iso9660"
            | b"udf"
            | b"vfat"
            | b"msdos"
            | b"exfat"
            | b"ntfs"
            | b"ntfs3"
            | b"hfs"
            | b"hfsplus"
            | b"nfs"
            | b"nfs4"
            | b"cifs"
            | b"smb3"
            | b"ecryptfs"
            | b"vboxsf"
            | b"9p"
            | b"virtiofs"
            | b"ceph"
            | b"fuse"
            | b"fuseblk"
    ) || kind.starts_with(b"fuse.")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn file_refuses_swapped_parent() -> io::Result<()> {
        let base = tempfile::tempdir()?;
        let parent = tempfile::tempdir_in(base.path())?;
        let other = tempfile::tempdir()?;
        let path = parent.path().join("task");
        fs::write(&path, "first")?;
        fs::write(other.path().join("task"), "second")?;
        let real = checked_path(&path, other.path())?;
        drop(parent);
        std::os::unix::fs::symlink(other.path(), real.parent().unwrap())?;
        assert!(open_regular(&real).is_err());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn traversal_needs_search_but_not_read_access_to_the_parent() -> io::Result<()> {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir()?;
        let parent = dir.path().join("parent");
        fs::create_dir(&parent)?;
        let file = parent.join("note");
        fs::write(&file, b"synthetic")?;
        fs::set_permissions(&parent, fs::Permissions::from_mode(0o100))?;
        let opened = open_regular(&file.canonicalize()?);
        fs::set_permissions(parent, fs::Permissions::from_mode(0o700))?;
        assert_eq!(opened?.metadata()?.len(), 9);
        Ok(())
    }

    #[test]
    fn relative_configuration_does_not_make_client_paths_relative() -> io::Result<()> {
        let dir = tempfile::tempdir_in(".")?;
        let absolute = dir.path().canonicalize()?;
        let cwd = std::env::current_dir()?.canonicalize()?;
        let home = absolute.strip_prefix(cwd).map_err(io::Error::other)?;
        let data = tempfile::tempdir()?;
        let file = data.path().join("note");
        fs::write(&file, b"fixture")?;
        assert_eq!(checked_path(&file, home)?, file.canonicalize()?);
        assert!(checked_path(Path::new("note"), home).is_err());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn references_exclude_system_devices() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        assert!(
            checked_reference(Path::new("/dev/null"), home.path(), None)
                .is_err_and(|error| error.kind() == io::ErrorKind::PermissionDenied)
        );
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn refuses_the_open_process_descriptor_before_reading() -> io::Result<()> {
        use std::io::Seek as _;
        let mut source = fs::File::open("/proc/self/comm")?;
        assert!(
            check_filesystem(&source)
                .is_err_and(|error| error.kind() == io::ErrorKind::PermissionDenied)
        );
        assert_eq!(source.stream_position()?, 0);
        let dir = tempfile::tempdir()?;
        let ordinary = fs::File::create(dir.path().join("ordinary"))?;
        check_filesystem(&ordinary)?;
        check_mount(&ordinary, || None)?;
        assert!(checked_reference(Path::new("/proc/self/comm"), dir.path(), None).is_err());
        Ok(())
    }

    #[test]
    fn device_and_process_mounts_are_not_file_sources() {
        for kind in [
            "proc", "sysfs", "devtmpfs", "devfs", "cgroup2", "tracefs", "debugfs",
        ] {
            assert!(!attachment_mount(kind.as_bytes()));
        }
        assert!(attachment_mount(b"tmpfs"));
        assert!(attachment_mount(b"ext4"));
    }

    #[test]
    fn shared_and_encrypted_data_mounts_are_supported() {
        for kind in ["ecryptfs", "vboxsf", "virtiofs", "9p"] {
            check_mount_type(kind.as_bytes())
                .unwrap_or_else(|_| panic!("expected a data mount: {kind}"));
        }
    }

    #[test]
    fn unknown_mount_refusal_names_only_the_type() {
        let error = check_mount_type(b"fixturefs").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(
            error.to_string(),
            "attachment filesystem type is not permitted: fixturefs"
        );
    }

    #[test]
    fn descriptor_id_falls_back_to_the_kernel_record() -> io::Result<()> {
        let info = || Ok(&b"pos:\t0\nmnt_id:\t144\n"[..]);
        assert_eq!(descriptor_mount_id(None, info)?, 144);
        assert!(descriptor_mount_id(None, || Ok(&b"pos:\t0\n"[..])).is_err());
        Ok(())
    }

    #[test]
    fn ambiguous_and_unknown_magic_need_a_mount_table() {
        for (magic, reason) in [(0x0102_1994, "ambiguous"), (0xfeed_1201, "unknown")] {
            let error =
                mount_evidence(magic, |_| Err(io::ErrorKind::PermissionDenied.into())).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
            assert!(error.to_string().contains(reason), "{error}");
            assert!(
                error.to_string().contains(&format!("{magic:#x}")),
                "{error}"
            );
        }
        mount_evidence(0x0102_1994, |_| Ok(Some(b"tmpfs".to_vec()))).unwrap();
        assert!(mount_evidence(0xef53, |_| Ok(Some(b"devtmpfs".to_vec()))).is_err());
        assert!(mount_evidence(0xef53, |_| Ok(None)).is_err());
    }

    #[test]
    fn ordinary_descriptor_with_unreadable_mount_tables() {
        let mut requests = Vec::new();
        let decision = mount_evidence(0xef53, |path| {
            requests.push(path.to_owned());
            Err(io::ErrorKind::PermissionDenied.into())
        });
        assert!(
            decision.is_ok(),
            "expected ext-family descriptor evidence, got {decision:?}"
        );
        assert_eq!(
            requests,
            ["/proc/thread-self/mountinfo", "/proc/self/mountinfo"]
        );
    }

    #[test]
    fn file_sources_require_a_single_link() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let home = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let file = root.join("sample");
        let sub = root.join("folder");
        fs::write(&file, b"sample")?;
        fs::create_dir(&sub)?;
        checked_path(&file, home.path())?;
        checked_reference(&file, home.path(), None)?;
        checked_path(&sub, home.path())?;
        checked_reference(&sub, home.path(), None)?;
        #[cfg(any(unix, windows))]
        open_attachment(&file, home.path())?;
        #[cfg(windows)]
        {
            let dir_loc = SourceLocation::resolve(&sub)?;
            assert!(dir_loc.handle.is_some() && dir_loc.verify_existing()? == sub);
            let junc = root.join("junc");
            crate::win_fs::tests::create_ntfs_junction(&junc, &sub)?;
            let err = SourceLocation::resolve(&junc).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
            for candidate in [junc.as_path(), junc.join("").as_path()] {
                assert!(
                    checked_path(candidate, home.path())
                        .is_err_and(|error| error.kind() == io::ErrorKind::PermissionDenied)
                );
                assert!(
                    checked_reference(candidate, home.path(), None)
                        .is_err_and(|error| error.kind() == io::ErrorKind::PermissionDenied)
                );
            }
            fs::remove_dir(&junc)?;
            let pinned = SourceLocation::resolve(&file)?;
            fs::hard_link(&file, root.join("second-name"))?;
            let err = pinned.verify_existing().unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        }
        #[cfg(not(windows))]
        fs::hard_link(&file, root.join("second-name"))?;
        #[cfg(any(unix, windows))]
        assert!(
            open_regular(&file).is_err_and(|error| error.kind() == io::ErrorKind::PermissionDenied)
        );
        assert!(
            checked_path(&file, home.path())
                .is_err_and(|error| error.kind() == io::ErrorKind::PermissionDenied)
        );
        assert!(
            checked_reference(&file, home.path(), None)
                .is_err_and(|error| error.kind() == io::ErrorKind::PermissionDenied)
        );
        Ok(())
    }

    #[test]
    fn credential_stores_are_not_attachment_or_reference_sources() -> io::Result<()> {
        const CASE: &str = "FLEET_TEST_ATTACHMENT_STORE_LAYOUT";
        #[cfg(windows)]
        const ALT: &str = "FLEET_TEST_ATTACHMENT_ALT_HOME";
        let files = [
            ".gnupg/key",
            ".git-credentials",
            ".config/git/credentials",
            ".config/gcloud/profile",
            ".azure/profile",
            ".cargo/credentials.toml",
            ".cargo/credentials",
            ".npmrc",
            "xdg/gh/config",
            "xdg/git/credentials",
            "xdg/gcloud/profile",
            "docker/config.json",
            "kube-one",
            "kube-two",
            "aws-credentials",
            "aws-config",
            "web-token",
        ];
        if let Some(root) = std::env::var_os(CASE) {
            let root = PathBuf::from(root);
            let fleet = root.join("fleet");
            for name in files {
                let file = root.join(name);
                assert!(
                    checked_path(&file, &fleet)
                        .is_err_and(|e| e.kind() == io::ErrorKind::PermissionDenied),
                    "{name}"
                );
                assert!(
                    checked_reference(&file, &fleet, None)
                        .is_err_and(|e| e.kind() == io::ErrorKind::PermissionDenied),
                    "{name}"
                );
            }
            checked_path(&root.join("xdg/ordinary"), &fleet)?;
            #[cfg(windows)]
            if let Some(alt) = std::env::var_os(ALT) {
                let alt = PathBuf::from(alt);
                for name in [".gnupg/key", ".config/git/credentials"] {
                    let file = alt.join(name);
                    assert!(
                        checked_path(&file, &fleet)
                            .is_err_and(|e| e.kind() == io::ErrorKind::PermissionDenied),
                        "alt {name}"
                    );
                    assert!(
                        checked_reference(&file, &fleet, None)
                            .is_err_and(|e| e.kind() == io::ErrorKind::PermissionDenied),
                        "alt {name}"
                    );
                }
                checked_path(&alt.join("ordinary"), &fleet)?;
            }
            return Ok(());
        }
        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        fs::create_dir(root.join("fleet"))?;
        for name in files.into_iter().chain(["xdg/ordinary"]) {
            let file = root.join(name);
            fs::create_dir_all(file.parent().unwrap())?;
            fs::write(file, b"fixture")?;
        }
        let run_child = |home_env: &Path,
                         profile: &Path,
                         alt_env: Option<&Path>|
         -> io::Result<()> {
            let mut cmd = std::process::Command::new(std::env::current_exe()?);
            cmd.args([
                "--exact",
                "attachment::paths::tests::credential_stores_are_not_attachment_or_reference_sources",
            ])
            .env(CASE, &root)
            .env("HOME", home_env)
            .env("USERPROFILE", profile)
            .env("XDG_CONFIG_HOME", root.join("xdg"))
            .env("DOCKER_CONFIG", root.join("docker"))
            .env(
                "KUBECONFIG",
                std::env::join_paths([root.join("kube-one"), root.join("kube-two")]).unwrap(),
            )
            .env("AWS_SHARED_CREDENTIALS_FILE", root.join("aws-credentials"))
            .env("AWS_CONFIG_FILE", root.join("aws-config"))
            .env("AWS_WEB_IDENTITY_TOKEN_FILE", root.join("web-token"));
            #[cfg(windows)]
            if let Some(alt) = alt_env {
                cmd.env(ALT, alt);
            } else {
                cmd.env_remove(ALT);
            }
            #[cfg(not(windows))]
            let _ = alt_env;
            assert!(cmd.status()?.success());
            Ok(())
        };
        run_child(&root, &root, None)?;
        #[cfg(windows)]
        {
            let alt_dir = tempfile::tempdir()?;
            let alt = alt_dir.path().canonicalize()?;
            for name in [".gnupg/key", ".config/git/credentials", "ordinary"] {
                let file = alt.join(name);
                fs::create_dir_all(file.parent().unwrap())?;
                fs::write(file, b"fixture")?;
            }
            let sv = crate::win_fs::strip_verbatim;
            let plain_root = PathBuf::from(sv(&root.to_string_lossy()).to_ascii_uppercase());
            let plain_alt = sv(&alt.to_string_lossy());
            let mixed_alt = PathBuf::from(plain_alt.to_ascii_lowercase());
            run_child(&alt, &root, Some(&alt))?;
            run_child(&mixed_alt, &plain_root, Some(&alt))?;
            run_child(&mixed_alt, &plain_root, Some(Path::new(&plain_alt)))?;
            run_child(Path::new("relative-home"), &root, None)?;
        }
        Ok(())
    }

    #[test]
    fn claude_settings_are_not_an_attachment_source() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let settings = home.path().join(".claude.json");
        fs::create_dir(home.path().join("fleet"))?;
        fs::write(&settings, b"synthetic settings")?;
        assert!(
            check_in_home(
                &settings,
                &fs::canonicalize(home.path())?.join("fleet"),
                home.path(),
                None
            )
            .is_err_and(|e| e.kind() == io::ErrorKind::PermissionDenied)
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_open_regular_accepts_files_and_refuses_dirs_and_junctions() -> io::Result<()> {
        use std::io::Read as _;
        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let sub = root.join("sub");
        fs::create_dir(&sub)?;
        let file = sub.join("note.txt");
        fs::write(&file, b"hello world")?;
        let plain = PathBuf::from(crate::win_fs::strip_verbatim(&file.to_string_lossy()));
        for candidate in [&file, &plain] {
            let mut content = Vec::new();
            open_regular(candidate)?.read_to_end(&mut content)?;
            assert_eq!(content, b"hello world");
        }
        assert_eq!(
            open_regular(Path::new("rel.txt")).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            open_regular(&root.join("missing.txt")).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            open_regular(&sub).unwrap_err().kind(),
            io::ErrorKind::IsADirectory
        );
        let junc = root.join("junc");
        crate::win_fs::tests::create_ntfs_junction(&junc, &sub)?;
        for bad in [junc.as_path(), junc.join("note.txt").as_path()] {
            assert_eq!(
                open_regular(bad).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
        }
        fs::remove_dir(&junc)?;
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_prepared_attachment_bind_size_and_prefix_keep_cursor() -> io::Result<()> {
        use std::io::Seek as _;
        let home_dir = tempfile::tempdir()?;
        let home = home_dir.path().canonicalize()?;
        let session = crate::SessionId::new();
        let session_dir = home.join("attachments").join(session.to_string());
        fs::create_dir_all(&session_dir)?;
        let file_path = session_dir.join("payload.bin");
        fs::write(&file_path, b"0123456789abcdef")?;
        let mut handle = fs::File::open(&file_path)?;
        assert_eq!(handle.seek(io::SeekFrom::Start(4))?, 4);
        let shared = Arc::new(handle);
        let sv = crate::win_fs::strip_verbatim;
        let plain = PathBuf::from(sv(&file_path.to_string_lossy()));
        let mixed = PathBuf::from(sv(&session_dir.to_string_lossy()).to_ascii_uppercase())
            .join("PAYLOAD.BIN");
        for candidate in [&file_path, &plain, &mixed] {
            let copy = PreparedAttachment::bind(&home, session, candidate, Arc::clone(&shared))?;
            assert!(copy.matches(session, candidate));
            assert_eq!(copy.verified_size()?, 16);
            assert_eq!(copy.prefix(6)?, (16, b"012345".to_vec()));
            assert_eq!(copy.prefix(32)?, (16, b"0123456789abcdef".to_vec()));
            assert_eq!(copy.prefix(0)?, (16, Vec::new()));
        }
        let copy = PreparedAttachment::bind(&home, session, &file_path, Arc::clone(&shared))?;
        std::thread::scope(|scope| {
            let tasks: Vec<_> = (0..4)
                .map(|_| {
                    let c = copy.clone();
                    scope.spawn(move || c.prefix(6))
                })
                .collect();
            for task in tasks {
                assert_eq!(task.join().unwrap().unwrap(), (16, b"012345".to_vec()));
            }
        });
        assert_eq!(shared.as_ref().stream_position()?, 4);
        let empty_path = session_dir.join("empty.bin");
        fs::write(&empty_path, b"")?;
        let empty =
            PreparedAttachment::bind(&home, session, &empty_path, fs::File::open(&empty_path)?)?;
        assert_eq!(
            (empty.verified_size()?, empty.prefix(8)?),
            (0, (0, Vec::new()))
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_prepared_attachment_refuses_escape_swap_and_junctions() -> io::Result<()> {
        let denied = |res: io::Result<PreparedAttachment>| {
            assert_eq!(res.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
        };
        let (home_dir, other_dir) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let (home, other) = (
            home_dir.path().canonicalize()?,
            other_dir.path().canonicalize()?,
        );
        let session = crate::SessionId::new();
        let session_dir = home.join("attachments").join(session.to_string());
        fs::create_dir_all(&session_dir)?;
        let (stored, outside) = (session_dir.join("a.txt"), other.join("outside.txt"));
        fs::write(&stored, b"alpha")?;
        fs::write(&outside, b"omega")?;
        let plain_sdir = PathBuf::from(crate::win_fs::strip_verbatim(
            &session_dir.to_string_lossy(),
        ));
        let dotdot = plain_sdir
            .join("..")
            .join(session.to_string())
            .join("a.txt");
        denied(PreparedAttachment::bind(
            &home,
            session,
            Path::new("a.txt"),
            fs::File::open(&stored)?,
        ));
        denied(PreparedAttachment::bind(
            &home,
            session,
            &dotdot,
            fs::File::open(&stored)?,
        ));
        denied(PreparedAttachment::bind(
            &home,
            session,
            &outside,
            fs::File::open(&outside)?,
        ));
        denied(PreparedAttachment::bind(
            &home,
            crate::SessionId::new(),
            &stored,
            fs::File::open(&stored)?,
        ));
        denied(PreparedAttachment::bind(
            &home,
            session,
            &stored,
            fs::File::open(&outside)?,
        ));
        denied(PreparedAttachment::bind(
            &home,
            session,
            &session_dir,
            crate::win_fs::open_dir_walk_no_follow(&session_dir)?,
        ));
        let copy = PreparedAttachment::bind(&home, session, &stored, fs::File::open(&stored)?)?;
        let link = session_dir.join("hardlink.txt");
        fs::hard_link(&stored, &link)?;
        assert_eq!(
            copy.verified_size().unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        fs::remove_file(&link)?;
        assert_eq!(copy.verified_size()?, 5);
        fs::rename(&stored, session_dir.join("moved.txt"))?;
        fs::write(&stored, b"replaced")?;
        assert_eq!(
            copy.verified_size().unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            copy.prefix(4).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        let junc_session = crate::SessionId::new();
        let junc_dir = home.join("attachments").join(junc_session.to_string());
        crate::win_fs::tests::create_ntfs_junction(&junc_dir, &other)?;
        denied(PreparedAttachment::bind(
            &home,
            junc_session,
            &junc_dir.join("outside.txt"),
            fs::File::open(&outside)?,
        ));
        fs::remove_dir(&junc_dir)?;
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_is_loop_and_missing_location_handle_valid_and_junction_parents() -> io::Result<()> {
        assert!(is_loop(&io::Error::from_raw_os_error(1921)));
        assert!(!is_loop(&io::Error::from_raw_os_error(2)));
        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let sub = root.join("sub");
        fs::create_dir(&sub)?;
        let existing_file = sub.join("exists.txt");
        fs::write(&existing_file, b"ok")?;
        assert_eq!(
            missing_location(&sub.join("absent.txt"), false)?,
            (sub.clone(), sub.join("absent.txt"))
        );
        assert_eq!(
            missing_location(&sub.join("deep").join("leaf"), false)?,
            (sub.clone(), sub.join("deep").join("leaf"))
        );
        assert_eq!(
            missing_location(&existing_file.join("child"), false)?,
            (existing_file.clone(), existing_file.join("child"))
        );
        let plain_sub = PathBuf::from(crate::win_fs::strip_verbatim(&sub.to_string_lossy()));
        let raw_dotdot = PathBuf::from(format!(r"{}\..\absent.txt", sub.display()));
        let junc = root.join("junc");
        crate::win_fs::tests::create_ntfs_junction(&junc, &sub)?;
        for (bad, loop_flag) in [
            (existing_file.as_path(), false),
            (plain_sub.join("..").join("absent.txt").as_path(), false),
            (raw_dotdot.as_path(), false),
            (junc.as_path(), false),
            (junc.join("absent.txt").as_path(), false),
            (junc.join("absent.txt").as_path(), true),
        ] {
            assert_eq!(
                missing_location(bad, loop_flag).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
        }
        fs::remove_dir(&junc)?;
        let home = tempfile::tempdir()?;
        assert_eq!(
            checked_reference(&sub.join("absent.txt"), home.path(), None)
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            check_in_home(
                &root.join(".SSH").join("id_rsa"),
                &home.path().canonicalize()?,
                &root,
                None
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );
        Ok(())
    }

    #[test]
    fn bind_refuses_relative_path_before_checking_missing_home() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("sample.txt");
        fs::write(&file, b"x")?;
        let missing_home = dir.path().join("absent-home");
        let err = PreparedAttachment::bind(
            &missing_home,
            crate::SessionId::new(),
            Path::new("relative.txt"),
            fs::File::open(&file)?,
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_prepared_attachment_refuses_swapped_parent_and_ads_stream() -> io::Result<()> {
        let home_dir = tempfile::tempdir()?;
        let home = home_dir.path().canonicalize()?;
        let session = crate::SessionId::new();
        let session_dir = home.join("attachments").join(session.to_string());
        fs::create_dir_all(&session_dir)?;

        let stored = session_dir.join("copy.txt");
        fs::write(&stored, b"main")?;
        let ads_path = PathBuf::from(format!("{}:extra", stored.display()));
        fs::write(&ads_path, b"alternate")?;

        let ads_err = PreparedAttachment::bind(&home, session, &stored, fs::File::open(&ads_path)?)
            .unwrap_err();
        assert_eq!(ads_err.kind(), io::ErrorKind::PermissionDenied);
        assert!(matches!(
            open_regular(&ads_path).unwrap_err().kind(),
            io::ErrorKind::InvalidInput | io::ErrorKind::PermissionDenied
        ));

        let copy = PreparedAttachment::bind(&home, session, &stored, fs::File::open(&stored)?)?;
        assert_eq!(copy.prefix(16)?, (4, b"main".to_vec()));

        let parked = home.join("attachments").join("parked-copy.txt");
        let moved_dir = home.join("attachments").join(format!("{session}-old"));
        fs::rename(&stored, &parked)?;
        fs::rename(&session_dir, &moved_dir)?;
        fs::create_dir(&session_dir)?;
        fs::rename(&parked, &stored)?;
        let parent_err = copy.verified_size().unwrap_err();
        assert_eq!(parent_err.kind(), io::ErrorKind::PermissionDenied);
        let prefix_err = copy.prefix(4).unwrap_err();
        assert_eq!(prefix_err.kind(), io::ErrorKind::PermissionDenied);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_missing_location_normalizes_ordinary_curdir_only() -> io::Result<()> {
        let (dir, home) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let (root, h) = (dir.path().canonicalize()?, home.path().canonicalize()?);
        let sub = root.join("sub");
        fs::create_dir(&sub)?;
        let sv = crate::win_fs::strip_verbatim;
        let cur = PathBuf::from(format!(r"{}\.\absent.txt", sv(&sub.to_string_lossy())));
        assert_eq!(
            missing_location(&cur, false)?,
            (sub.clone(), sub.join("absent.txt"))
        );
        assert_eq!(
            checked_reference(&cur, &h, None).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        let prot = PathBuf::from(format!(r"{}\.ssh\.\id", sv(&root.to_string_lossy())));
        let denied = io::ErrorKind::PermissionDenied;
        assert_eq!(
            check_in_home(&prot, &h, &root, None).unwrap_err().kind(),
            denied
        );
        let verb = PathBuf::from(format!(r"{}\.\absent.txt", sub.display()));
        assert_eq!(missing_location(&verb, false).unwrap_err().kind(), denied);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_protected_root_allows_distinct_case_sensitive_sibling() -> io::Result<()> {
        let (dir, ci_dir) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let home = dir.path().canonicalize()?;
        crate::win_fs::tests::enable_case_sensitive_dir(&home)?;
        let (fleet, lo, hi) = (home.join("fleet"), home.join(".ssh"), home.join(".SSH"));
        for d in [&fleet, &lo, &hi] {
            fs::create_dir(d)?;
        }
        let (secret, public) = (lo.join("id_ed25519"), hi.join("note.txt"));
        fs::write(&secret, b"secret")?;
        fs::write(&public, b"public")?;
        let denied = io::ErrorKind::PermissionDenied;
        let lower_home = PathBuf::from(
            crate::win_fs::strip_verbatim(&home.to_string_lossy()).to_ascii_lowercase(),
        );
        for candidate_home in [&home, &lower_home] {
            assert_eq!(
                check_in_home(&secret, &fleet, candidate_home, None)
                    .unwrap_err()
                    .kind(),
                denied
            );
            assert_eq!(
                check_in_home(&public, &fleet, candidate_home, None)?,
                public
            );
        }
        let ci_home = ci_dir.path().canonicalize()?;
        let ci_fleet = ci_home.join("fleet");
        fs::create_dir(&ci_fleet)?;
        fs::create_dir(ci_home.join(".ssh"))?;
        fs::write(ci_home.join(".ssh").join("id"), b"secret")?;
        let ci_cand = ci_home.join(".SSH").join("id");
        assert_eq!(
            check_in_home(&ci_cand, &ci_fleet, &ci_home, None)
                .unwrap_err()
                .kind(),
            denied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_protected_junction_allows_distinct_case_sensitive_sibling() -> io::Result<()> {
        let mk_junc = crate::win_fs::tests::create_ntfs_junction;
        let assert_denied = |p: &Path, f: &Path, h: &Path| {
            assert_eq!(
                check_in_home(p, f, h, None).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
        };
        let (dir, target_dir, anc_dir, ci_dir) = (
            tempfile::tempdir()?,
            tempfile::tempdir()?,
            tempfile::tempdir()?,
            tempfile::tempdir()?,
        );
        let (home, target) = (
            dir.path().canonicalize()?,
            target_dir.path().canonicalize()?,
        );
        crate::win_fs::tests::enable_case_sensitive_dir(&home)?;
        let (fleet, hi_ssh, hi_gnupg, hi_aws) = (
            home.join("fleet"),
            home.join(".SSH"),
            home.join(".GNUPG"),
            home.join(".AWS"),
        );
        for d in [&fleet, &hi_ssh, &hi_gnupg, &hi_aws] {
            fs::create_dir(d)?;
        }
        let absent_target = target_dir.path().join("absent");
        fs::create_dir(&absent_target)?;
        mk_junc(&home.join(".ssh"), &target)?;
        mk_junc(&home.join(".gnupg"), &hi_gnupg)?;

        let (public, secret, direct, alias_secret, dangling_sib) = (
            hi_ssh.join("note.txt"),
            home.join(".ssh").join("id_ed25519"),
            target.join("id_ed25519"),
            hi_gnupg.join("sec.key"),
            hi_aws.join("config"),
        );
        for p in [&public, &direct, &alias_secret, &dangling_sib] {
            fs::write(p, b"data")?;
        }
        let lower_home = PathBuf::from(
            crate::win_fs::strip_verbatim(&home.to_string_lossy()).to_ascii_lowercase(),
        );
        for candidate_home in [&home, &lower_home] {
            assert_eq!(
                check_in_home(&public, &fleet, candidate_home, None)?,
                public
            );
            for refused in [&secret, &direct, &alias_secret] {
                assert_denied(refused, &fleet, candidate_home);
            }
        }
        mk_junc(&home.join(".aws"), &absent_target)?;
        fs::remove_dir(&absent_target)?;
        for candidate_home in [&home, &lower_home] {
            assert_denied(&dangling_sib, &fleet, candidate_home);
            assert_denied(&public, &fleet, candidate_home);
        }
        let anc_home = anc_dir.path().canonicalize()?;
        crate::win_fs::tests::enable_case_sensitive_dir(&anc_home)?;
        let (anc_fleet, anc_sib) = (anc_home.join("fleet"), anc_home.join(".SSH"));
        for d in [&anc_fleet, &anc_sib] {
            fs::create_dir(d)?;
        }
        mk_junc(&anc_home.join(".ssh"), &anc_home)?;
        let anc_file = anc_sib.join("note.txt");
        fs::write(&anc_file, b"data")?;
        assert!(!distinct_case_sensitive_entries_checked(
            &anc_sib,
            &anc_home.join(".ssh"),
            &|| Ok(())
        )?);
        assert_denied(&anc_file, &anc_fleet, &anc_home);
        let ci_home = ci_dir.path().canonicalize()?;
        let ci_fleet = ci_home.join("fleet");
        fs::create_dir(&ci_fleet)?;
        mk_junc(&ci_home.join(".ssh"), &target)?;
        assert_denied(
            &ci_home.join(".SSH").join("id_ed25519"),
            &ci_fleet,
            &ci_home,
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_protected_root_rejects_later_dangling_junction_and_inconclusive_check()
    -> io::Result<()> {
        use std::os::windows::fs::OpenOptionsExt as _;
        let (dir, tgt) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let (home, real_tgt) = (dir.path().canonicalize()?, tgt.path().canonicalize()?);
        crate::win_fs::tests::enable_case_sensitive_dir(&home)?;
        let (upper, lower) = (home.join("Sub"), home.join("sub"));
        fs::create_dir(&upper)?;
        fs::create_dir(&lower)?;
        let gone = real_tgt.join("gone");
        fs::create_dir(&gone)?;
        let dangling_root = upper.join("Dangling");
        crate::win_fs::tests::create_ntfs_junction(&dangling_root, &gone)?;
        fs::remove_dir(&gone)?;
        let valid_root = upper.join("Valid");
        crate::win_fs::tests::create_ntfs_junction(&valid_root, &real_tgt)?;
        let (sib_dang, sib_valid, sib_absent) = (
            lower.join("Dangling"),
            lower.join("Valid"),
            lower.join("Absent"),
        );
        for d in [&sib_dang, &sib_valid, &sib_absent] {
            fs::create_dir(d)?;
        }
        let (f_dang, f_valid, f_absent, f_tgt) = (
            sib_dang.join("ok.txt"),
            sib_valid.join("ok.txt"),
            sib_absent.join("ok.txt"),
            real_tgt.join("secret.txt"),
        );
        for f in [&f_dang, &f_valid, &f_absent, &f_tgt] {
            fs::write(f, b"ok")?;
        }
        let denied = io::ErrorKind::PermissionDenied;
        assert_eq!(
            check_against(
                &f_dang,
                &f_dang.canonicalize()?,
                None,
                [dangling_root.clone()].into_iter()
            )
            .unwrap_err()
            .kind(),
            denied
        );
        let f_dang_nested = sib_dang.join("nested").join("ok.txt");
        fs::create_dir(sib_dang.join("nested"))?;
        fs::write(&f_dang_nested, b"ok")?;
        assert_eq!(
            check_against(
                &f_dang_nested,
                &f_dang_nested.canonicalize()?,
                None,
                [dangling_root.join("nested")].into_iter()
            )
            .unwrap_err()
            .kind(),
            denied
        );
        assert!(resolve_plainly_absent_root(&dangling_root).is_none());
        assert!(resolve_plainly_absent_root(&dangling_root.join("nested")).is_none());
        assert!(resolve_plainly_absent_root(&upper.join("Absent")).is_some());
        check_against(
            &f_valid,
            &f_valid.canonicalize()?,
            None,
            [valid_root.clone()].into_iter(),
        )?;
        assert_eq!(
            check_against(
                &f_tgt,
                &f_tgt.canonicalize()?,
                None,
                [valid_root].into_iter()
            )
            .unwrap_err()
            .kind(),
            denied
        );
        check_against(
            &f_absent,
            &f_absent.canonicalize()?,
            None,
            [upper.join("Absent")].into_iter(),
        )?;
        let _del_lock = fs::OpenOptions::new()
            .access_mode(crate::win_fs::DELETE)
            .share_mode(crate::win_fs::SHARE_ALL)
            .custom_flags(0x0200_0000)
            .open(&upper)?;
        let (_, cf) = crate::win_fs::open_entry_walk_pinned_no_follow(&lower, false)?;
        let (_, rf) = crate::win_fs::open_entry_walk_pinned_no_follow(&upper, false)?;
        assert!(crate::win_fs::is_proven_outside_dir_handle(&cf, &rf).is_err());
        assert_eq!(
            check_against(
                &f_absent,
                &f_absent.canonicalize()?,
                None,
                [upper].into_iter()
            )
            .unwrap_err()
            .kind(),
            denied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_source_admission_refuses_intermediate_junction_and_same_path_swap() -> io::Result<()>
    {
        let (dir, out, fleet_dir) = (
            tempfile::tempdir()?,
            tempfile::tempdir()?,
            tempfile::tempdir()?,
        );
        let (root, target, fleet) = (
            dir.path().canonicalize()?,
            out.path().canonicalize()?,
            fleet_dir.path().canonicalize()?,
        );
        fs::write(target.join("note.txt"), b"hello")?;
        let link = root.join("link");
        crate::win_fs::tests::create_ntfs_junction(&link, &target)?;
        assert_eq!(
            SourceLocation::resolve(&link.join("note.txt"))
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        let file = root.join("swap.txt");
        fs::write(&file, b"original")?;
        let sid = crate::SessionId::new();
        let admitted_att = SourceLocation::resolve(&file)?.admit_attachment(&fleet, sid)?;
        let admitted_ref = SourceLocation::resolve(&file)?
            .admit_reference(&fleet, None)?
            .expect("existing reference");
        let aside = root.join("swap-aside.txt");
        fs::rename(&file, &aside)?;
        fs::write(&file, b"replaced")?;
        assert_eq!(fs::read(&file)?, b"replaced");
        let att_err = admitted_att.open_regular().unwrap_err();
        let ref_err = admitted_ref.open_regular().unwrap_err();
        assert_eq!(att_err.kind(), io::ErrorKind::Other);
        assert_eq!(ref_err.kind(), io::ErrorKind::Other);
        assert!(att_err.to_string().contains("changed before it was opened"));
        assert!(ref_err.to_string().contains("changed before it was opened"));
        let aside2 = root.join("swap-aside-2.txt");
        let mut replaced = false;
        let swapped = open_attachment_inner(&file, &fleet, || {
            fs::rename(&file, &aside2)?;
            fs::write(&file, b"swapped2")?;
            assert_eq!(fs::read(&file)?, b"swapped2");
            replaced = true;
            Ok(())
        });
        assert!(replaced);
        let swap_err = swapped.unwrap_err();
        assert_eq!(swap_err.kind(), io::ErrorKind::Other);
        assert!(
            swap_err
                .to_string()
                .contains("changed before it was opened")
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_prepared_prefix_rejects_case_rename_and_in_interval_mutation() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let home = dir.path().canonicalize()?;
        let sid = crate::SessionId::new();
        let sdir = home.join("attachments").join(sid.to_string());
        fs::create_dir_all(&sdir)?;
        let stored = sdir.join("note.txt");
        fs::write(&stored, b"hello")?;
        let copy = PreparedAttachment::bind(&home, sid, &stored, fs::File::open(&stored)?)?;
        let parked = sdir.join("parked.txt");
        let (size, bytes) = copy.prefix_windows_with_hook(5, |p| {
            assert_eq!(fs::rename(p, &parked).unwrap_err().raw_os_error(), Some(32));
            Ok(())
        })?;
        assert_eq!((size, bytes), (5, b"hello".to_vec()));
        let parked_dir = home.join("attachments").join("parked-dir");
        let (size, bytes) = copy.prefix_windows_with_hook(5, |_| {
            assert_eq!(
                fs::rename(&sdir, &parked_dir).unwrap_err().raw_os_error(),
                Some(32)
            );
            Ok(())
        })?;
        assert_eq!((size, bytes), (5, b"hello".to_vec()));
        let extra = sdir.join("extra.txt");
        let link_err = copy
            .prefix_windows_with_hook(5, |p| fs::hard_link(p, &extra))
            .unwrap_err();
        assert_eq!(link_err.kind(), io::ErrorKind::PermissionDenied);
        fs::remove_file(&extra)?;
        let grow_err = copy
            .prefix_windows_with_hook(5, |p| fs::write(p, b"hello!"))
            .unwrap_err();
        assert_eq!(grow_err.kind(), io::ErrorKind::PermissionDenied);
        fs::write(&stored, b"hello")?;
        let upper = sdir.join("NOTE.txt");
        fs::rename(&stored, &upper)?;
        assert_eq!(
            copy.verified_size().unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            copy.prefix(5).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_source_location_rejects_unc_device_and_remote_drives_before_open() -> io::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let local = dir.path().join("ok.txt");
        fs::write(&local, b"ok")?;
        reject_unc_or_device(&local)?;
        let canon = local.canonicalize()?;
        reject_unc_or_device(&canon)?;

        let non_local = (b'D'..=b'Z')
            .rev()
            .find(|&d| crate::win_fs::ensure_local_drive_letter(d).is_err())
            .unwrap() as char;
        let remote_disk = format!(r"{non_local}:\file.txt");
        let remote_verbatim = format!(r"\\?\{non_local}:\file.txt");
        for bad in [
            r"\\192.0.2.1\share\file.txt",
            r"\\?\UNC\192.0.2.1\share\file.txt",
            "//192.0.2.1/share/file.txt",
            r"\/192.0.2.1/share/file.txt",
            r"/\192.0.2.1\share\file.txt",
            r"\\.\pipe\fleet-test",
            "//./pipe/fleet-test",
            r"\\?\GLOBALROOT\Device\HarddiskVolume1\a",
            "//?/C:/a",
            remote_disk.as_str(),
            remote_verbatim.as_str(),
        ] {
            let p = Path::new(bad);
            assert_eq!(
                reject_unc_or_device(p).unwrap_err().kind(),
                io::ErrorKind::InvalidInput,
                "{bad}"
            );
            assert_eq!(
                SourceLocation::resolve(p).unwrap_err().kind(),
                io::ErrorKind::InvalidInput,
                "{bad}"
            );
        }
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_appdata_credential_roots_are_refused() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let home = dir.path().canonicalize()?;
        let fleet = home.join("fleet");
        fs::create_dir(&fleet)?;
        let protected_rel = [
            r"AppData\Roaming\Microsoft\Credentials\cred.bin",
            r"AppData\Roaming\Microsoft\Protect\key.bin",
            r"AppData\Roaming\GitHub CLI\hosts.yml",
            r"AppData\Roaming\gcloud\credentials.db",
            r"AppData\Local\Microsoft\Credentials\local.bin",
            r"AppData\Local\agy\token.json",
        ];
        for rel in protected_rel {
            let p = home.join(rel);
            fs::create_dir_all(p.parent().unwrap())?;
            fs::write(&p, b"secret")?;
            assert_eq!(
                check_in_home(&p, &fleet, &home, None).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied,
                "expected refusal for {rel}"
            );
        }
        let ok = home.join(r"AppData\Roaming\Ordinary\note.txt");
        fs::create_dir_all(ok.parent().unwrap())?;
        fs::write(&ok, b"ok")?;
        assert_eq!(check_in_home(&ok, &fleet, &home, None)?, ok);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_protected_file_rejects_ads_and_hardlink_identity() -> io::Result<()> {
        let (dir, out) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let (home, outside) = (dir.path().canonicalize()?, out.path().canonicalize()?);
        let fleet = home.join("fleet");
        fs::create_dir(&fleet)?;
        let npmrc = home.join(".npmrc");
        fs::write(&npmrc, b"//registry/:_authToken=x")?;
        let ads = PathBuf::from(format!("{}:secret", npmrc.display()));
        fs::write(&ads, b"ads")?;
        assert!(matches!(
            SourceLocation::resolve(&ads).unwrap_err().kind(),
            io::ErrorKind::InvalidInput | io::ErrorKind::PermissionDenied
        ));
        assert!(matches!(
            check_in_home(&ads, &fleet, &home, None).unwrap_err().kind(),
            io::ErrorKind::InvalidInput | io::ErrorKind::PermissionDenied
        ));
        assert!(matches!(
            open_regular(&ads).unwrap_err().kind(),
            io::ErrorKind::InvalidInput | io::ErrorKind::PermissionDenied
        ));
        let alias = outside.join("alias.txt");
        fs::hard_link(&npmrc, &alias)?;
        let alias_real = alias.canonicalize()?;
        assert_eq!(
            check_against(&alias, &alias_real, None, [npmrc].into_iter())
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_verbatim_forward_slash_is_refused() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let sub = root.join("sub");
        fs::create_dir(&sub)?;
        let file = sub.join("note.txt");
        fs::write(&file, b"hello")?;
        let canon = file.canonicalize()?;
        let bad_leaf = PathBuf::from(format!("{}/note.txt", sub.display()));
        let bad_root = PathBuf::from(canon.to_string_lossy().replacen(r":\", ":/", 1));
        assert!(!crate::win_fs::path_eq_ci(&bad_leaf, &canon));
        assert!(!crate::win_fs::path_eq_ci(&bad_root, &canon));
        assert_eq!(
            open_regular(&bad_leaf).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            open_regular(&bad_root).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            SourceLocation::resolve(&bad_leaf).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_bind_refuses_reparse_data_root() -> io::Result<()> {
        let (real_dir, link_dir) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let (real_home, link_root) = (
            real_dir.path().canonicalize()?,
            link_dir.path().canonicalize()?,
        );
        let sid = crate::SessionId::new();
        let sdir = real_home.join("attachments").join(sid.to_string());
        fs::create_dir_all(&sdir)?;
        let stored = sdir.join("note.txt");
        fs::write(&stored, b"hello")?;
        let direct_junc = link_root.join("home_link");
        crate::win_fs::tests::create_ntfs_junction(&direct_junc, &real_home)?;
        assert_eq!(
            PreparedAttachment::bind(&direct_junc, sid, &stored, fs::File::open(&stored)?)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        let nested_home = real_home.join("nested");
        let nested_sdir = nested_home.join("attachments").join(sid.to_string());
        fs::create_dir_all(&nested_sdir)?;
        let nested_file = nested_sdir.join("note.txt");
        fs::write(&nested_file, b"hello")?;
        let below_junc = direct_junc.join("nested");
        assert_eq!(
            PreparedAttachment::bind(
                &below_junc,
                sid,
                &nested_file,
                fs::File::open(&nested_file)?
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_directory_and_sharing_errors_keep_contract_kinds() -> io::Result<()> {
        use std::os::windows::fs::OpenOptionsExt as _;
        let (dir, out) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let (home, target) = (dir.path().canonicalize()?, out.path().canonicalize()?);
        let sub = home.join("sub");
        fs::create_dir(&sub)?;
        let trailing_dir = PathBuf::from(format!(r"{}\", sub.display()));
        assert_eq!(
            open_regular(&trailing_dir).unwrap_err().kind(),
            io::ErrorKind::IsADirectory
        );
        let plain_root = PathBuf::from(format!(
            "{}\\",
            crate::win_fs::strip_verbatim(&home.to_string_lossy())
                .get(..2)
                .unwrap()
        ));
        let verb_root = PathBuf::from(format!(r"\\?\{}", plain_root.display()));
        assert_eq!(
            open_regular(&plain_root).unwrap_err().kind(),
            io::ErrorKind::IsADirectory
        );
        assert_eq!(
            open_regular(&verb_root).unwrap_err().kind(),
            io::ErrorKind::IsADirectory
        );
        let junc = home.join("junc");
        crate::win_fs::tests::create_ntfs_junction(&junc, &target)?;
        let trailing_junc = PathBuf::from(format!(r"{}\", junc.display()));
        assert_eq!(
            open_regular(&trailing_junc).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        let file = sub.join("note.txt");
        fs::write(&file, b"hello")?;
        let trailing_file = PathBuf::from(format!(r"{}\", file.display()));
        assert_eq!(
            open_regular(&trailing_file).unwrap_err().kind(),
            io::ErrorKind::NotADirectory
        );
        assert_eq!(
            open_source_no_follow_checked(&trailing_file, &|| Ok(()))
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotADirectory
        );
        let sid = crate::SessionId::new();
        let fleet = home.join("fleet");
        fs::create_dir(&fleet)?;
        assert_eq!(
            SourceLocation::resolve(&trailing_file)?
                .admit_attachment(&fleet, sid)
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotADirectory
        );
        assert_eq!(
            SourceLocation::resolve(&plain_root)?
                .admit_attachment(&fleet, sid)?
                .open_regular()
                .unwrap_err()
                .kind(),
            io::ErrorKind::IsADirectory
        );
        let sdir = home.join("attachments").join(sid.to_string());
        fs::create_dir_all(&sdir)?;
        let stored = sdir.join("held.txt");
        fs::write(&stored, b"hello")?;
        let copy = PreparedAttachment::bind(&home, sid, &stored, fs::File::open(&stored)?)?;
        let _del = fs::OpenOptions::new()
            .access_mode(crate::win_fs::DELETE)
            .share_mode(crate::win_fs::SHARE_ALL)
            .open(&stored)?;
        let vs_err = copy.verified_size().unwrap_err();
        assert_eq!(vs_err.raw_os_error(), Some(32), "{vs_err:?}");
        assert_ne!(vs_err.kind(), io::ErrorKind::PermissionDenied);
        let _dir_del = fs::OpenOptions::new()
            .access_mode(crate::win_fs::DELETE)
            .share_mode(crate::win_fs::SHARE_ALL)
            .custom_flags(0x0200_0000)
            .open(&sdir)?;
        let bind_err =
            PreparedAttachment::bind(&home, sid, &stored, fs::File::open(&stored)?).unwrap_err();
        assert_eq!(bind_err.raw_os_error(), Some(32), "{bind_err:?}");
        assert_ne!(bind_err.kind(), io::ErrorKind::PermissionDenied);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_bind_accepts_ordinary_relative_home_and_refuses_traversal() -> io::Result<()> {
        let dir = tempfile::tempdir_in(".")?;
        let name = dir.path().file_name().expect("temp dir name");
        let rel_home = PathBuf::from(name);
        let dot_rel_home = Path::new(".").join(name);
        let abs_home = dir.path().canonicalize()?;
        let sid = crate::SessionId::new();
        let sdir = abs_home.join("attachments").join(sid.to_string());
        fs::create_dir_all(&sdir)?;
        let stored = sdir.join("note.txt");
        fs::write(&stored, b"hello")?;

        let copy = PreparedAttachment::bind(&rel_home, sid, &stored, fs::File::open(&stored)?)?;
        assert_eq!(copy.verified_size()?, 5);
        drop(copy);

        let dot_copy =
            PreparedAttachment::bind(&dot_rel_home, sid, &stored, fs::File::open(&stored)?)?;
        assert_eq!(dot_copy.verified_size()?, 5);
        drop(dot_copy);

        let trav_home = rel_home.join("..").join(name);
        let trav_err = PreparedAttachment::bind(&trav_home, sid, &stored, fs::File::open(&stored)?)
            .unwrap_err();
        assert_eq!(trav_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(trav_err.raw_os_error(), None);

        let empty_err =
            PreparedAttachment::bind(Path::new(""), sid, &stored, fs::File::open(&stored)?)
                .unwrap_err();
        assert_eq!(empty_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(empty_err.raw_os_error(), None);

        let target_dir = tempfile::tempdir()?;
        let target_home = target_dir.path().canonicalize()?;
        let target_sdir = target_home.join("attachments").join(sid.to_string());
        fs::create_dir_all(&target_sdir)?;
        let target_stored = target_sdir.join("note.txt");
        fs::write(&target_stored, b"hello")?;
        let junc = dir.path().join("junc");
        crate::win_fs::tests::create_ntfs_junction(&junc, &target_home)?;
        let junc_err = PreparedAttachment::bind(
            &rel_home.join("junc"),
            sid,
            &target_stored,
            fs::File::open(&target_stored)?,
        )
        .unwrap_err();
        assert_eq!(junc_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(junc_err.raw_os_error(), None);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_bind_and_verified_size_keep_native_access_denied() -> io::Result<()> {
        use std::os::windows::process::CommandExt as _;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        struct AclGuard(PathBuf);
        impl Drop for AclGuard {
            fn drop(&mut self) {
                let _ = std::process::Command::new("icacls")
                    .arg(&self.0)
                    .args(["/remove:d", "*S-1-1-0"])
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .creation_flags(CREATE_NO_WINDOW)
                    .status();
            }
        }

        let raw_denied = map_copy_open_err(io::Error::from_raw_os_error(5));
        assert_eq!(raw_denied.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(raw_denied.raw_os_error(), Some(5), "{raw_denied:?}");

        let (dir, link_dir) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let (home, link_root) = (dir.path().canonicalize()?, link_dir.path().canonicalize()?);
        let sid = crate::SessionId::new();
        let sdir = home.join("attachments").join(sid.to_string());
        fs::create_dir_all(&sdir)?;
        let stored = sdir.join("locked.txt");
        fs::write(&stored, b"hello")?;

        let copy = PreparedAttachment::bind(&home, sid, &stored, fs::File::open(&stored)?)?;
        let second = fs::File::open(&stored)?;

        let acl_guard = AclGuard(stored.clone());
        let status = std::process::Command::new("icacls")
            .arg(&stored)
            .args(["/deny", "*S-1-1-0:(R,RA)"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()?;
        assert!(status.success(), "icacls deny failed: {status}");

        let vs_err = copy.verified_size().unwrap_err();
        assert_eq!(vs_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(vs_err.raw_os_error(), Some(5), "{vs_err:?}");

        let bind_err = PreparedAttachment::bind(&home, sid, &stored, second).unwrap_err();
        assert_eq!(bind_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(bind_err.raw_os_error(), Some(5), "{bind_err:?}");
        drop(copy);
        drop(acl_guard);

        let junc_home = link_root.join("home_link");
        crate::win_fs::tests::create_ntfs_junction(&junc_home, &home)?;
        let fresh = sdir.join("fresh.txt");
        fs::write(&fresh, b"hello")?;
        let junc_err =
            PreparedAttachment::bind(&junc_home, sid, &fresh, fs::File::open(&fresh)?).unwrap_err();
        assert_eq!(junc_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(junc_err.raw_os_error(), None);
        assert_eq!(
            junc_err.to_string(),
            "attachment is not this session's stored copy"
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_source_policy_reuses_handle_for_regular_file_roots() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let prot1 = root.join("prot1.txt");
        let prot2 = root.join("prot2.txt");
        let cand = root.join("cand.txt");
        fs::write(&prot1, b"one")?;
        fs::write(&prot2, b"two")?;
        fs::write(&cand, b"cand")?;

        let loc = SourceLocation::resolve(&cand)?;
        fs::remove_file(&cand)?;
        check_against_inner(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [prot1.clone(), prot2.clone()].into_iter(),
        )?;

        let alias = root.join("alias.txt");
        fs::hard_link(&prot2, &alias)?;
        let alias_loc = SourceLocation::resolve(&alias)?;
        let err = check_against_inner(
            alias_loc.original,
            &alias_loc.real,
            None,
            alias_loc.handle.as_ref(),
            [prot1, prot2].into_iter(),
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_source_policy_fails_closed_on_unavailable_roots() -> io::Result<()> {
        use std::os::windows::process::CommandExt as _;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        struct AclGuard(PathBuf, PathBuf);
        impl Drop for AclGuard {
            fn drop(&mut self) {
                for p in [&self.0, &self.1] {
                    let _ = std::process::Command::new("icacls")
                        .arg(p)
                        .args(["/remove:d", "*S-1-1-0"])
                        .stdin(std::process::Stdio::null())
                        .stdout(std::process::Stdio::null())
                        .stderr(std::process::Stdio::null())
                        .creation_flags(CREATE_NO_WINDOW)
                        .status();
                }
            }
        }

        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let cand = root.join("local.txt");
        fs::write(&cand, b"ok")?;
        let loc = SourceLocation::resolve(&cand)?;
        let missing_cand = root.join("missing.txt");
        let missing_loc = SourceLocation::resolve(&missing_cand)?;
        let missing_base = missing_loc.missing.as_ref().map(|(b, _)| b.as_path());

        let redirected_roots = [
            PathBuf::from(r"\\192.0.2.1\profiles\alice\AppData\Roaming\Microsoft\Credentials"),
            PathBuf::from(r"\\fileserver.example\profiles\alice\AppData\Roaming\Microsoft\Protect"),
            PathBuf::from(r"\\?\UNC\fileserver.example\profiles\alice\AppData\Roaming\gcloud"),
            PathBuf::from(r"\\.\UNC\fileserver.example\profiles\alice\AppData\Local\agy"),
            PathBuf::from(r"Z:\AppData\Roaming\Microsoft\Protect"),
            PathBuf::from(r"C:\Users\alice\AppData\Roaming\Microsoft\Credentials"),
        ];
        let fail_net = |_p: &Path| Err(io::Error::from_raw_os_error(1231));
        let fail_denied = |_p: &Path| Err(io::Error::from_raw_os_error(5));

        for protected_root in redirected_roots {
            let net_err = check_against_with(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [protected_root.clone()].into_iter(),
                &fail_net,
            )
            .unwrap_err();
            assert_eq!(net_err.kind(), io::ErrorKind::NetworkUnreachable);
            assert_eq!(net_err.raw_os_error(), Some(1231), "{protected_root:?}");

            let missing_err = check_against_with(
                missing_loc.original,
                &missing_loc.real,
                missing_base,
                missing_loc.handle.as_ref(),
                [protected_root.clone()].into_iter(),
                &fail_net,
            )
            .unwrap_err();
            assert_eq!(missing_err.kind(), io::ErrorKind::NetworkUnreachable);
            assert_eq!(missing_err.raw_os_error(), Some(1231), "{protected_root:?}");

            let denied_err = check_against_with(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [protected_root.clone()].into_iter(),
                &fail_denied,
            )
            .unwrap_err();
            assert_eq!(denied_err.kind(), io::ErrorKind::PermissionDenied);
            assert_eq!(denied_err.raw_os_error(), Some(5), "{protected_root:?}");
        }

        // Real OS ACL denial on a local root fails closed through check_against_inner.
        let locked_dir = root.join("locked_root");
        let locked_child = locked_dir.join("cred");
        fs::create_dir(&locked_dir)?;
        fs::write(&locked_child, b"secret")?;
        let acl_guard = AclGuard(locked_dir.clone(), locked_child.clone());
        let status = std::process::Command::new("icacls")
            .arg(&locked_dir)
            .args(["/deny", "*S-1-1-0:(OI)(CI)(F)"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()?;
        assert!(status.success(), "icacls deny failed: {status}");
        let real_err = check_against_inner(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [locked_child].into_iter(),
        )
        .unwrap_err();
        assert_eq!(real_err.kind(), io::ErrorKind::PermissionDenied);
        drop(acl_guard);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_fail_closed_net_errors_ancestors_and_admit_code_five() -> io::Result<()> {
        use std::os::windows::process::CommandExt as _;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        struct AclGuard(PathBuf);
        impl Drop for AclGuard {
            fn drop(&mut self) {
                let _ = std::process::Command::new("icacls")
                    .arg(&self.0)
                    .args(["/remove:d", "*S-1-1-0"])
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .creation_flags(CREATE_NO_WINDOW)
                    .status();
            }
        }

        // Row 1: ERROR_BAD_NETPATH (53) and ERROR_BAD_NET_NAME (67) are not absent and fail closed.
        for code in [53, 67] {
            let err = io::Error::from_raw_os_error(code);
            assert_eq!(err.kind(), io::ErrorKind::NotFound);
            assert!(!absent(&err), "code {code} must not be treated as absent");
        }

        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let sub = root.join("sub");
        fs::create_dir(&sub)?;
        let cand = sub.join("note.txt");
        fs::write(&cand, b"hello")?;
        let loc = SourceLocation::resolve(&cand)?;
        let missing_cand = sub.join("missing.txt");
        let missing_loc = SourceLocation::resolve(&missing_cand)?;
        let missing_base = missing_loc.missing.as_ref().map(|(b, _)| b.as_path());

        let unc_root = PathBuf::from(r"\\fileserver.example\profiles\alice\AppData\Roaming\gcloud");
        for code in [53, 67] {
            let ops = PolicyOps {
                env_var: &|_| None,
                canonicalize: &|_| Err(io::Error::from_raw_os_error(code)),
                plainly_absent: &|p| Ok(Some(p.to_path_buf())),
                ..PolicyOps::system()
            };
            let err = check_against_with_ops(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [unc_root.clone()].into_iter(),
                &ops,
            )
            .unwrap_err();
            assert_eq!(err.raw_os_error(), Some(code));
        }

        // Row 2: NotFound without plainly_absent fails closed even for disjoint lexical prefixes,
        // and post-canonicalize open/identity failures keep raw OS code 5 intact.
        let disjoint_root = PathBuf::from(r"D:\other_volume\protected");
        let ops_not_plainly_absent = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|_| Err(io::Error::from_raw_os_error(2)),
            plainly_absent: &|_| Ok(None),
            ..PolicyOps::system()
        };
        assert_eq!(
            check_against_with_ops(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [disjoint_root.clone()].into_iter(),
                &ops_not_plainly_absent,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );
        let ops_post_canon_err = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| Ok(p.to_path_buf()),
            plainly_absent: &|_| Ok(None),
            lookup_entry: &|p| {
                if p == disjoint_root {
                    Err(io::Error::from_raw_os_error(5))
                } else {
                    windows_lookup_entry(p)
                }
            },
            ..PolicyOps::system()
        };
        let post_canon_err = check_against_with_ops(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [disjoint_root.clone()].into_iter(),
            &ops_post_canon_err,
        )
        .unwrap_err();
        assert_eq!(post_canon_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(post_canon_err.raw_os_error(), Some(5));

        // Row 3: Share-alias directory containment via ancestor StableFileId matches existing and
        // missing candidates, allows distinct IDs, and fails closed when an ancestor ID fails.
        let (sub_is_dir, sub_id) = windows_lookup_entry(&sub)?;
        assert!(sub_is_dir);
        let share_alias = PathBuf::from(r"\\localhost\share\alias_sub");
        let ops_share_match = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| Ok(p.to_path_buf()),
            plainly_absent: &|_| Ok(None),
            lookup_entry: &|p| {
                if p == share_alias {
                    Ok((true, sub_id))
                } else {
                    windows_lookup_entry(p)
                }
            },
            ..PolicyOps::system()
        };
        assert_eq!(
            check_against_with_ops(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [share_alias.clone()].into_iter(),
                &ops_share_match,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            check_against_with_ops(
                missing_loc.original,
                &missing_loc.real,
                missing_base,
                missing_loc.handle.as_ref(),
                [share_alias.clone()].into_iter(),
                &ops_share_match,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );
        let ops_distinct_dir = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| Ok(p.to_path_buf()),
            plainly_absent: &|_| Ok(None),
            lookup_entry: &|p| {
                if p == share_alias {
                    Ok((true, (0, u128::MAX)))
                } else {
                    windows_lookup_entry(p)
                }
            },
            ..PolicyOps::system()
        };
        check_against_with_ops(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [share_alias.clone()].into_iter(),
            &ops_distinct_dir,
        )?;
        let ops_ancestor_err = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| Ok(p.to_path_buf()),
            plainly_absent: &|_| Ok(None),
            lookup_entry: &|p| {
                if p == share_alias {
                    Ok((true, (0, u128::MAX)))
                } else {
                    windows_lookup_entry(p)
                }
            },
            lookup_ancestors: &|_, _| Err(io::Error::from_raw_os_error(5)),
            ..PolicyOps::system()
        };
        assert_eq!(
            check_against_with_ops(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [share_alias.clone()].into_iter(),
                &ops_ancestor_err,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );

        // Row 4: admit_attachment propagates native Win32 code 5 from isolated source_policy_with.
        let home_dir = tempfile::tempdir()?;
        let home = home_dir.path().canonicalize()?;
        let fleet = home.join("fleet");
        fs::create_dir(&fleet)?;
        let sid = crate::SessionId::new();
        let locked_ssh = home.join(".ssh");
        fs::create_dir(&locked_ssh)?;
        let locked_key = locked_ssh.join("id_ed25519");
        fs::write(&locked_key, b"secret")?;
        let acl_guard = AclGuard(locked_ssh.clone());
        let status = std::process::Command::new("icacls")
            .arg(&locked_ssh)
            .args(["/deny", "*S-1-1-0:(OI)(CI)(F)"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()?;
        assert!(status.success(), "icacls deny failed: {status}");
        let isolated_ops = PolicyOps {
            env_var: &|_| None,
            ..PolicyOps::system()
        };
        let real_admit_err = SourceLocation::resolve(&cand)?
            .admit_attachment_in(&fleet, &home, sid, &isolated_ops)
            .unwrap_err();
        assert_eq!(real_admit_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(real_admit_err.raw_os_error(), Some(5), "{real_admit_err:?}");
        drop(acl_guard);

        let injected_ops = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|_| Err(io::Error::from_raw_os_error(5)),
            ..PolicyOps::system()
        };
        let inj_err = SourceLocation::resolve(&cand)?
            .admit_attachment_in(&fleet, &home, sid, &injected_ops)
            .unwrap_err();
        assert_eq!(inj_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(inj_err.raw_os_error(), Some(5), "{inj_err:?}");

        // Row 5: trailing separator on an existing unprotected file returns NotADirectory after
        // source policy, while a child path below that file resolves as missing_location_windows.
        let trailing_verb = PathBuf::from(format!(r"{}\", cand.display()));
        let trailing_plain = PathBuf::from(format!(
            r"{}\",
            crate::win_fs::strip_verbatim(&cand.to_string_lossy())
        ));
        for p in [&trailing_verb, &trailing_plain] {
            assert_eq!(
                SourceLocation::resolve(p)?
                    .admit_attachment_in(&fleet, &home, sid, &isolated_ops)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::NotADirectory,
                "{p:?}"
            );
        }
        let child_below_file = cand.join("child.txt");
        let child_loc = SourceLocation::resolve(&child_below_file)?;
        assert!(child_loc.missing.is_some());
        source_policy_with(&child_loc, &fleet, &home, None, None, &isolated_ops)?;
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_bind_supports_traverse_only_acls_and_case_diff() -> io::Result<()> {
        use std::os::windows::process::CommandExt as _;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        struct MultiAclGuard(Vec<PathBuf>);
        impl Drop for MultiAclGuard {
            fn drop(&mut self) {
                for p in self.0.iter().rev() {
                    let _ = std::process::Command::new("icacls")
                        .arg(p)
                        .args(["/remove:d", "*S-1-1-0"])
                        .stdin(std::process::Stdio::null())
                        .stdout(std::process::Stdio::null())
                        .stderr(std::process::Stdio::null())
                        .creation_flags(CREATE_NO_WINDOW)
                        .status();
                }
            }
        }

        // Traverse-only ACLs (deny RD=FILE_LIST_DIRECTORY and RC=READ_CONTROL) on home,
        // attachments, and session dir allow PreparedAttachment::bind, verified_size, and prefix.
        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let home = base.join("traverse_home");
        let sid = crate::SessionId::new();
        let att_dir = home.join("Attachments");
        let sdir = att_dir.join(sid.to_string());
        fs::create_dir_all(&sdir)?;
        let stored = sdir.join("note.txt");
        fs::write(&stored, b"hello")?;

        let guard = MultiAclGuard(vec![home.clone(), att_dir.clone(), sdir.clone()]);
        for d in [&sdir, &att_dir, &home] {
            let status = std::process::Command::new("icacls")
                .arg(d)
                .args(["/deny", "*S-1-1-0:(RD,RC)"])
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .creation_flags(CREATE_NO_WINDOW)
                .status()?;
            assert!(status.success(), "icacls deny failed on {d:?}: {status}");
        }
        // Listing open fails with native code 5 while traverse-only bind succeeds (also covering
        // differently-cased `Attachments` on disk).
        assert_eq!(
            crate::win_fs::open_dir_walk_pinned_no_follow(&home)
                .unwrap_err()
                .raw_os_error(),
            Some(5)
        );
        let copy = PreparedAttachment::bind(&home, sid, &stored, fs::File::open(&stored)?)?;
        assert_eq!(copy.verified_size()?, 5);
        assert_eq!(copy.prefix(5)?, (5, b"hello".to_vec()));
        drop(copy);
        drop(guard);
        Ok(())
    }

    #[cfg(windows)]
    fn distinct_short_alias(short_path: &Path, long_path: &Path) -> Option<PathBuf> {
        if short_path.as_os_str().is_empty() || crate::win_fs::path_eq_ci(short_path, long_path) {
            return None;
        }
        if short_path
            .file_name()
            .zip(long_path.file_name())
            .is_some_and(|(s, l)| crate::win_fs::path_eq_ci(Path::new(s), Path::new(l)))
        {
            return None;
        }
        Some(short_path.to_path_buf())
    }

    #[cfg(windows)]
    #[test]
    fn windows_distinct_short_alias_detects_missing_and_present_8_3_names() {
        let long = Path::new(r"C:\Temp\long_attachment_home_directory");
        assert_eq!(
            distinct_short_alias(Path::new(r"C:\Temp\LONG_A~1"), long),
            Some(PathBuf::from(r"C:\Temp\LONG_A~1"))
        );
        assert_eq!(distinct_short_alias(long, long), None);
        assert_eq!(
            distinct_short_alias(Path::new(r"C:\Temp\LONG_ATTACHMENT_HOME_DIRECTORY"), long),
            None
        );
        assert_eq!(
            distinct_short_alias(
                Path::new(r"C:\ADMINI~1\long_attachment_home_directory"),
                Path::new(r"C:\Administrator\long_attachment_home_directory")
            ),
            None
        );
        assert_eq!(distinct_short_alias(Path::new(""), long), None);
    }

    #[cfg(windows)]
    #[test]
    fn windows_bind_supports_8_3_short_alias() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let sid = crate::SessionId::new();
        let long_parent = base.join("long_attachment_home_directory");
        let long_att = long_parent.join("Attachments");
        let long_sdir = long_att.join(sid.to_string());
        fs::create_dir_all(&long_sdir)?;
        let long_stored = long_sdir.join("note.txt");
        fs::write(&long_stored, b"short")?;
        let plain_long = strip_verbatim_os(&long_parent);
        let raw_short = short_path_name_w(&plain_long)?;
        let Some(short_home) = distinct_short_alias(&raw_short, &plain_long) else {
            eprintln!(
                "skipping 8.3 short-name bind test: volume did not assign a distinct 8.3 alias for {}",
                plain_long.display()
            );
            return Ok(());
        };
        assert!(
            !crate::win_fs::path_eq_ci(&short_home, &plain_long),
            "short alias must differ from {}",
            plain_long.display()
        );
        assert_eq!(
            crate::win_fs::open_dir_walk_pinned_no_follow(&short_home)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        let copy_short_home = PreparedAttachment::bind(
            &short_home,
            sid,
            &long_stored,
            fs::File::open(&long_stored)?,
        )?;
        assert_eq!(copy_short_home.verified_size()?, 5);
        let short_stored = short_home
            .join("attachments")
            .join(sid.to_string())
            .join("note.txt");
        let copy_short_path = PreparedAttachment::bind(
            &short_home,
            sid,
            &short_stored,
            fs::File::open(&long_stored)?,
        )?;
        assert_eq!(copy_short_path.verified_size()?, 5);
        assert_eq!(copy_short_path.prefix(5)?, (5, b"short".to_vec()));
        Ok(())
    }

    #[cfg(windows)]
    fn strip_verbatim_os(path: &Path) -> PathBuf {
        use std::ffi::OsString;
        use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};
        const VERBATIM_PREFIX: [u16; 4] = [b'\\' as u16, b'\\' as u16, b'?' as u16, b'\\' as u16];
        let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
        let trimmed = wide.strip_prefix(&VERBATIM_PREFIX).unwrap_or(&wide);
        PathBuf::from(OsString::from_wide(trimmed))
    }

    #[cfg(windows)]
    #[expect(
        unsafe_code,
        reason = "test-only Win32 GetShortPathNameW query for 8.3 alias coverage"
    )]
    fn short_path_name_w(path: &Path) -> io::Result<PathBuf> {
        use std::ffi::OsString;
        use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetShortPathNameW(
                lpsz_long_path: *const u16,
                lpsz_short_path: *mut u16,
                cch_buffer: u32,
            ) -> u32;
        }

        let wide: Vec<u16> = path
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        // SAFETY: `wide` is NUL-terminated UTF-16; null output buffer with length 0 queries size.
        let needed = unsafe { GetShortPathNameW(wide.as_ptr(), std::ptr::null_mut(), 0) };
        if needed == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut buf = vec![0u16; usize::try_from(needed).map_err(io::Error::other)?];
        // SAFETY: `wide` is NUL-terminated UTF-16 and `buf` has capacity `needed` u16 elements.
        let written = unsafe { GetShortPathNameW(wide.as_ptr(), buf.as_mut_ptr(), needed) };
        if written == 0 || written >= needed {
            return Err(io::Error::last_os_error());
        }
        let len = usize::try_from(written).map_err(io::Error::other)?;
        Ok(PathBuf::from(OsString::from_wide(&buf[..len])))
    }

    #[cfg(windows)]
    #[test]
    fn windows_working_junction_absent_root_allows_unrelated_and_dangling_denies() -> io::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let home = base.join("home");
        let fleet = home.join("fleet");
        let work = base.join("work");
        let real_cargo = base.join("real_cargo");
        let cargo_link = base.join("cargo_link");
        fs::create_dir_all(&fleet)?;
        fs::create_dir_all(&work)?;
        fs::create_dir_all(&real_cargo)?;
        crate::win_fs::tests::create_ntfs_junction(&cargo_link, &real_cargo)?;

        let unrelated = work.join("note.txt");
        fs::write(&unrelated, b"ok")?;
        let unrelated_missing = work.join("missing.txt");
        let target_cred_missing = real_cargo.join("credentials.toml");
        let sid = crate::SessionId::new();

        let working_cargo_ops = PolicyOps {
            env_var: &|name| (name == "CARGO_HOME").then(|| cargo_link.as_os_str().to_owned()),
            ..PolicyOps::system()
        };
        let admitted = SourceLocation::resolve(&unrelated)?.admit_attachment_in(
            &fleet,
            &home,
            sid,
            &working_cargo_ops,
        )?;
        assert_eq!(admitted.path(), unrelated);

        let missing_loc = SourceLocation::resolve(&unrelated_missing)?;
        source_policy_with(&missing_loc, &fleet, &home, None, None, &working_cargo_ops)?;

        let cred_missing_loc = SourceLocation::resolve(&target_cred_missing)?;
        assert_eq!(
            source_policy_with(
                &cred_missing_loc,
                &fleet,
                &home,
                None,
                None,
                &working_cargo_ops,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );

        let dangling_target = base.join("absent_target");
        fs::create_dir(&dangling_target)?;
        let dangling_cargo = base.join("dangling_cargo");
        crate::win_fs::tests::create_ntfs_junction(&dangling_cargo, &dangling_target)?;
        let dangling_leaf = real_cargo.join("credentials.toml");
        crate::win_fs::tests::create_ntfs_junction(&dangling_leaf, &dangling_target)?;
        fs::remove_dir(&dangling_target)?;

        let dangling_ops = PolicyOps {
            env_var: &|name| (name == "CARGO_HOME").then(|| dangling_cargo.as_os_str().to_owned()),
            ..PolicyOps::system()
        };
        assert_eq!(
            SourceLocation::resolve(&unrelated)?
                .admit_attachment_in(&fleet, &home, sid, &dangling_ops)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );

        assert_eq!(
            SourceLocation::resolve(&unrelated)?
                .admit_attachment_in(&fleet, &home, sid, &working_cargo_ops)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_ancestor_containment_uses_single_pinned_walk() -> io::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let mut cur = base.clone();
        let mut mid = base.clone();
        for idx in 1..=12 {
            cur = cur.join(format!("d{idx:02}"));
            fs::create_dir(&cur)?;
            if idx == 6 {
                mid = cur.clone();
            }
        }
        let deep_file = cur.join("note.txt");
        fs::write(&deep_file, b"deep")?;
        let loc = SourceLocation::resolve(&deep_file)?;
        let depth = loc.real.ancestors().count();
        assert!(depth >= 14, "expected deep path, got depth {depth}");

        let (ancestry, opens_with_handle) =
            windows_lookup_ancestors_counted(&loc.real, loc.handle.as_ref())?;
        assert!(ancestry.complete_local_volume);
        assert_eq!(ancestry.ids.len(), depth);
        assert_eq!(opens_with_handle, depth - 1);
        let (ancestry_no_handle, opens_without_handle) =
            windows_lookup_ancestors_counted(&loc.real, None)?;
        assert_eq!(ancestry_no_handle, ancestry);
        assert_eq!(opens_without_handle, depth);
        let (mid_is_dir, mid_id) = windows_lookup_entry(&mid)?;
        assert!(mid_is_dir);
        assert!(ancestry.ids.contains(&mid_id));

        let alias_a = PathBuf::from(r"\\localhost\share\alias_a");
        let alias_b = PathBuf::from(r"\\localhost\share\alias_b");
        let alias_mid = PathBuf::from(r"\\localhost\share\alias_mid");
        let entry_calls = AtomicUsize::new(0);
        let anc_calls = AtomicUsize::new(0);
        let ops_allow = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| Ok(p.to_path_buf()),
            plainly_absent: &|_| Ok(None),
            lookup_entry: &|p| {
                entry_calls.fetch_add(1, Ordering::AcqRel);
                if p == alias_a {
                    Ok((true, (0, u128::MAX - 1)))
                } else if p == alias_b {
                    Ok((true, (0, u128::MAX - 2)))
                } else {
                    windows_lookup_entry(p)
                }
            },
            lookup_ancestors: &|anchor, handle| {
                anc_calls.fetch_add(1, Ordering::AcqRel);
                windows_lookup_ancestors_checked(anchor, handle, &|| Ok(()))
            },
            ..PolicyOps::system()
        };
        check_against_with_ops(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [alias_a.clone(), alias_b.clone()].into_iter(),
            &ops_allow,
        )?;
        assert_eq!(anc_calls.load(Ordering::Acquire), 1);
        assert_eq!(entry_calls.load(Ordering::Acquire), 2);

        let ops_match = PolicyOps {
            lookup_entry: &|p| {
                if p == alias_mid {
                    Ok((true, mid_id))
                } else {
                    Ok((true, (0, u128::MAX - 1)))
                }
            },
            ..ops_allow
        };
        assert_eq!(
            check_against_with_ops(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [alias_a.clone(), alias_mid.clone()].into_iter(),
                &ops_match,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );

        let ops_unavailable = PolicyOps {
            lookup_ancestors: &|_, _| Err(io::Error::from_raw_os_error(5)),
            ..ops_match
        };
        assert_eq!(
            check_against_with_ops(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [alias_mid.clone()].into_iter(),
                &ops_unavailable,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_trailing_separator_protected_files_fail_closed_without_oracle() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let home = base.join("home");
        let fleet = home.join("fleet");
        let ssh = home.join(".ssh");
        let cargo = base.join("cargo");
        let work = base.join("work");
        fs::create_dir_all(&fleet)?;
        fs::create_dir_all(&ssh)?;
        fs::create_dir_all(&cargo)?;
        fs::create_dir_all(&work)?;

        let existing_ssh = ssh.join("id_ed25519");
        fs::write(&existing_ssh, b"secret")?;
        let absent_ssh = ssh.join("missing_key");
        let existing_cargo_cred = cargo.join("credentials.toml");
        fs::write(&existing_cargo_cred, b"token")?;
        let plain_file = work.join("note.txt");
        fs::write(&plain_file, b"hello")?;

        let sid = crate::SessionId::new();
        let ops = PolicyOps {
            env_var: &|name| (name == "CARGO_HOME").then(|| cargo.as_os_str().to_owned()),
            ..PolicyOps::system()
        };

        for protected_target in [&existing_ssh, &absent_ssh, &existing_cargo_cred] {
            let trailing = PathBuf::from(format!(r"{}\", protected_target.display()));
            let err = SourceLocation::resolve(&trailing)?
                .admit_attachment_in(&fleet, &home, sid, &ops)
                .unwrap_err();
            assert_eq!(
                err.kind(),
                io::ErrorKind::PermissionDenied,
                "expected PermissionDenied for {trailing:?}, got {err:?}"
            );
        }

        let plain_trailing = PathBuf::from(format!(r"{}\", plain_file.display()));
        let plain_err = SourceLocation::resolve(&plain_trailing)?
            .admit_attachment_in(&fleet, &home, sid, &ops)
            .unwrap_err();
        assert_eq!(plain_err.kind(), io::ErrorKind::NotADirectory);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_post_canonicalize_root_error_keeps_raw_os_code_5() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let work = base.join("work");
        fs::create_dir_all(&work)?;
        let note = work.join("note.txt");
        fs::write(&note, b"ok")?;
        let loc = SourceLocation::resolve(&note)?;
        let root = base.join("locked_root");

        let ops_access_denied = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| Ok(p.to_path_buf()),
            plainly_absent: &|_| Ok(None),
            lookup_entry: &|p| {
                if p == root {
                    Err(io::Error::from_raw_os_error(5))
                } else {
                    windows_lookup_entry(p)
                }
            },
            ..PolicyOps::system()
        };
        let err = check_against_with_ops(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [root.clone()].into_iter(),
            &ops_access_denied,
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(err.raw_os_error(), Some(5));

        let ops_not_found_unverified = PolicyOps {
            lookup_entry: &|p| {
                if p == root {
                    Err(io::Error::from_raw_os_error(2))
                } else {
                    windows_lookup_entry(p)
                }
            },
            ..ops_access_denied
        };
        let err_nf = check_against_with_ops(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [root.clone()].into_iter(),
            &ops_not_found_unverified,
        )
        .unwrap_err();
        assert_eq!(err_nf.kind(), io::ErrorKind::PermissionDenied);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_protected_root_below_regular_file_allows_unrelated_and_refuses_direct_file()
    -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let home = base.join("home");
        let fleet = home.join("fleet");
        let work = base.join("work");
        fs::create_dir_all(&fleet)?;
        fs::create_dir_all(&work)?;

        // Existing regular file at home\.ssh also configured as CARGO_HOME so protected roots
        // CARGO_HOME\credentials and CARGO_HOME\credentials.toml descend through a regular file.
        let regular_blocker = home.join(".ssh");
        fs::write(&regular_blocker, b"plain-file")?;
        let unrelated = work.join("note.txt");
        fs::write(&unrelated, b"ok")?;
        let sid = crate::SessionId::new();

        let ops = PolicyOps {
            env_var: &|name| (name == "CARGO_HOME").then(|| regular_blocker.as_os_str().to_owned()),
            ..PolicyOps::system()
        };

        let admitted =
            SourceLocation::resolve(&unrelated)?.admit_attachment_in(&fleet, &home, sid, &ops)?;
        assert_eq!(admitted.path(), unrelated);

        let direct_err = SourceLocation::resolve(&regular_blocker)?
            .admit_attachment_in(&fleet, &home, sid, &ops)
            .unwrap_err();
        assert_eq!(direct_err.kind(), io::ErrorKind::PermissionDenied);

        let missing_below_blocker = regular_blocker.join("credentials.toml");
        let missing_loc = SourceLocation::resolve(&missing_below_blocker)?;
        let missing_err =
            source_policy_with(&missing_loc, &fleet, &home, None, None, &ops).unwrap_err();
        assert_eq!(missing_err.kind(), io::ErrorKind::PermissionDenied);

        // Dangling junction as CARGO_HOME still fails closed for unrelated attachments.
        let gone_target = base.join("gone_target");
        fs::create_dir(&gone_target)?;
        let dangling_cargo = base.join("dangling_cargo");
        crate::win_fs::tests::create_ntfs_junction(&dangling_cargo, &gone_target)?;
        fs::remove_dir(&gone_target)?;
        let dangling_ops = PolicyOps {
            env_var: &|name| (name == "CARGO_HOME").then(|| dangling_cargo.as_os_str().to_owned()),
            ..PolicyOps::system()
        };
        let dangling_err = SourceLocation::resolve(&unrelated)?
            .admit_attachment_in(&fleet, &home, sid, &dangling_ops)
            .unwrap_err();
        assert_eq!(dangling_err.kind(), io::ErrorKind::PermissionDenied);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_absent_protected_root_resolves_once_per_root() -> io::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let work = base.join("work");
        fs::create_dir_all(&work)?;
        let absent_root = base.join("absent_store").join("credentials.toml");
        let missing_cand = work.join("missing.txt");
        let missing_loc = SourceLocation::resolve(&missing_cand)?;
        let missing_base = missing_loc.missing.as_ref().map(|(b, _)| b.as_path());
        assert!(missing_base.is_some());

        let absent_calls = AtomicUsize::new(0);
        let ops = PolicyOps {
            plainly_absent: &|p| {
                absent_calls.fetch_add(1, Ordering::AcqRel);
                windows_plainly_absent_probe_step(p, &|| Ok(()))
            },
            ..PolicyOps::system()
        };
        check_against_with_ops(
            missing_loc.original,
            &missing_loc.real,
            missing_base,
            missing_loc.handle.as_ref(),
            [absent_root.clone()].into_iter(),
            &ops,
        )?;
        assert_eq!(absent_calls.load(Ordering::Acquire), 1);

        // Missing candidate matching a junction-aliased absent protected root is denied in one resolution.
        let alias_dir = base.join("alias_base");
        crate::win_fs::tests::create_ntfs_junction(&alias_dir, &base)?;
        absent_calls.store(0, Ordering::Release);
        let target_loc = SourceLocation::resolve(&absent_root)?;
        let target_base = target_loc.missing.as_ref().map(|(b, _)| b.as_path());
        let err = check_against_with_ops(
            target_loc.original,
            &target_loc.real,
            target_base,
            target_loc.handle.as_ref(),
            [alias_dir.join("absent_store")].into_iter(),
            &ops,
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(absent_calls.load(Ordering::Acquire), 1);
        Ok(())
    }

    #[test]
    fn attachment_policy_error_mapping_hides_details_off_windows() {
        assert!(map_attachment_policy_error(Ok(()), false).is_ok());
        assert!(map_attachment_policy_error(Ok(()), true).is_ok());

        let hidden =
            map_attachment_policy_error(Err(io::Error::other("internal-store-detail")), false)
                .unwrap_err();
        assert_eq!(hidden.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(hidden.to_string(), protected().to_string());
        assert!(hidden.raw_os_error().is_none());

        let native =
            map_attachment_policy_error(Err(io::Error::from_raw_os_error(5)), true).unwrap_err();
        assert_eq!(native.raw_os_error(), Some(5));
    }

    #[cfg(not(windows))]
    #[test]
    fn non_windows_admit_attachment_hides_policy_error_details() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let fleet_home = dir.path().join("fleet");
        let home = dir.path().join("home");
        let file = dir.path().join("note.txt");
        fs::create_dir_all(&fleet_home)?;
        fs::create_dir_all(&home)?;
        fs::write(&file, b"ok")?;

        let fail_canon = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|_| Err(io::Error::other("internal-store-detail")),
        };
        let Err(err) = SourceLocation::resolve(&file)?.admit_attachment_in(
            &fleet_home,
            &home,
            crate::SessionId::new(),
            &fail_canon,
        ) else {
            panic!("expected policy refusal");
        };
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(err.to_string(), protected().to_string());

        let rel_env = PolicyOps {
            env_var: &|name| {
                (name == "CODEX_HOME").then(|| std::ffi::OsString::from("relative/store"))
            },
            canonicalize: &|p| fs::canonicalize(p),
        };
        let Err(err) = SourceLocation::resolve(&file)?.admit_attachment_in(
            &fleet_home,
            &home,
            crate::SessionId::new(),
            &rel_env,
        ) else {
            panic!("expected policy refusal");
        };
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(err.to_string(), protected().to_string());
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_share_export_below_protected_root_is_refused() -> io::Result<()> {
        assert!(!is_unc_path(Path::new(r"C:\work\note.txt")));
        assert!(!is_unc_path(Path::new(r"\\?\C:\work\note.txt")));
        assert!(is_unc_path(Path::new(r"\\localhost\subshare\note.txt")));
        assert!(is_unc_path(Path::new(
            r"\\?\UNC\localhost\subshare\note.txt"
        )));
        assert!(is_unc_path(Path::new(
            r"\\.\UNC\localhost\subshare\note.txt"
        )));
        assert!(is_local_drive_root_path(Path::new(r"C:\")));
        assert!(is_local_drive_root_path(Path::new(r"\\?\C:\")));
        assert!(!is_local_drive_root_path(Path::new(r"\\?\C:\sub")));
        assert!(!is_local_drive_root_path(Path::new(
            r"\\?\UNC\localhost\subshare\"
        )));

        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let home = base.join("home");
        let ssh = home.join(".ssh");
        let ssh_sub = ssh.join("sub");
        let work = base.join("work");
        fs::create_dir_all(&ssh_sub)?;
        fs::create_dir_all(&work)?;

        let nested_key = ssh_sub.join("id_ed25519");
        let local_note = work.join("note.txt");
        fs::write(&nested_key, b"payload")?;
        fs::write(&local_note, b"ok")?;

        let (sub_is_dir, sub_id) = windows_lookup_entry(&ssh_sub)?;
        let (key_is_dir, key_id) = windows_lookup_entry(&nested_key)?;
        assert!(sub_is_dir && !key_is_dir);

        // Candidate reached through a share rooted at home\.ssh\sub omits home\.ssh from its
        // visible ancestor chain and must be refused for both existing and missing targets.
        let share_existing = PathBuf::from(r"\\?\UNC\localhost\subshare\id_ed25519");
        let share_root = PathBuf::from(r"\\?\UNC\localhost\subshare");
        let share_missing = share_root.join("missing.txt");
        let ops_share_below = PolicyOps {
            env_var: &|_| None,
            lookup_ancestors: &|_, _| {
                Ok(CandidateAncestry {
                    ids: vec![sub_id, key_id],
                    complete_local_volume: false,
                })
            },
            ..PolicyOps::system()
        };
        assert_eq!(
            check_against_with_ops(
                &share_existing,
                &share_existing,
                None,
                None,
                [ssh.clone()].into_iter(),
                &ops_share_below,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            check_against_with_ops(
                &share_missing,
                &share_missing,
                Some(&share_root),
                None,
                [ssh.clone()].into_iter(),
                &ops_share_below,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );

        // Mapped remote drive without verified local-volume root ancestry is also refused.
        let mapped_cand = PathBuf::from(r"Z:\sub\note.txt");
        assert_eq!(
            check_against_with_ops(
                &mapped_cand,
                &mapped_cand,
                None,
                None,
                [ssh.clone()].into_iter(),
                &ops_share_below,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );

        // Unopenable or empty share-root ancestry fails closed.
        let ops_share_err = PolicyOps {
            env_var: &|_| None,
            lookup_ancestors: &|_, _| Err(io::Error::from_raw_os_error(5)),
            ..PolicyOps::system()
        };
        assert_eq!(
            check_against_with_ops(
                &share_existing,
                &share_existing,
                None,
                None,
                [ssh.clone()].into_iter(),
                &ops_share_err,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );
        let ops_share_empty = PolicyOps {
            env_var: &|_| None,
            lookup_ancestors: &|_, _| {
                Ok(CandidateAncestry {
                    ids: Vec::new(),
                    complete_local_volume: false,
                })
            },
            ..PolicyOps::system()
        };
        assert_eq!(
            check_against_with_ops(
                &share_existing,
                &share_existing,
                None,
                None,
                [ssh.clone()].into_iter(),
                &ops_share_empty,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );

        // Verified local files outside protected roots remain allowed (including against remote
        // redirected protected roots with distinct IDs), while local files inside are refused.
        let local_loc = SourceLocation::resolve(&local_note)?;
        let remote_protected =
            PathBuf::from(r"\\fileserver.example\users\alice\AppData\Roaming\Microsoft\Protect");
        let ops_remote_root = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| {
                if p == remote_protected {
                    Ok(p.to_path_buf())
                } else {
                    windows_canonicalize_probe(p)
                }
            },
            lookup_entry: &|p| {
                if p == remote_protected {
                    Ok((true, (99, 999)))
                } else {
                    windows_lookup_entry_probe(p)
                }
            },
            ..PolicyOps::system()
        };
        check_against_with_ops(
            local_loc.original,
            &local_loc.real,
            None,
            local_loc.handle.as_ref(),
            [ssh.clone(), remote_protected.clone()].into_iter(),
            &ops_remote_root,
        )?;

        let inside_loc = SourceLocation::resolve(&nested_key)?;
        assert_eq!(
            check_against_inner(
                inside_loc.original,
                &inside_loc.real,
                None,
                inside_loc.handle.as_ref(),
                [ssh].into_iter(),
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_probe_timeout_returns_path_free_retryable_refusal_and_shares_budget()
    -> io::Result<()> {
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let work = base.join("work");
        fs::create_dir_all(&work)?;
        let note = work.join("note.txt");
        fs::write(&note, b"ok")?;
        let loc = SourceLocation::resolve(&note)?;

        let remote_root =
            PathBuf::from(r"\\fileserver.example\profiles\alice\AppData\Roaming\Microsoft\Protect");
        let assert_path_free_timeout = |err: &io::Error| {
            assert_eq!(err.kind(), io::ErrorKind::TimedOut, "{err:?}");
            let msg = err.to_string();
            assert_eq!(msg, "attachment path check timed out");
            for forbidden in ["fileserver", "alice", "Protect", "note.txt", "work"] {
                assert!(!msg.contains(forbidden), "unexpected token in {msg}");
            }
        };

        // Already-expired budget stops before invoking any root probe.
        let calls = AtomicUsize::new(0);
        let ops_zero = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| {
                calls.fetch_add(1, Ordering::AcqRel);
                Ok(p.to_path_buf())
            },
            probe_timeout: Duration::ZERO,
            ..PolicyOps::system()
        };
        let zero_err = check_against_with_ops(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [remote_root.clone()].into_iter(),
            &ops_zero,
        )
        .unwrap_err();
        assert_path_free_timeout(&zero_err);
        assert_eq!(calls.load(Ordering::Acquire), 0);

        // Underlying TimedOut messages containing paths are normalized to a path-free refusal.
        let ops_canon_timeout = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| {
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("probe timed out on {}", p.display()),
                ))
            },
            ..PolicyOps::system()
        };
        let canon_err = check_against_with_ops(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [remote_root.clone()].into_iter(),
            &ops_canon_timeout,
        )
        .unwrap_err();
        assert_path_free_timeout(&canon_err);

        // Timeout in plainly_absent, lookup_entry, and lookup_ancestors propagates as TimedOut.
        let ops_absent_timeout = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|_| Err(io::Error::from_raw_os_error(2)),
            plainly_absent: &|p| {
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("absent probe on {}", p.display()),
                ))
            },
            ..PolicyOps::system()
        };
        assert_path_free_timeout(
            &check_against_with_ops(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [remote_root.clone()].into_iter(),
                &ops_absent_timeout,
            )
            .unwrap_err(),
        );

        let ops_entry_timeout = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| Ok(p.to_path_buf()),
            lookup_entry: &|p| {
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("entry probe on {}", p.display()),
                ))
            },
            ..PolicyOps::system()
        };
        assert_path_free_timeout(
            &check_against_with_ops(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [remote_root.clone()].into_iter(),
                &ops_entry_timeout,
            )
            .unwrap_err(),
        );

        let ops_anc_timeout = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| Ok(p.to_path_buf()),
            lookup_entry: &|_| Ok((true, (7, 700))),
            lookup_ancestors: &|p, _| {
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("ancestor probe on {}", p.display()),
                ))
            },
            ..PolicyOps::system()
        };
        assert_path_free_timeout(
            &check_against_with_ops(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [remote_root.clone()].into_iter(),
                &ops_anc_timeout,
            )
            .unwrap_err(),
        );

        // Multi-root check shares one deadline: roots after expiry are never probed.
        let fake_clock = Mutex::new(Instant::now());
        let advance = |delta: Duration| {
            let mut guard = fake_clock.lock().unwrap();
            *guard += delta;
        };
        let canon_calls = AtomicUsize::new(0);
        let multi_roots = [
            PathBuf::from(r"\\fileserver.example\profiles\alice\root1"),
            PathBuf::from(r"\\fileserver.example\profiles\alice\root2"),
            PathBuf::from(r"\\fileserver.example\profiles\alice\root3"),
            PathBuf::from(r"\\fileserver.example\profiles\alice\root4"),
            PathBuf::from(r"\\fileserver.example\profiles\alice\root5"),
        ];
        let ops_shared = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| {
                canon_calls.fetch_add(1, Ordering::AcqRel);
                advance(Duration::from_secs(1));
                Ok(p.to_path_buf())
            },
            lookup_entry: &|_| {
                advance(Duration::from_millis(500));
                Ok((true, (88, 888)))
            },
            clock: &|| *fake_clock.lock().unwrap(),
            probe_timeout: Duration::from_secs(2),
            ..PolicyOps::system()
        };
        let shared_err = check_against_with_ops(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            multi_roots.iter().cloned(),
            &ops_shared,
        )
        .unwrap_err();
        assert_path_free_timeout(&shared_err);
        assert_eq!(canon_calls.load(Ordering::Acquire), 2);

        // Duplicate identical roots are probed once per unique path.
        let dedup_calls = AtomicUsize::new(0);
        let ops_dedup = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| {
                dedup_calls.fetch_add(1, Ordering::AcqRel);
                Ok(p.to_path_buf())
            },
            lookup_entry: &|_| Ok((true, (88, 889))),
            ..PolicyOps::system()
        };
        check_against_with_ops(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [
                multi_roots[0].clone(),
                multi_roots[0].clone(),
                multi_roots[1].clone(),
                multi_roots[0].clone(),
            ]
            .into_iter(),
            &ops_dedup,
        )?;
        assert_eq!(dedup_calls.load(Ordering::Acquire), 2);

        // PermissionDenied stays fail-closed even when the clock crosses the deadline.
        let denied_clock = Mutex::new(Instant::now());
        let ops_denied = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|_| {
                *denied_clock.lock().unwrap() += Duration::from_secs(10);
                Err(io::Error::from_raw_os_error(5))
            },
            clock: &|| *denied_clock.lock().unwrap(),
            probe_timeout: Duration::from_secs(2),
            ..PolicyOps::system()
        };
        let denied_err = check_against_with_ops(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [remote_root].into_iter(),
            &ops_denied,
        )
        .unwrap_err();
        assert_eq!(denied_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(denied_err.raw_os_error(), Some(5));

        // Bounded probe runner proves the worker started before the caller times out.
        let start_t = Instant::now();
        let clock_t = Arc::new(Mutex::new(start_t));
        let clock_t_pool = Arc::clone(&clock_t);
        let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let armed_hook = Arc::clone(&armed);
        let (proceed_tx, proceed_rx) = std::sync::mpsc::channel::<()>();
        let proceed_rx = Mutex::new(proceed_rx);
        let timeout_pool = ProbePool::with_clock_and_before_recv(
            "test-probe-start",
            1,
            Box::new(move || *clock_t_pool.lock().unwrap()),
            Box::new(move || {
                if armed_hook.load(Ordering::Acquire) {
                    proceed_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(5))
                        .expect("test must release caller into recv wait");
                }
            }),
        );
        timeout_pool.run_with_timeout(Duration::from_secs(2), |_| Ok(()))?;
        armed.store(true, Ordering::Release);
        let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let (caller_tx, caller_rx) = std::sync::mpsc::channel::<io::Result<()>>();
        let saw_cancel = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw_cancel_job = Arc::clone(&saw_cancel);
        let pool_err = std::thread::scope(|scope| {
            let caller = scope.spawn(|| {
                let res = timeout_pool.run_with_timeout(Duration::from_secs(5), move |cancelled| {
                    let _ = started_tx.send(());
                    let _ = release_rx.recv();
                    saw_cancel_job.store(cancelled.load(Ordering::Acquire), Ordering::Release);
                    let _ = done_tx.send(());
                    Ok(())
                });
                let _ = caller_tx.send(res);
            });
            if let Err(wait_err) = started_rx.recv_timeout(Duration::from_secs(5)) {
                let _ = proceed_tx.send(());
                let _ = release_tx.send(());
                panic!("worker must enter probe closure before deadline expires: {wait_err}");
            }
            *clock_t.lock().unwrap() = start_t + Duration::from_millis(4_990);
            let _ = proceed_tx.send(());
            let err = match caller_rx.recv_timeout(Duration::from_secs(5)) {
                Ok(res) => res.unwrap_err(),
                Err(wait_err) => {
                    let _ = release_tx.send(());
                    panic!("caller did not time out after deadline advanced: {wait_err}");
                }
            };
            assert!(
                done_rx.try_recv().is_err(),
                "worker must still be blocked when caller times out"
            );
            let _ = release_tx.send(());
            done_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("worker must finish once released");
            assert!(
                saw_cancel.load(Ordering::Acquire),
                "worker must observe cancellation after caller timeout"
            );
            caller.join().unwrap();
            err
        });
        assert_path_free_timeout(&pool_err);

        // admit_attachment_in propagates path-free TimedOut from expired budget or timed-out root.
        let home = base.join("home");
        let fleet = home.join("fleet");
        fs::create_dir_all(&fleet)?;
        let sid = crate::SessionId::new();
        let admit_zero_err = SourceLocation::resolve(&note)?
            .admit_attachment_in(&fleet, &home, sid, &ops_zero)
            .unwrap_err();
        assert_path_free_timeout(&admit_zero_err);
        let admit_canon_err = SourceLocation::resolve(&note)?
            .admit_attachment_in(&fleet, &home, sid, &ops_canon_timeout)
            .unwrap_err();
        assert_path_free_timeout(&admit_canon_err);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_probe_pool_wakes_waiter_on_dequeue_and_skips_expired_jobs() -> io::Result<()> {
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::time::{Duration, Instant};

        let wait_until = |pool: &ProbePool, pred: &dyn Fn(&ProbePoolState) -> bool| {
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut state = pool.inner.lock_state();
            while !pred(&state) {
                let rem = deadline
                    .checked_duration_since(Instant::now())
                    .expect("observer condition timed out");
                let (next, _) = pool
                    .inner
                    .wake_observer
                    .wait_timeout(state, rem)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state = next;
            }
        };

        // Part A: Dequeuing a job in a starting worker wakes a waiting caller immediately.
        let start_a = Instant::now();
        let wake_pool = ProbePool::with_clock("test-wake-dequeue", 2, Box::new(move || start_a));
        wake_pool.run_with_timeout(Duration::from_secs(5), |_| Ok(()))?;
        wait_until(&wake_pool, &|s| s.idle_workers == 1 && s.live_workers == 1);

        let (started_b_tx, started_b_rx) = std::sync::mpsc::channel::<()>();
        let (release_b_tx, release_b_rx) = std::sync::mpsc::channel::<()>();
        let (done_b_tx, done_b_rx) = std::sync::mpsc::channel::<()>();
        let (caller_c_tx, caller_c_rx) = std::sync::mpsc::channel::<io::Result<usize>>();
        {
            let mut state = wake_pool.inner.lock_state();
            state.queue.push_back(QueuedProbeJob {
                cancelled: Arc::new(AtomicBool::new(false)),
                deadline: start_a + Duration::from_secs(5),
                run: Box::new(move || {
                    let _ = started_b_tx.send(());
                    let _ = release_b_rx.recv();
                    let _ = done_b_tx.send(());
                }),
            });
            state.live_workers += 1;
        }
        std::thread::scope(|scope| {
            let caller_c = scope.spawn(|| {
                let res = wake_pool.run_with_timeout(Duration::from_secs(5), |_| Ok(42usize));
                let _ = caller_c_tx.send(res);
            });
            wait_until(&wake_pool, &|s| s.waiters == 1);
            let worker_inner = Arc::clone(&wake_pool.inner);
            let worker2 = std::thread::Builder::new()
                .name("test-starting-worker".into())
                .spawn(move || worker_inner.worker_loop())
                .unwrap();
            if let Err(wait_err) = started_b_rx.recv_timeout(Duration::from_secs(5)) {
                let _ = release_b_tx.send(());
                panic!("starting worker must dequeue and start queued job: {wait_err}");
            }
            let caller_c_res = match caller_c_rx.recv_timeout(Duration::from_secs(2)) {
                Ok(res) => res,
                Err(wait_err) => {
                    let _ = release_b_tx.send(());
                    panic!("waiting caller did not wake on worker dequeue: {wait_err}");
                }
            };
            assert_eq!(caller_c_res.unwrap(), 42);
            assert!(
                done_b_rx.try_recv().is_err(),
                "waiting caller must complete while dequeued job is still running"
            );
            let _ = release_b_tx.send(());
            done_b_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("blocking job must finish after release");
            caller_c.join().unwrap();
            drop(worker2);
        });

        // Part B: Caller whose deadline expires while waiting makes zero queue insertions.
        let clock_b = Arc::new(Mutex::new(Instant::now()));
        let clock_b_read = Arc::clone(&clock_b);
        let exp_enq_pool = ProbePool::with_clock(
            "test-exp-enq",
            1,
            Box::new(move || *clock_b_read.lock().unwrap()),
        );
        let (started_a_tx, started_a_rx) = std::sync::mpsc::channel::<()>();
        let (release_a_tx, release_a_rx) = std::sync::mpsc::channel::<()>();
        let (waiter_tx, waiter_rx) = std::sync::mpsc::channel::<io::Result<()>>();
        let invoked_b = Arc::new(AtomicUsize::new(0));
        let invoked_b_job = Arc::clone(&invoked_b);
        std::thread::scope(|scope| {
            let holder = scope.spawn(|| {
                exp_enq_pool.run_with_timeout(Duration::from_secs(10), move |_| {
                    let _ = started_a_tx.send(());
                    let _ = release_a_rx.recv();
                    Ok(())
                })
            });
            started_a_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("holder job must start");
            let before_waiter = exp_enq_pool.enqueued_count();
            assert_eq!(before_waiter, 1);
            let waiter = scope.spawn(|| {
                let res = exp_enq_pool.run_with_timeout(Duration::from_secs(2), move |_| {
                    invoked_b_job.fetch_add(1, Ordering::AcqRel);
                    Ok(())
                });
                let _ = waiter_tx.send(res);
            });
            wait_until(&exp_enq_pool, &|s| s.waiters == 1);
            *clock_b.lock().unwrap() += Duration::from_secs(5);
            let _ = release_a_tx.send(());
            let err = waiter_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("waiter must return after holder releases")
                .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::TimedOut);
            assert_eq!(err.to_string(), "attachment path check timed out");
            assert_eq!(exp_enq_pool.enqueued_count(), before_waiter);
            assert_eq!(invoked_b.load(Ordering::Acquire), 0);
            waiter.join().unwrap();
            holder.join().unwrap().unwrap();
        });

        // Part C: Worker skips a queued job whose deadline expired before invocation.
        let start_c = Instant::now();
        let clock_c = Arc::new(Mutex::new(start_c));
        let clock_c_read = Arc::clone(&clock_c);
        let exp_wrk_pool = ProbePool::with_clock(
            "test-exp-wrk",
            1,
            Box::new(move || *clock_c_read.lock().unwrap()),
        );
        let invoked_c = Arc::new(AtomicUsize::new(0));
        let invoked_c_job = Arc::clone(&invoked_c);
        {
            let mut state = exp_wrk_pool.inner.lock_state();
            state.enqueue(QueuedProbeJob {
                cancelled: Arc::new(AtomicBool::new(false)),
                deadline: start_c + Duration::from_secs(1),
                run: Box::new(move || {
                    invoked_c_job.fetch_add(1, Ordering::AcqRel);
                }),
            });
            state.live_workers = 1;
        }
        *clock_c.lock().unwrap() += Duration::from_secs(2);
        let worker_c_inner = Arc::clone(&exp_wrk_pool.inner);
        let _worker_c = std::thread::Builder::new()
            .name("test-exp-worker".into())
            .spawn(move || worker_c_inner.worker_loop())?;
        wait_until(&exp_wrk_pool, &|s| {
            s.queue.is_empty() && s.idle_workers == 1
        });
        assert_eq!(invoked_c.load(Ordering::Acquire), 0);

        // Part D: Shared absolute deadline rejects work expired during pre-submit classification.
        let start_d = Instant::now();
        let clock_d = Arc::new(Mutex::new(start_d));
        let clock_d_pool = Arc::clone(&clock_d);
        let abs_pool = ProbePool::with_clock(
            "test-abs-deadline",
            1,
            Box::new(move || *clock_d_pool.lock().unwrap()),
        );
        let budget_deadline = start_d + Duration::from_secs(2);
        let read_d = || *clock_d.lock().unwrap();
        let budget = ProbeBudget {
            now: &read_d,
            deadline: budget_deadline,
        };
        let guard = ActiveProbeGuard::set(budget.deadline, ProbeLane::RemoteProtectedRoot);
        assert_eq!(active_probe_deadline(), budget_deadline);
        assert_eq!(active_remote_lane(), ProbeLane::RemoteProtectedRoot);
        drop(guard);

        let invoked_d = Arc::new(AtomicUsize::new(0));
        let invoked_d_job = Arc::clone(&invoked_d);
        let abs_err = budget
            .run_on_pool_until(
                &abs_pool,
                || {
                    *clock_d.lock().unwrap() += Duration::from_secs(3);
                },
                move |_| {
                    invoked_d_job.fetch_add(1, Ordering::AcqRel);
                    Ok(())
                },
            )
            .unwrap_err();
        assert_eq!(abs_err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(abs_err.to_string(), "attachment path check timed out");
        assert_eq!(abs_pool.enqueued_count(), 0);
        assert_eq!(invoked_d.load(Ordering::Acquire), 0);
        Ok(())
    }

    #[cfg(windows)]
    static GLOBAL_LANE_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[cfg(windows)]
    #[test]
    fn windows_remote_probe_lane_saturation_does_not_block_local_checks() -> io::Result<()> {
        use std::time::{Duration, Instant};

        let _lane_lock = GLOBAL_LANE_TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let home = base.join("home");
        let fleet = home.join("fleet");
        let work = base.join("work");
        fs::create_dir_all(&fleet)?;
        fs::create_dir_all(&work)?;
        let local_note = work.join("note.txt");
        fs::write(&local_note, b"ok")?;

        assert_eq!(classify_no_follow_lane(&local_note), ProbeLane::Local);
        assert_eq!(
            classify_no_follow_lane(Path::new(r"\\fileserver.example\share\file.txt")),
            ProbeLane::RemoteCandidate
        );
        assert_eq!(
            classify_no_follow_lane(Path::new(r"\\?\UNC\fileserver.example\share\file.txt")),
            ProbeLane::RemoteCandidate
        );
        assert_eq!(
            classify_no_follow_lane(Path::new(r"\\.\UNC\fileserver.example\share\file.txt")),
            ProbeLane::RemoteCandidate
        );
        if let Some(non_local_drive) =
            (b'A'..=b'Z').find(|&d| crate::win_fs::ensure_local_drive_letter(d).is_err())
        {
            let mapped = PathBuf::from(format!("{}:\\sub\\note.txt", char::from(non_local_drive)));
            assert_eq!(classify_no_follow_lane(&mapped), ProbeLane::RemoteCandidate);
        }
        assert_eq!(
            combine_no_follow_lane(ProbeLane::Local, ProbeLane::Local),
            ProbeLane::Local
        );
        assert_eq!(
            combine_no_follow_lane(ProbeLane::Local, ProbeLane::RemoteCandidate),
            ProbeLane::RemoteCandidate
        );
        assert_eq!(
            policy_remote_lane_for_candidate(&local_note),
            ProbeLane::RemoteProtectedRoot
        );
        assert_eq!(
            policy_remote_lane_for_candidate(Path::new(r"\\fileserver.example\share\file.txt")),
            ProbeLane::RemoteCandidate
        );

        let sid = crate::SessionId::new();
        let remote_root =
            PathBuf::from(r"\\fileserver.example\profiles\alice\AppData\Roaming\Microsoft\Protect");
        let isolated_ops = PolicyOps {
            env_var: &|_| None,
            ..PolicyOps::system()
        };
        let reserved_root_ops = PolicyOps {
            env_var: &|name| {
                (name == "APPDATA").then(|| {
                    std::ffi::OsString::from(r"\\fileserver.example\profiles\alice\AppData\Roaming")
                })
            },
            canonicalize: &|p| {
                if p.starts_with(r"\\fileserver.example\profiles") {
                    let owned = p.to_path_buf();
                    run_cancellable_probe_until(
                        active_remote_lane(),
                        active_probe_deadline(),
                        move |_, _| Ok(owned),
                    )
                } else {
                    windows_canonicalize_probe(p)
                }
            },
            lookup_entry: &|p| {
                if p.starts_with(r"\\fileserver.example\profiles") {
                    run_cancellable_probe_until(
                        active_remote_lane(),
                        active_probe_deadline(),
                        |_, _| Ok((true, (77, 777))),
                    )
                } else {
                    windows_lookup_entry_probe(p)
                }
            },
            ..PolicyOps::system()
        };

        std::thread::scope(|scope| {
            let mut started_rxs = Vec::with_capacity(MAX_WINDOWS_PROBE_WORKERS);
            let mut release_txs = Vec::with_capacity(MAX_WINDOWS_PROBE_WORKERS);
            let mut holders = Vec::with_capacity(MAX_WINDOWS_PROBE_WORKERS);
            for _ in 0..MAX_WINDOWS_PROBE_WORKERS {
                let (st_tx, st_rx) = std::sync::mpsc::channel::<()>();
                let (rel_tx, rel_rx) = std::sync::mpsc::channel::<()>();
                started_rxs.push(st_rx);
                release_txs.push(rel_tx);
                holders.push(scope.spawn(move || {
                    run_cancellable_probe_until(
                        ProbeLane::RemoteCandidate,
                        Instant::now() + Duration::from_secs(5),
                        move |_, _| {
                            let _ = st_tx.send(());
                            let _ = rel_rx.recv();
                            Ok(())
                        },
                    )
                }));
            }
            for rx in started_rxs {
                rx.recv_timeout(Duration::from_secs(2))
                    .expect("remote candidate worker must start");
            }

            let sat_err = run_cancellable_probe_until(
                ProbeLane::RemoteCandidate,
                Instant::now() + Duration::from_millis(20),
                |_, _| Ok(()),
            )
            .unwrap_err();
            assert_eq!(sat_err.kind(), io::ErrorKind::TimedOut);
            assert_eq!(sat_err.to_string(), "attachment path check timed out");

            let (is_dir, _) = windows_lookup_entry_probe(&local_note).unwrap();
            assert!(!is_dir);
            let admitted = SourceLocation::resolve(&local_note)
                .unwrap()
                .admit_attachment_in(&fleet, &home, sid, &isolated_ops)
                .unwrap();
            assert_eq!(admitted.path(), local_note);

            // Configured remote protected-root checks for a local reference use reserved capacity.
            let admitted_with_remote_root = SourceLocation::resolve(&local_note)
                .unwrap()
                .admit_attachment_in(&fleet, &home, sid, &reserved_root_ops)
                .unwrap();
            assert_eq!(admitted_with_remote_root.path(), local_note);
            let loc = SourceLocation::resolve(&local_note).unwrap();
            check_against_with_ops(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [remote_root].into_iter(),
                &reserved_root_ops,
            )
            .unwrap();

            for tx in release_txs {
                let _ = tx.send(());
            }
            for h in holders {
                h.join().unwrap().unwrap();
            }
        });
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_redirection_probes_route_off_local_lane() -> io::Result<()> {
        use std::time::{Duration, Instant};

        let _lane_lock = GLOBAL_LANE_TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let target = base.join("target");
        let link = base.join("link");
        fs::create_dir_all(&target)?;
        crate::win_fs::tests::create_ntfs_junction(&link, &target)?;
        let note = target.join("note.txt");
        fs::write(&note, b"ok")?;
        let via_link = link.join("note.txt");
        let absent_via_link = link.join("absent.txt");

        std::thread::scope(|scope| {
            let mut started_rxs = Vec::with_capacity(MAX_WINDOWS_PROBE_WORKERS);
            let mut release_txs = Vec::with_capacity(MAX_WINDOWS_PROBE_WORKERS);
            let mut holders = Vec::with_capacity(MAX_WINDOWS_PROBE_WORKERS);
            for _ in 0..MAX_WINDOWS_PROBE_WORKERS {
                let (st_tx, st_rx) = std::sync::mpsc::channel::<()>();
                let (rel_tx, rel_rx) = std::sync::mpsc::channel::<()>();
                started_rxs.push(st_rx);
                release_txs.push(rel_tx);
                holders.push(scope.spawn(move || {
                    run_cancellable_probe_until(
                        ProbeLane::Local,
                        Instant::now() + Duration::from_secs(5),
                        move |_, _| {
                            let _ = st_tx.send(());
                            let _ = rel_rx.recv();
                            Ok(())
                        },
                    )
                }));
            }
            for rx in started_rxs {
                rx.recv_timeout(Duration::from_secs(2))
                    .expect("local lane worker must start");
            }

            let local_sat_err = run_cancellable_probe_until(
                ProbeLane::Local,
                Instant::now() + Duration::from_millis(20),
                |_, _| Ok(()),
            )
            .unwrap_err();
            assert_eq!(local_sat_err.kind(), io::ErrorKind::TimedOut);

            // Canonicalize and absent-root checks route off the Local lane even on local drives.
            let guard = ActiveProbeGuard::set(
                Instant::now() + Duration::from_secs(2),
                ProbeLane::RemoteProtectedRoot,
            );
            assert_eq!(windows_canonicalize_probe(&via_link).unwrap(), note);
            assert_eq!(windows_canonicalize_probe(&note).unwrap(), note);
            assert_eq!(
                windows_plainly_absent_probe(&absent_via_link).unwrap(),
                Some(target.join("absent.txt"))
            );
            drop(guard);

            for tx in release_txs {
                let _ = tx.send(());
            }
            for h in holders {
                h.join().unwrap().unwrap();
            }
        });
        fs::remove_dir(&link)?;
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_two_phase_location_reuses_single_deadline_across_stages() -> io::Result<()> {
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let home = base.join("home");
        let fleet = home.join("fleet");
        let work = base.join("work");
        fs::create_dir_all(&fleet)?;
        fs::create_dir_all(&work)?;
        let note = work.join("note.txt");
        fs::write(&note, b"ok")?;
        let sid = crate::SessionId::new();
        let expired = Instant::now()
            .checked_sub(Duration::from_secs(1))
            .unwrap_or_else(Instant::now);

        let assert_timeout = |err: io::Error| {
            assert_eq!(err.kind(), io::ErrorKind::TimedOut, "{err:?}");
            assert_eq!(err.to_string(), "attachment path check timed out");
        };

        let mut loc_ref = SourceLocation::resolve(&note)?;
        loc_ref.deadline = expired;
        assert_timeout(loc_ref.reference(&fleet, None).unwrap_err());

        let mut loc_att = SourceLocation::resolve(&note)?;
        loc_att.deadline = expired;
        assert_timeout(loc_att.admit_attachment(&fleet, sid).unwrap_err());

        let mut loc_verify = SourceLocation::resolve(&note)?;
        loc_verify.deadline = expired;
        assert_timeout(loc_verify.verify_existing().unwrap_err());

        let resolved = SourceLocation::resolve(&note)?;
        let resolution_deadline = resolved.deadline;
        let mut admitted = resolved.admit_attachment(&fleet, sid)?;
        assert_eq!(admitted.deadline, resolution_deadline);

        let resolved_ref = SourceLocation::resolve(&note)?;
        let ref_deadline = resolved_ref.deadline;
        let admitted_ref = resolved_ref
            .admit_reference(&fleet, None)?
            .expect("existing reference");
        assert_eq!(admitted_ref.deadline, ref_deadline);
        let opened = fs::File::open(&note)?;

        // Confirm counters observe real drive classification and handle duplication before expiry.
        DRIVE_CLASSIFY_COUNT.with(|c| c.set(0));
        HANDLE_DUP_COUNT.with(|c| c.set(0));
        admitted.verify_file(&opened)?;
        assert!(DRIVE_CLASSIFY_COUNT.with(std::cell::Cell::get) >= 1);
        assert!(HANDLE_DUP_COUNT.with(std::cell::Cell::get) >= 1);

        DRIVE_CLASSIFY_COUNT.with(|c| c.set(0));
        HANDLE_DUP_COUNT.with(|c| c.set(0));
        let _reopened = admitted.open_regular()?;
        assert!(DRIVE_CLASSIFY_COUNT.with(std::cell::Cell::get) >= 1);
        assert!(HANDLE_DUP_COUNT.with(std::cell::Cell::get) >= 1);

        // Once expired, AdmittedSource and SourceLocation skip drive classification and handle duplication.
        admitted.deadline = expired;
        DRIVE_CLASSIFY_COUNT.with(|c| c.set(0));
        HANDLE_DUP_COUNT.with(|c| c.set(0));
        assert_timeout(admitted.open_regular().unwrap_err());
        assert_eq!(DRIVE_CLASSIFY_COUNT.with(std::cell::Cell::get), 0);
        assert_eq!(HANDLE_DUP_COUNT.with(std::cell::Cell::get), 0);

        assert_timeout(admitted.verify_file(&opened).unwrap_err());
        assert_eq!(DRIVE_CLASSIFY_COUNT.with(std::cell::Cell::get), 0);
        assert_eq!(HANDLE_DUP_COUNT.with(std::cell::Cell::get), 0);

        let mut loc_expired_zero = SourceLocation::resolve(&note)?;
        loc_expired_zero.deadline = expired;
        DRIVE_CLASSIFY_COUNT.with(|c| c.set(0));
        HANDLE_DUP_COUNT.with(|c| c.set(0));
        assert_timeout(loc_expired_zero.reference(&fleet, None).unwrap_err());
        assert_eq!(DRIVE_CLASSIFY_COUNT.with(std::cell::Cell::get), 0);
        assert_eq!(HANDLE_DUP_COUNT.with(std::cell::Cell::get), 0);

        let loc_policy = SourceLocation::resolve(&note)?;
        let expired_budget = ProbeBudget::from_deadline(expired);
        DRIVE_CLASSIFY_COUNT.with(|c| c.set(0));
        HANDLE_DUP_COUNT.with(|c| c.set(0));
        assert_timeout(
            source_policy_with_budget(
                &loc_policy,
                &fleet,
                &home,
                None,
                None,
                &PolicyOps::system(),
                &expired_budget,
            )
            .unwrap_err(),
        );
        assert_eq!(DRIVE_CLASSIFY_COUNT.with(std::cell::Cell::get), 0);
        assert_eq!(HANDLE_DUP_COUNT.with(std::cell::Cell::get), 0);

        // Expired source resolution returns TimedOut before reject_unc_or_device drive query.
        DRIVE_CLASSIFY_COUNT.with(|c| c.set(0));
        assert_timeout(SourceLocation::resolve_with_budget(&note, &expired_budget).unwrap_err());
        assert_eq!(DRIVE_CLASSIFY_COUNT.with(std::cell::Cell::get), 0);

        // Expiring after drive classification skips handle duplication in bounded_file_identity.
        let now_base = Instant::now();
        let clock_calls = std::sync::atomic::AtomicUsize::new(0);
        let clock_after_classify = || {
            if clock_calls.fetch_add(1, std::sync::atomic::Ordering::AcqRel) == 0 {
                now_base
            } else {
                now_base + Duration::from_secs(5)
            }
        };
        let expiring_budget = ProbeBudget {
            now: &clock_after_classify,
            deadline: now_base + Duration::from_secs(1),
        };
        DRIVE_CLASSIFY_COUNT.with(|c| c.set(0));
        HANDLE_DUP_COUNT.with(|c| c.set(0));
        assert_timeout(bounded_file_identity(&opened, &note, &expiring_budget).unwrap_err());
        assert_eq!(DRIVE_CLASSIFY_COUNT.with(std::cell::Cell::get), 1);
        assert_eq!(HANDLE_DUP_COUNT.with(std::cell::Cell::get), 0);

        // Expiring between consecutive drive queries in bind_expected_parent_id_bounded stops before the second.
        let session_dir = fleet.join("attachments").join(sid.to_string());
        fs::create_dir_all(&session_dir)?;
        let stored_copy = session_dir.join("copy.txt");
        fs::write(&stored_copy, b"ok")?;
        let bind_clock = || {
            if DRIVE_CLASSIFY_COUNT.with(std::cell::Cell::get) >= 1 {
                now_base + Duration::from_secs(5)
            } else {
                now_base
            }
        };
        let bind_budget = ProbeBudget {
            now: &bind_clock,
            deadline: now_base + Duration::from_secs(1),
        };
        DRIVE_CLASSIFY_COUNT.with(|c| c.set(0));
        assert_timeout(
            bind_expected_parent_id_bounded(&fleet, &sid.to_string(), &stored_copy, &bind_budget)
                .unwrap_err(),
        );
        assert_eq!(DRIVE_CLASSIFY_COUNT.with(std::cell::Cell::get), 1);

        // Expiring between consecutive handle clones in PreparedAttachment::prefix skips the second clone.
        let stored_file = fs::File::open(&stored_copy)?;
        let prepared = PreparedAttachment::bind(&fleet, sid, &stored_copy, stored_file)?;
        let prefix_deadline = Instant::now() + Duration::from_secs(5);
        let prefix_clock = || {
            if HANDLE_DUP_COUNT.with(std::cell::Cell::get) >= 1 {
                prefix_deadline + Duration::from_secs(5)
            } else {
                Instant::now()
            }
        };
        let prefix_budget = ProbeBudget {
            now: &prefix_clock,
            deadline: prefix_deadline,
        };
        HANDLE_DUP_COUNT.with(|c| c.set(0));
        assert_timeout(
            prepared
                .prefix_windows_with_hook_bounded(2, |_| Ok(()), &prefix_budget)
                .unwrap_err(),
        );
        assert_eq!(HANDLE_DUP_COUNT.with(std::cell::Cell::get), 1);

        // Prefix read stops before seek_read when the step check reports TimedOut.
        let id_checks = std::sync::atomic::AtomicUsize::new(0);
        let _ = crate::win_fs::file_identity_checked(&opened, &|| {
            id_checks.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            Ok(())
        })?;
        let reopen_checks = std::sync::atomic::AtomicUsize::new(0);
        let _ = crate::win_fs::reopen_read_handle_checked(&opened, &|| {
            reopen_checks.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            Ok(())
        })?;
        let pre_read_checks = id_checks.load(std::sync::atomic::Ordering::Acquire)
            + reopen_checks.load(std::sync::atomic::Ordering::Acquire);

        let total_checks = std::sync::atomic::AtomicUsize::new(0);
        let mut full_buf = [0u8; 2];
        crate::win_fs::read_exact_at_checked(&opened, &mut full_buf, 0, &|| {
            total_checks.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            Ok(())
        })?;
        assert_eq!(&full_buf, b"ok");
        assert!(total_checks.load(std::sync::atomic::Ordering::Acquire) > pre_read_checks);

        let seen_before_read = std::sync::atomic::AtomicUsize::new(0);
        let mut cancelled_buf = [0u8; 2];
        let read_err =
            crate::win_fs::read_exact_at_checked(&opened, &mut cancelled_buf, 0, &|| {
                if seen_before_read.fetch_add(1, std::sync::atomic::Ordering::AcqRel)
                    == pre_read_checks
                {
                    Err(probe_timed_out())
                } else {
                    Ok(())
                }
            })
            .unwrap_err();
        assert_timeout(read_err);
        assert_eq!(&cancelled_buf, &[0u8; 2]);

        // Absent remote protected-root missing-location check uses caller protected-root lane.
        let non_local_drive = (b'D'..=b'Z')
            .rev()
            .find(|&d| crate::win_fs::ensure_local_drive_letter(d).is_err())
            .expect("Windows host has at least one unused drive letter");
        {
            let _lane_lock = GLOBAL_LANE_TEST_LOCK
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let missing_cand = work.join("missing.txt");
            let missing_loc = SourceLocation::resolve(&missing_cand)?;
            let missing_base = missing_loc.missing.as_ref().map(|(b, _)| b.as_path());
            assert!(missing_base.is_some());
            let absent_remote_root = PathBuf::from(format!(
                "{}:\\absent_store\\secret",
                char::from(non_local_drive)
            ));
            let remote_root_ops = PolicyOps {
                env_var: &|_| None,
                canonicalize: &|p| {
                    if p == absent_remote_root {
                        Err(io::Error::from(io::ErrorKind::NotFound))
                    } else {
                        windows_canonicalize_probe(p)
                    }
                },
                plainly_absent: &|p| {
                    if p == absent_remote_root {
                        Ok(Some(p.to_path_buf()))
                    } else {
                        windows_plainly_absent_probe(p)
                    }
                },
                probe_timeout: Duration::from_millis(150),
                ..PolicyOps::system()
            };
            std::thread::scope(|scope| {
                let mut started_rxs = Vec::with_capacity(MAX_WINDOWS_PROBE_WORKERS);
                let mut release_txs = Vec::with_capacity(MAX_WINDOWS_PROBE_WORKERS);
                let mut holders = Vec::with_capacity(MAX_WINDOWS_PROBE_WORKERS);
                for _ in 0..MAX_WINDOWS_PROBE_WORKERS {
                    let (st_tx, st_rx) = std::sync::mpsc::channel::<()>();
                    let (rel_tx, rel_rx) = std::sync::mpsc::channel::<()>();
                    started_rxs.push(st_rx);
                    release_txs.push(rel_tx);
                    holders.push(scope.spawn(move || {
                        run_cancellable_probe_until(
                            ProbeLane::RemoteCandidate,
                            Instant::now() + Duration::from_secs(5),
                            move |_, _| {
                                let _ = st_tx.send(());
                                let _ = rel_rx.recv();
                                Ok(())
                            },
                        )
                    }));
                }
                for rx in started_rxs {
                    rx.recv_timeout(Duration::from_secs(5))
                        .expect("remote candidate worker must start");
                }
                let lane_observer =
                    MissingLocationLaneObserverGuard::watch(absent_remote_root.clone());
                let check_res = check_against_with_ops(
                    missing_loc.original,
                    &missing_loc.real,
                    missing_base,
                    missing_loc.handle.as_ref(),
                    [absent_remote_root.clone()].into_iter(),
                    &remote_root_ops,
                );
                let observed_lanes = lane_observer.finish();
                for tx in release_txs {
                    let _ = tx.send(());
                }
                for h in holders {
                    h.join().unwrap().unwrap();
                }
                let err = check_res.unwrap_err();
                assert_eq!(err.kind(), io::ErrorKind::PermissionDenied, "{err:?}");
                assert_eq!(observed_lanes, vec![Some(ProbeLane::RemoteProtectedRoot)]);
            });
        }

        // Expiry during long non-verbatim path normalization stops before CreateFileW.
        let mut long_verbatim = work.clone();
        while crate::win_fs::strip_verbatim(&long_verbatim.to_string_lossy()).len() < 265 {
            long_verbatim = long_verbatim.join("segment_0123456789_abcdefghij");
        }
        fs::create_dir_all(&long_verbatim)?;
        let long_file_verbatim = long_verbatim.join("note.txt");
        fs::write(&long_file_verbatim, b"ok")?;
        let long_non_verbatim = PathBuf::from(crate::win_fs::strip_verbatim(
            &long_file_verbatim.to_string_lossy(),
        ));
        assert!(long_non_verbatim.to_string_lossy().len() > 265);
        assert!(!long_non_verbatim.to_string_lossy().starts_with(r"\\?\"));

        crate::win_fs::reset_native_open_count();
        let long_canon = crate::win_fs::canonicalize_checked(&long_non_verbatim, &|| Ok(()))?;
        assert_eq!(long_canon, long_file_verbatim);
        assert_eq!(crate::win_fs::native_open_count(), 1);

        let long_cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let long_cancel_hook = Arc::clone(&long_cancelled);
        let norm_guard = crate::win_fs::set_follow_path_norm_hook(move || {
            long_cancel_hook.store(true, std::sync::atomic::Ordering::Release);
        });
        let long_deadline = Instant::now() + Duration::from_secs(30);
        let long_chk = || probe_step_check(&long_cancelled, long_deadline);
        crate::win_fs::reset_native_open_count();
        let long_err =
            crate::win_fs::canonicalize_checked(&long_non_verbatim, &long_chk).unwrap_err();
        drop(norm_guard);
        assert_timeout(long_err);
        assert_eq!(crate::win_fs::native_open_count(), 0);

        // Expiry during relative attachment-home normalization stops before GetDriveTypeW.
        let rel_expired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let rel_expired_hook = Arc::clone(&rel_expired);
        let lane_norm_guard = set_lane_norm_hook(move || {
            rel_expired_hook.store(true, std::sync::atomic::Ordering::Release);
        });
        let rel_clock = || {
            if rel_expired.load(std::sync::atomic::Ordering::Acquire) {
                now_base + Duration::from_secs(5)
            } else {
                now_base
            }
        };
        let rel_budget = ProbeBudget {
            now: &rel_clock,
            deadline: now_base + Duration::from_secs(1),
        };
        DRIVE_CLASSIFY_COUNT.with(|c| c.set(0));
        let rel_err = bind_expected_parent_id_bounded(
            Path::new("rel_fleet_home"),
            &sid.to_string(),
            &stored_copy,
            &rel_budget,
        )
        .unwrap_err();
        drop(lane_norm_guard);
        assert_timeout(rel_err);
        assert_eq!(DRIVE_CLASSIFY_COUNT.with(std::cell::Cell::get), 0);

        // Expiry during long DOS device path normalization stops before CreateFileW.
        let long_device = PathBuf::from(format!(
            r"\\.\{}",
            crate::win_fs::strip_verbatim(&long_file_verbatim.to_string_lossy())
        ));
        assert!(long_device.to_string_lossy().len() > 265);
        assert!(long_device.to_string_lossy().starts_with(r"\\.\"));
        crate::win_fs::reset_native_open_count();
        let dev_canon = crate::win_fs::canonicalize_checked(&long_device, &|| Ok(()))?;
        assert_eq!(dev_canon, long_file_verbatim);
        assert_eq!(crate::win_fs::native_open_count(), 1);

        let dev_cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let dev_cancel_hook = Arc::clone(&dev_cancelled);
        let dev_norm_guard = crate::win_fs::set_follow_path_norm_hook(move || {
            dev_cancel_hook.store(true, std::sync::atomic::Ordering::Release);
        });
        let dev_chk = || probe_step_check(&dev_cancelled, long_deadline);
        crate::win_fs::reset_native_open_count();
        let dev_err = crate::win_fs::canonicalize_checked(&long_device, &dev_chk).unwrap_err();
        drop(dev_norm_guard);
        assert_timeout(dev_err);
        assert_eq!(crate::win_fs::native_open_count(), 0);

        // Cancel/deadline before relative-home resolution in bind_expected_parent_id_checked skips std::path::absolute.
        BIND_HOME_ABS_COUNT.with(|c| c.set(0));
        let _ = bind_expected_parent_id_checked(
            Path::new("rel_fleet_home"),
            &sid.to_string(),
            &stored_copy,
            &|| Ok(()),
        );
        assert_eq!(BIND_HOME_ABS_COUNT.with(std::cell::Cell::get), 1);

        BIND_HOME_ABS_COUNT.with(|c| c.set(0));
        let bind_chk_err = bind_expected_parent_id_checked(
            Path::new("rel_fleet_home"),
            &sid.to_string(),
            &stored_copy,
            &|| Err(probe_timed_out()),
        )
        .unwrap_err();
        assert_timeout(bind_chk_err);
        assert_eq!(BIND_HOME_ABS_COUNT.with(std::cell::Cell::get), 0);
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn unix_protected_roots_do_not_skip_equal_path_spellings() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let secret = base.join("secret.txt");
        fs::write(&secret, b"token")?;
        let link = base.join("cred-link");
        std::os::unix::fs::symlink(&secret, &link)?;
        let mut slash_os = link.as_os_str().to_os_string();
        slash_os.push("/");
        let link_slash = PathBuf::from(slash_os);
        assert_eq!(link_slash, link);
        #[cfg(target_os = "linux")]
        assert_eq!(
            fs::canonicalize(&link_slash).unwrap_err().kind(),
            io::ErrorKind::NotADirectory
        );
        assert_eq!(fs::canonicalize(&link)?, secret);

        let err = check_against_with_ops(
            &secret,
            &secret,
            None,
            [link_slash.clone(), link.clone()].into_iter(),
            &PolicyOps::system(),
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(err.to_string(), protected().to_string());
        let ops = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| {
                if p.as_os_str().as_encoded_bytes().ends_with(b"/") {
                    Err(io::ErrorKind::NotADirectory.into())
                } else {
                    fs::canonicalize(p)
                }
            },
        };
        let it = [link_slash, link].into_iter();
        let err = check_against_with_ops(&secret, &secret, None, it, &ops).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(err.to_string(), protected().to_string());
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_regular_file_root_and_anchor_checks() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let home = dir.path().canonicalize()?;
        assert!(needs_cross_authority_handle_check(
            Path::new(r"\\localhost\C$\a"),
            Path::new(r"C:\b")
        ));
        assert!(needs_cross_authority_handle_check(
            Path::new(r"D:\a"),
            Path::new(r"C:\b")
        ));
        assert!(!needs_cross_authority_handle_check(
            Path::new(r"C:\a"),
            Path::new(r"C:\b")
        ));
        assert!(!needs_cross_authority_handle_check(
            Path::new(r"C:\a"),
            Path::new(r"\\localhost\share\b")
        ));

        let anchor = home.join("anchor.txt");
        fs::write(&anchor, b"file")?;
        let missing_below_file = anchor.join("missing.txt");
        let loc = SourceLocation::resolve(&missing_below_file)?;
        let (base, _) = loc.missing.as_ref().expect("missing below regular file");
        assert_eq!(base, &anchor.canonicalize()?);
        let (cf, csid) = open_cross_authority_candidate_checked(&loc.real, Some(base), &|| Ok(()))?;
        let (af, _) = open_source_no_follow_checked(&anchor, &|| Ok(()))?;
        assert_eq!(csid, crate::win_fs::file_identity(&af)?.stable_id()?);
        let other = home.join("other_dir");
        fs::create_dir(&other)?;
        let (of, _) = open_source_no_follow_checked(&other, &|| Ok(()))?;
        let oid = crate::win_fs::file_identity(&of)?;
        assert!(handle_proven_distinct_checked(
            &cf,
            csid,
            &of,
            oid,
            oid.stable_id()?,
            &|| Ok(()),
        )?);

        let cs_dir = home.join("cs");
        fs::create_dir(&cs_dir)?;
        crate::win_fs::tests::enable_case_sensitive_dir(&cs_dir)?;
        let (upper, lower) = (cs_dir.join("Sub"), cs_dir.join("sub"));
        fs::create_dir(&upper)?;
        fs::create_dir(&lower)?;
        fs::write(upper.join("node"), b"file")?;
        let sib_dir = lower.join("node");
        fs::create_dir(&sib_dir)?;
        let sib_file = sib_dir.join("secret");
        fs::write(&sib_file, b"ok")?;
        check_against(
            &sib_file,
            &sib_file.canonicalize()?,
            None,
            [upper.join("node").join("secret")].into_iter(),
        )
    }

    #[cfg(windows)]
    #[test]
    fn windows_cancelled_path_walk_stops_remaining_component_opens() -> io::Result<()> {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let deep_dir = base.join("a").join("b").join("c").join("d");
        fs::create_dir_all(&deep_dir)?;
        let note = deep_dir.join("note.txt");
        fs::write(&note, b"ok")?;

        let far_deadline = Instant::now() + Duration::from_secs(30);
        let full_opens = AtomicUsize::new(0);
        crate::win_fs::reset_native_open_count();
        let _ = crate::win_fs::open_entry_walk_pinned_no_follow_counted_checked(
            &note,
            false,
            &|| Ok(()),
            || {
                full_opens.fetch_add(1, Ordering::AcqRel);
            },
        )?;
        let total_opens = full_opens.load(Ordering::Acquire);
        assert!(total_opens >= 6, "expected multi-component path walk");
        assert_eq!(crate::win_fs::native_open_count(), total_opens);

        // Cancel on attempt k = 3 before NtCreateFile; only the two earlier native opens run.
        let stop_at = 3usize;
        let cancelled = AtomicBool::new(false);
        let entry_opens = AtomicUsize::new(0);
        let chk_entry = || probe_step_check(&cancelled, far_deadline);
        crate::win_fs::reset_native_open_count();
        let entry_err = crate::win_fs::open_entry_walk_pinned_no_follow_counted_checked(
            &note,
            false,
            &chk_entry,
            || {
                if entry_opens.fetch_add(1, Ordering::AcqRel) + 1 == stop_at {
                    cancelled.store(true, Ordering::Release);
                }
            },
        )
        .unwrap_err();
        assert_eq!(entry_err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(entry_err.to_string(), "attachment path check timed out");
        assert_eq!(entry_opens.load(Ordering::Acquire), stop_at);
        assert_eq!(crate::win_fs::native_open_count(), 2);
        assert!(entry_opens.load(Ordering::Acquire) < total_opens);

        // Same stop rule applies to prefix walk and ancestor lookup.
        cancelled.store(false, Ordering::Release);
        let prefix_opens = AtomicUsize::new(0);
        let chk_prefix = || probe_step_check(&cancelled, far_deadline);
        crate::win_fs::reset_native_open_count();
        let prefix_err =
            crate::win_fs::walk_existing_prefix_pinned_no_follow_no_retry_allow_short_counted_checked(
                &note,
                || {
                    if prefix_opens.fetch_add(1, Ordering::AcqRel) + 1 == stop_at {
                        cancelled.store(true, Ordering::Release);
                    }
                },
                &chk_prefix,
            )
            .unwrap_err();
        assert_eq!(prefix_err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(prefix_opens.load(Ordering::Acquire), stop_at);
        assert_eq!(crate::win_fs::native_open_count(), 2);

        // Elapsed deadline stops before the first OS open even when cancellation flag is false.
        let expired = Instant::now()
            .checked_sub(Duration::from_secs(1))
            .unwrap_or_else(Instant::now);
        let not_cancelled = AtomicBool::new(false);
        let zero_opens = AtomicUsize::new(0);
        let chk_expired = || probe_step_check(&not_cancelled, expired);
        crate::win_fs::reset_native_open_count();
        let expired_err = crate::win_fs::open_entry_walk_pinned_no_follow_counted_checked(
            &note,
            false,
            &chk_expired,
            || {
                zero_opens.fetch_add(1, Ordering::AcqRel);
            },
        )
        .unwrap_err();
        assert_eq!(expired_err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(zero_opens.load(Ordering::Acquire), 0);
        assert_eq!(crate::win_fs::native_open_count(), 0);

        let expired_budget = ProbeBudget::from_deadline(expired);
        let same_dir_err =
            bounded_same_dir(&deep_dir, &deep_dir, ProbeLane::Local, &expired_budget).unwrap_err();
        assert_eq!(same_dir_err.kind(), io::ErrorKind::TimedOut);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    #[ignore = "requires local administrative share and FLEET_WINDOWS_UNC_TESTS=1"]
    fn windows_localhost_admin_share_cross_authority_checks() -> io::Result<()> {
        if std::env::var_os("FLEET_WINDOWS_UNC_TESTS").is_none() {
            return Ok(());
        }
        let (dir, tgt) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let (home, real_tgt) = (dir.path().canonicalize()?, tgt.path().canonicalize()?);
        let plain_tgt = crate::win_fs::strip_verbatim(&real_tgt.to_string_lossy());
        let plain_home = crate::win_fs::strip_verbatim(&home.to_string_lossy());
        let unc = PathBuf::from(format!(
            r"\\localhost\{}$\{}",
            plain_tgt.chars().next().unwrap(),
            &plain_tgt[3..]
        ));
        let unc_home = PathBuf::from(format!(
            r"\\localhost\{}$\{}",
            plain_home.chars().next().unwrap(),
            &plain_home[3..]
        ));
        let denied = io::ErrorKind::PermissionDenied;
        let (unc_file, _) = open_source_no_follow_checked(&unc, &|| Ok(()))?;
        let (unc_home_file, _) = open_source_no_follow_checked(&unc_home, &|| Ok(()))?;
        let (tgt_file, _) = open_source_no_follow_checked(&real_tgt, &|| Ok(()))?;
        assert!(needs_cross_authority_handle_check(&unc, &real_tgt));
        assert!(!crate::win_fs::is_proven_outside_dir_handle(
            &unc_file, &tgt_file
        )?);
        assert_eq!(
            crate::win_fs::is_proven_outside_dir_handle(&unc_home_file, &tgt_file)
                .unwrap_err()
                .kind(),
            denied
        );
        assert!(windows_matches_protected_handle_checked(
            &unc,
            None,
            &real_tgt,
            &|| Ok(()),
        )?);
        let distinct_id_ops = PolicyOps {
            lookup_entry: &|_| Ok((true, (0, u128::MAX))),
            ..PolicyOps::system()
        };
        assert_eq!(
            check_against_with_ops(
                &unc,
                &unc,
                None,
                Some(&unc_file),
                [real_tgt.clone()].into_iter(),
                &distinct_id_ops,
            )
            .unwrap_err()
            .kind(),
            denied
        );
        assert_eq!(
            check_against(&unc, &unc, None, [real_tgt.clone()].into_iter())
                .unwrap_err()
                .kind(),
            denied
        );
        let missing_unc = unc.join("absent-store").join("key.txt");
        assert!(needs_cross_authority_handle_check(
            &missing_unc,
            &real_tgt.join("absent-store")
        ));
        assert!(windows_matches_protected_handle_checked(
            &missing_unc,
            Some(&unc),
            &real_tgt,
            &|| Ok(()),
        )?);
        assert_eq!(
            check_against(
                &missing_unc,
                &missing_unc,
                Some(&unc),
                [real_tgt.join("absent-store")].into_iter()
            )
            .unwrap_err()
            .kind(),
            denied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_absence_and_containment_report_timed_out_and_fail_closed_otherwise() -> io::Result<()>
    {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let work = base.join("work");
        fs::create_dir_all(&work)?;
        let note = work.join("note.txt");
        fs::write(&note, b"ok")?;
        let loc = SourceLocation::resolve(&note)?;

        let absent_root = base.join("absent_dir").join("sub").join("credentials.toml");

        // Timeout injected inside the real prefix walk surfaces as retryable TimedOut.
        let step_calls = AtomicUsize::new(0);
        let timeout_on_second_step = || {
            if step_calls.fetch_add(1, Ordering::AcqRel) >= 1 {
                Err(io::Error::from(io::ErrorKind::TimedOut))
            } else {
                Ok(())
            }
        };
        assert_eq!(
            resolve_plainly_absent_root_checked(&absent_root, &timeout_on_second_step),
            AbsentRootCheck::TimedOut
        );

        step_calls.store(0, Ordering::Release);
        let probe_err =
            windows_plainly_absent_probe_step(&absent_root, &timeout_on_second_step).unwrap_err();
        assert_eq!(probe_err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(probe_err.to_string(), "attachment path check timed out");

        step_calls.store(0, Ordering::Release);
        let ops_inner_timeout = PolicyOps {
            env_var: &|_| None,
            plainly_absent: &|p| windows_plainly_absent_probe_step(p, &timeout_on_second_step),
            ..PolicyOps::system()
        };
        let policy_timeout_err = check_against_with_ops(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [absent_root.clone()].into_iter(),
            &ops_inner_timeout,
        )
        .unwrap_err();
        assert_eq!(policy_timeout_err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(
            policy_timeout_err.to_string(),
            "attachment path check timed out"
        );

        // Non-timeout error inside the absence walk stays fail-closed PermissionDenied.
        let non_timeout_err = || Err(io::Error::other("simulated walk failure"));
        assert_eq!(
            resolve_plainly_absent_root_checked(&absent_root, &non_timeout_err),
            AbsentRootCheck::Indeterminate
        );
        assert_eq!(
            windows_plainly_absent_probe_step(&absent_root, &non_timeout_err)?,
            None
        );
        let ops_non_timeout = PolicyOps {
            env_var: &|_| None,
            plainly_absent: &|p| windows_plainly_absent_probe_step(p, &non_timeout_err),
            ..PolicyOps::system()
        };
        let denied_err = check_against_with_ops(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [absent_root.clone()].into_iter(),
            &ops_non_timeout,
        )
        .unwrap_err();
        assert_eq!(denied_err.kind(), io::ErrorKind::PermissionDenied);

        // Containment checks report TimedOut across both checked and bounded entry points.
        let upper_work_note = base.join("WORK").join("note.txt");
        let within_err = path_within_windows_checked(&upper_work_note, &work, &|| {
            Err(io::Error::from(io::ErrorKind::TimedOut))
        })
        .unwrap_err();
        assert_eq!(within_err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(within_err.to_string(), "attachment path check timed out");

        let expired = Instant::now()
            .checked_sub(Duration::from_secs(1))
            .unwrap_or_else(Instant::now);
        let expired_budget = ProbeBudget::from_deadline(expired);
        let bounded_within_err = path_within_windows_bounded(
            &upper_work_note,
            &work,
            ProbeLane::RemoteProtectedRoot,
            &expired_budget,
        )
        .unwrap_err();
        assert_eq!(bounded_within_err.kind(), io::ErrorKind::TimedOut);

        // Missing-location walk propagates TimedOut instead of collapsing to PermissionDenied.
        let missing_cand = work.join("missing.txt");
        let missing_err = missing_location_windows_checked(&missing_cand, &|| {
            Err(io::Error::from(io::ErrorKind::TimedOut))
        })
        .unwrap_err();
        assert_eq!(missing_err.kind(), io::ErrorKind::TimedOut);
        let missing_non_timeout =
            missing_location_windows_checked(&missing_cand, &non_timeout_err).unwrap_err();
        assert_eq!(missing_non_timeout.kind(), io::ErrorKind::PermissionDenied);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_delete_access_handle_binds_and_reads_cleanly() -> io::Result<()> {
        use std::os::windows::fs::OpenOptionsExt as _;
        let dir = tempfile::tempdir()?;
        let home = dir.path().canonicalize()?;
        let sid = crate::SessionId::new();
        let sdir = home.join("attachments").join(sid.to_string());
        fs::create_dir_all(&sdir)?;
        let stored = sdir.join("del-bind.txt");
        fs::write(&stored, b"hello")?;
        let del_reader = fs::OpenOptions::new()
            .access_mode(crate::win_fs::FILE_GENERIC_READ | crate::win_fs::DELETE)
            .share_mode(crate::win_fs::SHARE_ALL)
            .open(&stored)?;
        let copy = PreparedAttachment::bind(&home, sid, &stored, del_reader)?;
        assert_eq!(copy.verified_size()?, 5);
        assert_eq!(copy.prefix(5)?, (5, b"hello".to_vec()));
        let _ext_del = fs::OpenOptions::new()
            .access_mode(crate::win_fs::DELETE)
            .share_mode(crate::win_fs::SHARE_ALL)
            .open(&stored)?;
        let err =
            PreparedAttachment::bind(&home, sid, &stored, fs::File::open(&stored)?).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(32), "{err:?}");
        assert_ne!(err.kind(), io::ErrorKind::PermissionDenied);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_short_name_and_ordinary_parent_dir_resolve_to_long_path() -> io::Result<()> {
        use std::io::Read as _;
        let (dir, out) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let (home, target) = (dir.path().canonicalize()?, out.path().canonicalize()?);
        let long_dir = home.join("longdirectoryname");
        fs::create_dir(&long_dir)?;
        let long_file = long_dir.join("longfilename_example.txt");
        fs::write(&long_file, b"short-ok")?;
        let long_canon = long_file.canonicalize()?;
        let fleet = home.join("fleet");
        fs::create_dir(&fleet)?;
        let plain_home = PathBuf::from(crate::win_fs::strip_verbatim(&home.to_string_lossy()));
        let dotdot = plain_home
            .join("longdirectoryname")
            .join("..")
            .join("longdirectoryname")
            .join("longfilename_example.txt");
        let loc_dd = SourceLocation::resolve(&dotdot)?;
        assert_eq!(loc_dd.path(), long_canon.as_path());
        let junc = home.join("junc");
        crate::win_fs::tests::create_ntfs_junction(&junc, &target)?;
        let junc_dotdot = plain_home
            .join("junc")
            .join("..")
            .join("longdirectoryname")
            .join("longfilename_example.txt");
        assert_eq!(
            SourceLocation::resolve(&junc_dotdot).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        fs::remove_dir(&junc)?;
        let plain_long_dir = strip_verbatim_os(&long_dir.canonicalize()?);
        let plain_long_file = strip_verbatim_os(&long_canon);
        let (Some(short_dir), Some(short_file)) = (
            distinct_short_alias(&short_path_name_w(&plain_long_dir)?, &plain_long_dir),
            distinct_short_alias(&short_path_name_w(&plain_long_file)?, &plain_long_file),
        ) else {
            eprintln!(
                "skipping 8.3 short-name source assertions: volume did not assign distinct 8.3 aliases for {}",
                plain_long_file.display()
            );
            return Ok(());
        };
        assert_eq!(fs::canonicalize(&short_file)?, long_canon);
        let loc = SourceLocation::resolve(&short_file)?;
        assert_eq!(loc.path(), long_canon.as_path());
        let mut f = loc
            .admit_reference(&fleet, None)?
            .expect("existing short-name reference")
            .open_regular()?;
        let mut text = String::new();
        f.read_to_string(&mut text)?;
        assert_eq!(text, "short-ok");
        assert_eq!(
            open_regular(&short_file).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        let missing_short_path = short_dir.join("missing.txt");
        let missing_short = SourceLocation::resolve(&missing_short_path)?;
        assert_eq!(
            missing_short.path(),
            long_dir.canonicalize()?.join("missing.txt").as_path()
        );
        let prot_ssh = long_dir.join(".ssh");
        fs::create_dir(&prot_ssh)?;
        let prot_key = prot_ssh.join("id_ed25519");
        fs::write(&prot_key, b"secret")?;
        let short_key = short_dir.join(".ssh").join("id_ed25519");
        assert_eq!(
            check_in_home(&short_key, &fleet, &long_dir, None)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_short_name_protected_root_allows_case_sensitive_sibling() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let long_parent = base.join("long_protected_parent");
        fs::create_dir(&long_parent)?;
        crate::win_fs::tests::enable_case_sensitive_dir(&long_parent)?;
        let (upper, lower) = (long_parent.join("Sub"), long_parent.join("sub"));
        fs::create_dir(&upper)?;
        fs::create_dir(&lower)?;
        let prot_file = upper.join("secret");
        let sib_file = lower.join("ok.txt");
        fs::write(&prot_file, b"secret")?;
        fs::write(&sib_file, b"ok")?;
        let plain_parent = strip_verbatim_os(&long_parent);
        let Some(short_parent) =
            distinct_short_alias(&short_path_name_w(&plain_parent)?, &plain_parent)
        else {
            eprintln!(
                "skipping 8.3 short-name sibling test: volume did not assign a distinct 8.3 alias for {}",
                plain_parent.display()
            );
            return Ok(());
        };
        let short_root = short_parent.join("Sub");
        let short_cand = short_parent.join("sub").join("ok.txt");
        assert!(crate::win_fs::path_starts_with_ci(&short_cand, &short_root));
        assert!(matches!(
            crate::win_fs::inspect_walk_no_follow(&short_root)?,
            crate::win_fs::WalkProbe::Entry(_)
        ));
        check_against(
            &short_cand,
            &sib_file.canonicalize()?,
            None,
            [short_root].into_iter(),
        )?;
        assert_eq!(
            open_regular(&short_cand).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_parent_traversal_refuses_protected_intermediate_dirs() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let home = dir.path().canonicalize()?;
        let fleet = home.join("fleet");
        let ssh = home.join(".ssh");
        let ssh_sub = ssh.join("sub");
        let work = home.join("work");
        let codex = home.join("long_codex_config_store");
        fs::create_dir_all(&fleet)?;
        fs::create_dir_all(&ssh_sub)?;
        fs::create_dir_all(&work)?;
        fs::create_dir_all(&codex)?;
        let note = work.join("note.txt");
        fs::write(&note, b"ok")?;
        let plain_home = strip_verbatim_os(&home);

        let ordinary = plain_home
            .join("work")
            .join("..")
            .join("work")
            .join("note.txt");
        assert_eq!(
            check_in_home(&ordinary, &fleet, &home, None)?,
            note.canonicalize()?
        );

        let via_ssh = plain_home
            .join("work")
            .join("..")
            .join(".ssh")
            .join("..")
            .join("work")
            .join("note.txt");
        assert_eq!(
            check_in_home(&via_ssh, &fleet, &home, None)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );

        let via_ssh_sub = plain_home
            .join("work")
            .join("..")
            .join(".ssh")
            .join("sub")
            .join("..")
            .join("..")
            .join("work")
            .join("note.txt");
        assert_eq!(
            check_in_home(&via_ssh_sub, &fleet, &home, None)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );

        let plain_codex = strip_verbatim_os(&codex);
        if let Some(short_codex) =
            distinct_short_alias(&short_path_name_w(&plain_codex)?, &plain_codex)
        {
            let short_codex_leaf = short_codex.file_name().expect("short leaf");
            let via_short_codex = plain_home
                .join("work")
                .join("..")
                .join(short_codex_leaf)
                .join("..")
                .join("work")
                .join("note.txt");
            let codex_ops = PolicyOps {
                env_var: &|name| (name == "CODEX_HOME").then(|| codex.as_os_str().to_owned()),
                ..PolicyOps::system()
            };
            assert_eq!(
                SourceLocation::resolve(&via_short_codex)?
                    .admit_attachment_in(&fleet, &home, crate::SessionId::new(), &codex_ops)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::PermissionDenied
            );
        } else {
            eprintln!(
                "skipping 8.3 short-name parent traversal assertion: volume did not assign a distinct 8.3 alias for {}",
                plain_codex.display()
            );
        }

        let own_sid = crate::SessionId::new();
        let other_sid = crate::SessionId::new();
        let own_dir = fleet.join("attachments").join(own_sid.to_string());
        let own_staged = own_dir.join("staged");
        let other_dir = fleet.join("attachments").join(other_sid.to_string());
        fs::create_dir_all(&own_staged)?;
        fs::create_dir_all(&other_dir)?;
        let own_note = own_dir.join("note.txt");
        fs::write(&own_note, b"own")?;
        let plain_att = strip_verbatim_os(&fleet.join("attachments"));
        let via_other_sid = plain_att
            .join(other_sid.to_string())
            .join("..")
            .join(own_sid.to_string())
            .join("note.txt");
        assert_eq!(
            SourceLocation::resolve(&via_other_sid)?
                .admit_attachment_in(&fleet, &home, own_sid, &PolicyOps::system())
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        let via_own_staged = plain_att
            .join(own_sid.to_string())
            .join("staged")
            .join("..")
            .join("note.txt");
        assert_eq!(
            SourceLocation::resolve(&via_own_staged)?
                .admit_attachment_in(&fleet, &home, own_sid, &PolicyOps::system())?
                .path(),
            own_note.canonicalize()?.as_path()
        );

        let alt = home.join("alt_home");
        let alt_fleet = alt.join(".fleet");
        let prof_a = alt_fleet.join("profile-a");
        let prof_b = alt_fleet.join("profile-b");
        let prof_a_dir = prof_a.join("attachments").join(own_sid.to_string());
        fs::create_dir_all(&prof_a_dir)?;
        fs::create_dir_all(&prof_b)?;
        let prof_a_note = prof_a_dir.join("note.txt");
        fs::write(&prof_a_note, b"alt-own")?;
        let via_prof_b = strip_verbatim_os(&alt_fleet)
            .join("profile-b")
            .join("..")
            .join("profile-a")
            .join("attachments")
            .join(own_sid.to_string())
            .join("note.txt");
        let alt_ops = PolicyOps {
            env_var: &|name| (name == "HOME").then(|| alt.as_os_str().to_owned()),
            ..PolicyOps::system()
        };
        assert_eq!(
            SourceLocation::resolve(&via_prof_b)?
                .admit_attachment_in(&prof_a, &home, own_sid, &alt_ops)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_missing_source_checks_budget_before_returning_none() -> io::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let fleet = base.join("fleet");
        let work = base.join("work");
        fs::create_dir_all(&fleet)?;
        fs::create_dir_all(&work)?;
        let missing = work.join("absent.txt");
        let home = std::env::home_dir().expect("home dir");
        let now_base = Instant::now();

        let policy_calls = AtomicUsize::new(0);
        let measure_clock = || {
            policy_calls.fetch_add(1, Ordering::Relaxed);
            now_base
        };
        let measure_budget = ProbeBudget {
            now: &measure_clock,
            deadline: now_base + Duration::from_secs(5),
        };
        let loc_measure = SourceLocation::resolve(&missing)?;
        source_policy_with_budget(
            &loc_measure,
            &fleet,
            &home,
            Some(&work),
            None,
            &PolicyOps::system(),
            &measure_budget,
        )?;
        let policy_n = policy_calls.load(Ordering::Relaxed);

        let calls = AtomicUsize::new(0);
        let expire_clock = || {
            let idx = calls.fetch_add(1, Ordering::Relaxed);
            if idx > policy_n {
                now_base + Duration::from_secs(10)
            } else {
                now_base
            }
        };
        let expire_budget = ProbeBudget {
            now: &expire_clock,
            deadline: now_base + Duration::from_secs(5),
        };
        let err = SourceLocation::resolve(&missing)?
            .admit_reference_with_budget(&fleet, Some(&work), &expire_budget)
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(err.to_string(), "attachment path check timed out");
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_direct_lane_bind_volume_root_and_post_dispatch_containment_timeouts()
    -> io::Result<()> {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::time::{Duration, Instant};

        struct WalkGuardReset(Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>);
        impl Drop for WalkGuardReset {
            fn drop(&mut self) {
                *ON_CONTAINMENT_WALK
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
                let (lock, cvar) = &*self.0;
                *lock
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
                cvar.notify_all();
            }
        }
        struct WorkerCountGuard(std::sync::mpsc::SyncSender<usize>);
        impl Drop for WorkerCountGuard {
            fn drop(&mut self) {
                let _ = self.0.send(crate::win_fs::native_open_count());
            }
        }

        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let work = base.join("work");
        fs::create_dir_all(&work)?;
        let now_base = Instant::now();

        // Direct relative-path lane check stops before GetDriveTypeW when hook expires budget.
        let lane_expired = Arc::new(AtomicBool::new(false));
        let lane_flag = Arc::clone(&lane_expired);
        let lane_guard = set_lane_norm_hook(move || {
            lane_flag.store(true, Ordering::Release);
        });
        let lane_clock = || {
            if lane_expired.load(Ordering::Acquire) {
                now_base + Duration::from_secs(5)
            } else {
                now_base
            }
        };
        let lane_budget = ProbeBudget {
            now: &lane_clock,
            deadline: now_base + Duration::from_secs(1),
        };
        DRIVE_CLASSIFY_COUNT.with(|c| c.set(0));
        let lane_err = classify_no_follow_lane_with_budget(
            Path::new("rel_fleet_home"),
            ProbeLane::RemoteCandidate,
            &lane_budget,
        )
        .unwrap_err();
        drop(lane_guard);
        assert_eq!(lane_err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(DRIVE_CLASSIFY_COUNT.with(std::cell::Cell::get), 0);

        // Pre-expired budget on bind_expected_parent_id_bounded skips relative-home normalization.
        let sid = crate::SessionId::new();
        let stored_copy = work.join("copy.txt");
        let expired_clock = || now_base + Duration::from_secs(5);
        let expired_budget = ProbeBudget {
            now: &expired_clock,
            deadline: now_base + Duration::from_secs(1),
        };
        BIND_HOME_ABS_COUNT.with(|c| c.set(0));
        let bind_err = bind_expected_parent_id_bounded(
            Path::new("rel_fleet_home"),
            &sid.to_string(),
            &stored_copy,
            &expired_budget,
        )
        .unwrap_err();
        assert_eq!(bind_err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(BIND_HOME_ABS_COUNT.with(std::cell::Cell::get), 0);

        // Volume-root check returns TimedOut on both device-info and final-path expiry.
        let root_h = crate::win_fs::open_dir_walk_no_follow(&work)?;
        let vol_err_1 =
            handle_is_local_volume_root_checked(&work, &root_h, &|| Err(probe_timed_out()))
                .unwrap_err();
        assert_eq!(vol_err_1.kind(), io::ErrorKind::TimedOut);
        let step = AtomicUsize::new(0);
        let vol_err_2 = handle_is_local_volume_root_checked(&work, &root_h, &|| {
            if step.fetch_add(1, Ordering::Relaxed) >= 1 {
                Err(probe_timed_out())
            } else {
                Ok(())
            }
        })
        .unwrap_err();
        assert_eq!(vol_err_2.kind(), io::ErrorKind::TimedOut);

        // Post-dispatch timeout inside the production containment walk stops native opens.
        let ran_on_worker = Arc::new(AtomicBool::new(false));
        let ran_flag = Arc::clone(&ran_on_worker);
        let release = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let release_hook = Arc::clone(&release);
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let (proceed_tx, proceed_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let proceed_rx = std::sync::Mutex::new(proceed_rx);
        let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<usize>(1);
        let upper_work = base.join("WORK");
        let target_prefix = upper_work.clone();
        *ON_CONTAINMENT_WALK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            Some(Arc::new(move |prefix: &Path| {
                if prefix != target_prefix {
                    return None;
                }
                if IN_PROBE_WORKER.with(std::cell::Cell::get) {
                    ran_flag.store(true, Ordering::Release);
                }
                let _ = entered_tx.try_send(());
                let (lock, cvar) = &*release_hook;
                let guard = lock
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let _ = cvar.wait_timeout_while(guard, Duration::from_secs(5), |done| !*done);
                crate::win_fs::reset_native_open_count();
                Some(Box::new(WorkerCountGuard(done_tx.clone())))
            }));
        let _reset = WalkGuardReset(Arc::clone(&release));
        let start_t = Instant::now();
        let clock_t = Arc::new(std::sync::Mutex::new(start_t));
        let clock_pool = Arc::clone(&clock_t);
        let walk_pool = ProbePool::with_clock_and_before_recv(
            "test-containment-walk",
            1,
            Box::new(move || *clock_pool.lock().unwrap()),
            Box::new(move || {
                let _ = proceed_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5));
            }),
        );
        let upper_work_note = upper_work.join("note.txt");
        let walk_err = std::thread::scope(|scope| {
            let caller = scope.spawn(|| {
                let now_fn = || *clock_t.lock().unwrap();
                let budget = ProbeBudget {
                    now: &now_fn,
                    deadline: start_t + Duration::from_secs(5),
                };
                path_within_windows_bounded_on_pool(&upper_work_note, &work, &walk_pool, &budget)
            });
            entered_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("worker must enter containment walk before clock advances");
            *clock_t.lock().unwrap() = start_t + Duration::from_secs(6);
            let _ = proceed_tx.send(());
            caller.join().unwrap().unwrap_err()
        });
        {
            let (lock, cvar) = &*release;
            *lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
            cvar.notify_all();
        }
        assert_eq!(walk_err.kind(), io::ErrorKind::TimedOut);
        assert!(ran_on_worker.load(Ordering::Acquire));
        assert_eq!(done_rx.recv_timeout(Duration::from_secs(2)).unwrap(), 0);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn same_path_normalizes_windows_drive_prefixes() {
        use crate::win_fs::{self as wf, tests::create_raw_junction as mkj};
        let p = Path::new;
        assert!(same_path(p(r"\\?\C:\a\b"), p(r"c:\a\b")));
        assert!(!same_path(p(r"\\?\C:\a\b"), p(r"C:\a\c")));
        assert!(!same_path(p(r"\\?\UNC\s\sh\a"), p(r"C:\s\sh\a")));
        let tmp = tempfile::tempdir().unwrap();
        let ju = tmp.path().join("ju");
        mkj(&ju, r"\??\UNC\192.0.2.1\s", r"\\192.0.2.1\s").unwrap();
        let run = |x: &Path| {
            wf::reset_native_open_count();
            let err = open_source_for_location_checked(x, &|| Ok(())).err();
            (err.unwrap().kind(), wf::native_open_count())
        };
        let ((k0, n0), (k1, n1)) = (run(&ju), run(&ju.join("a.txt")));
        let pd = io::ErrorKind::PermissionDenied;
        assert!(k0 == pd && k1 == pd && n0 > 0 && n1 - n0 == 0);
    }
}
