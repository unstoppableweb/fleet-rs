//! Pool of `codex app-server` processes keyed by [`SpawnProfile`].
//!
//! * Sessions with an equal profile share processes, up to
//!   `max_threads_per_process` threads each; the next session spills into a
//!   new process. Placement is bin-packing (fullest non-full process first) so
//!   lightly used processes drain and can be reaped.
//! * A process is started lazily by the first session that needs it. Sessions
//!   arriving while it starts reserve a slot immediately and await the same
//!   startup, so a burst of N sessions starts `ceil(N / max)` processes, once.
//! * A process with no leased threads for `idle_ttl` is shut down. Timers are
//!   event-driven: at most one reaper task per idle process, none while busy.
//! * A process whose connection died is dropped from the pool as soon as it is
//!   noticed; sessions on it observe the failure through their inboxes.
//! * The profile carries the permission mode, so a process starts out serving
//!   one autonomy level. Each process keeps a sticky *floor*, the lowest mode
//!   any of its threads has run in, mirroring the daemon's process floor
//!   (ARCHITECTURE section 4, "Reach"). A thread lowered below the profile's
//!   mode lowers it, and the process then *drains*: it takes no new threads
//!   (new sessions and resumes go to a fresh process) and is shut down as
//!   soon as its last thread leaves. A thread may not be raised above its
//!   process's floor in place ([`ProcessFloor::get`]); it reopens on a
//!   process for its new mode.
//! * A thread whose unload (`thread/archive`) was not confirmed in time is
//!   *quarantined* ([`Lease::quarantine`]): its process drains (siblings keep
//!   their running turns and may start new ones), and every open that would
//!   load that thread again waits ([`Pool::await_release`]) until the old
//!   process confirms the unload or has stopped. So a slow cleanup of one idle
//!   thread never stops the turns of other sessions, and a thread never has
//!   two writers. Opens of one thread are serialized through the load
//!   ([`Pool::lock_thread`]). With a quarantine log ([`Pool::with_quarantine_log`]),
//!   each quarantine is also written down with the old process's pid and
//!   start time, so after a daemon restart an open still waits while that
//!   process exists (a restart's orphan sweep neither signals it nor waits).
//!
//! Locking: one short-held `parking_lot` mutex over the slot table; it is never
//! held across an `.await`.

use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::Weak;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use fleet_core::model::PermissionMode;
use fleet_harness::HarnessError;
use fleet_harness::endpoint::{GatewayEnvBinding, GatewayEnvNames};
use fleet_harness::spi::{OpenCheck, check_admission};
use futures::future::{BoxFuture, FutureExt as _, Shared};
use parking_lot::Mutex;
use tokio::sync::{OnceCell, watch};
use tokio::time::Instant;
use tracing::{debug, warn};

use crate::connection::Connection;
use crate::error::CodexError;
use crate::process::{Connector, Process, SpawnProfile};

/// Pool tunables.
#[derive(Debug, Clone, Copy)]
pub struct PoolConfig {
    /// Threads one process hosts before the pool spawns another.
    pub max_threads_per_process: usize,
    /// How long a process with no threads is kept.
    pub idle_ttl: Duration,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            max_threads_per_process: 64,
            idle_ttl: Duration::from_secs(300),
        }
    }
}

/// Pool counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PoolStats {
    /// Processes currently in the pool (starting or running).
    pub processes: usize,
    /// Thread slots currently leased.
    pub leased: usize,
    /// Processes ever started successfully.
    pub spawned_total: u64,
    /// Processes shut down for being idle, drained ones included.
    pub reaped_total: u64,
    /// Processes currently draining (see the module docs).
    pub draining: usize,
    /// Threads whose unload is not confirmed yet (see [`Lease::quarantine`]).
    pub quarantined: usize,
}

/// How often a wait for a quarantine a previous run logged checks whether
/// the old process still exists.
const INHERITED_POLL: Duration = Duration::from_millis(500);

type StartCell = OnceCell<Result<Arc<PooledProcess>, CodexError>>;
type StopResult = Result<(), CodexError>;
type StopReceiver = watch::Receiver<Option<StopResult>>;
type LogWrite = Shared<BoxFuture<'static, Result<(), String>>>;

async fn wait_for_stop(mut done: StopReceiver) -> StopResult {
    match done.wait_for(Option::is_some).await {
        Ok(result) => result
            .clone()
            .unwrap_or_else(|| Err(CodexError::Shutdown("stop result is missing".into()))),
        Err(_) => Err(CodexError::Shutdown(
            "stop task ended without a result".into(),
        )),
    }
}

/// Leases keep the same shutdown barrier even after retirement removes the
/// placement slot. A stopped connection alone does not mean the old process
/// has stopped writing rollouts or running tools.
struct PooledProcess {
    process: Process,
    identity: Option<ProcIdentity>,
    /// Set when the stop starts; resolves with its result.
    stopped: OnceLock<StopReceiver>,
    /// The stop result, published by the stop task. It exists from the
    /// start, so a quarantine wait can begin before any stop has.
    stop_result: watch::Sender<Option<StopResult>>,
    retirement_cause: OnceLock<Arc<str>>,
    leased: AtomicUsize,
}

impl PooledProcess {
    fn connection(&self) -> &Connection {
        &self.process.connection
    }

    fn start_shutdown(self: &Arc<Self>) -> StopReceiver {
        let mut sender = None;
        let wait = self
            .stopped
            .get_or_init(|| {
                sender = Some(());
                self.stop_result.subscribe()
            })
            .clone();
        if sender.is_some() {
            // Publish the barrier before dropping routes: every sibling
            // observes it before its clean Exited can allow a new resume.
            self.connection().close(crate::connection::SHUTDOWN_REASON);
            let process = Arc::clone(self);
            // A task that ends without a result (a panic, or a runtime that
            // drops it, even before its first poll) still publishes one: an
            // unconfirmed stop, never a hang. Made before the spawn.
            let unconfirmed = PublishOnDrop(Arc::clone(self));
            // Detached so cancellation of any one waiter cannot leak a child.
            tokio::spawn(async move {
                let _unconfirmed = unconfirmed;
                let result = process.process.shutdown().await;
                if let Err(err) = &result {
                    warn!(%err, "codex app-server stop was not confirmed");
                }
                process.stop_result.send_replace(Some(result));
            });
        }
        wait
    }

    async fn shutdown(self: &Arc<Self>) {
        let _ = wait_for_stop(self.start_shutdown()).await;
    }

    /// The OS identity (pid, start time) of the process, when known.
    fn identity(process: &Process) -> Option<ProcIdentity> {
        let pid = process.connection.os_pid()?;
        let start_time = fleet_proc::process_start_time(pid)?;
        Some(ProcIdentity { pid, start_time })
    }
}

/// Publishes an unconfirmed stop when the stop task ends without a result.
struct PublishOnDrop(Arc<PooledProcess>);

impl Drop for PublishOnDrop {
    fn drop(&mut self) {
        self.0.stop_result.send_if_modified(|result| {
            if result.is_some() {
                return false;
            }
            *result = Some(Err(CodexError::Shutdown(
                "stop task ended without a result".into(),
            )));
            true
        });
    }
}

/// A process's pid and start time: together they name one process, also
/// after its pid is reused. Reading them sends no signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct ProcIdentity {
    pid: u32,
    start_time: fleet_proc::StartTime,
}

impl ProcIdentity {
    /// Whether this exact process is confirmed gone: its pid now names
    /// another process, no process at all, or a zombie (it has exited and
    /// holds no thread). A failed read is not "gone": when in doubt, the old
    /// process counts as alive.
    fn gone(self) -> bool {
        match fleet_proc::process_start_time(self.pid) {
            Some(start_time) => {
                start_time != self.start_time
                    || fleet_proc::process_is_zombie(self.pid) == Some(true)
            }
            None => fleet_proc::process_exists(self.pid) == Some(false),
        }
    }
}

/// One line of the quarantine log.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct LoggedQuarantine {
    thread: String,
    #[serde(flatten)]
    process: ProcIdentity,
}

#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
struct QuarantineFile {
    threads: Vec<LoggedQuarantine>,
    /// App-servers of an earlier run that a restart's orphan sweep found
    /// still running and that were not confirmed gone yet (see [`Pool::expect_gone`]). Kept
    /// here because the sweep clears the child registry: a second restart
    /// before they exit must still refuse loads.
    #[serde(default)]
    swept: Vec<ProcIdentity>,
}

/// The file that keeps quarantines across restarts.
struct QuarantineLog {
    path: PathBuf,
    /// Orders the writes; held while a snapshot is taken and written.
    write: parking_lot::Mutex<()>,
    /// The queue for `write`: a write that hangs holds one thread, not many.
    turn: Arc<tokio::sync::Mutex<()>>,
    /// The next write, until it starts: every caller shares it.
    waiting: Mutex<Option<LogWrite>>,
}

/// A thread whose unload is not confirmed (see [`Lease::quarantine`]).
struct Quarantined {
    /// Tells this entry apart from a later one for the same thread.
    token: u64,
    /// The process that may still hold the thread.
    process: Arc<PooledProcess>,
    /// Its OS identity, for the log and for a stop that was not confirmed.
    identity: Option<ProcIdentity>,
    /// Never sent on: dropped with the entry, which wakes every waiter.
    gone: watch::Sender<()>,
}

struct Slot {
    id: u64,
    used: usize,
    idle_since: Option<Instant>,
    reaper_armed: bool,
    start: Arc<StartCell>,
    /// The lowest mode any thread on this process has run in. It never rises.
    floor: PermissionMode,
    /// The floor fell below the profile's mode: no new threads, and shut
    /// down when the last one leaves.
    draining: bool,
}

impl Slot {
    /// Whether the slot can take another thread.
    fn accepts(&self, max: usize) -> bool {
        if self.used >= max || self.draining {
            return false;
        }
        match self.start.get() {
            None => true, // still starting
            Some(Ok(process)) => {
                !process.connection().is_closed() && process.stopped.get().is_none()
            }
            Some(Err(_)) => false,
        }
    }
}

#[derive(Default)]
struct State {
    profiles: HashMap<Arc<SpawnProfile>, Vec<Slot>>,
    /// Thread id → the process whose unload of it is not confirmed.
    quarantined: HashMap<String, Quarantined>,
    /// Processes removed from the slot table whose stop is still running,
    /// by slot id, so `Pool::shutdown` waits for them too. A slot moves here
    /// in the same critical section that removes it.
    stopping: HashMap<u64, Arc<PooledProcess>>,
    /// Quarantines a previous daemon run left in the log whose old process
    /// was not confirmed gone at load: refused while that process exists.
    inherited: HashMap<String, ProcIdentity>,
    /// The log exists but could not be read: which threads it held is not
    /// known, so every load of an existing thread is refused (and nothing
    /// is written over it).
    log_unreadable: Option<String>,
    /// App-servers of an earlier daemon run that may still exist (see
    /// [`Pool::expect_gone`]). Pruned as they are confirmed gone.
    swept: Vec<ProcIdentity>,
    /// The restart could not prove gone a record that may be an app-server
    /// (see [`Pool::expect_unknown`]): never confirmed gone in this run.
    swept_unknown: bool,
    closing: bool,
}

struct Inner {
    gateway_env_names: GatewayEnvBinding,
    connector: Arc<dyn Connector>,
    cfg: PoolConfig,
    state: Mutex<State>,
    next_slot: AtomicU64,
    next_quarantine: AtomicU64,
    spawned_total: AtomicU64,
    reaped_total: AtomicU64,
    log: Option<QuarantineLog>,
    /// One lock per thread id with an open in progress (see
    /// [`Pool::lock_thread`]).
    thread_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

/// The process pool. Cheap to clone.
#[derive(Clone)]
pub struct Pool {
    pub(crate) shutdown: tokio_util::sync::CancellationToken,
    inner: Arc<Inner>,
}

impl fmt::Debug for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pool")
            .field("stats", &self.stats())
            .finish()
    }
}

/// A reserved thread slot on a pooled process. Dropping it releases the slot.
pub struct Lease {
    pub(crate) shutdown: tokio_util::sync::CancellationToken,
    process: Arc<PooledProcess>,
    release: Release,
}

impl fmt::Debug for Lease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lease")
            .field("slot", &self.release.slot)
            .finish_non_exhaustive()
    }
}

impl Lease {
    /// The shared connection.
    #[must_use]
    pub fn connection(&self) -> &Connection {
        self.process.connection()
    }

    pub(crate) fn profile(&self) -> &SpawnProfile {
        &self.release.profile
    }

    pub(crate) fn siblings(&self) -> usize {
        self.process.leased.load(Ordering::Relaxed) - 1
    }

    /// The connection closed before the process stop was confirmed. Refuse
    /// reuse immediately and stop the process through the pool's detached
    /// shutdown ladder. All threads on it see an intentional interruption,
    /// keeping their resume handles. Sessions await the shared stop barrier
    /// before reporting Exited. An unconfirmed unload on an open connection
    /// never retires: see [`Self::quarantine`].
    pub(crate) fn retire(&self, cause: &str) {
        self.process.retirement_cause.get_or_init(|| {
            let affected_sessions = self.process.leased.load(Ordering::Relaxed);
            warn!(
                slot = self.release.slot,
                affected_sessions, cause, "retiring shared codex app-server"
            );
            Arc::from(cause)
        });
        self.process.start_shutdown();
        if let Some(pool) = self.release.pool.upgrade() {
            pool.discard(&self.release.profile, self.release.slot);
        }
    }

    /// The unload of `thread_id` was not confirmed, but the connection is
    /// open. Unlike [`Self::retire`], this stops nothing: the process drains
    /// (no new threads or resumes go to it, and it stops when its last lease
    /// leaves), so busy siblings finish their turns. Until the returned
    /// [`Quarantine`] is cleared or the process has stopped, every open of
    /// `thread_id` waits in [`Pool::await_release`].
    ///
    /// The quarantine is made under the thread's open lock
    /// ([`Pool::lock_thread`], at most `lock_wait`), so it never lands inside
    /// another open's check-to-load window. Returns `Err` with the reason
    /// when it cannot be made safely (the lock, the log, the pool is gone):
    /// the caller retires the process instead.
    pub(crate) async fn quarantine(
        &self,
        thread_id: &str,
        cause: &str,
        lock_wait: Duration,
    ) -> Result<Quarantine, String> {
        let pool = self
            .release
            .pool
            .upgrade()
            .ok_or_else(|| "the process pool is gone".to_owned())?;
        let asked = Instant::now();
        let lock = Inner::lock_thread(&pool, thread_id, lock_wait).await;
        // The refusal goes in whatever happens next: on the fallback path the
        // caller retires the process, and no open may load the thread before
        // that stop is confirmed.
        let token = pool.quarantine(&self.release, &self.process, thread_id, cause);
        let write = pool.persist_soon(asked);
        let quarantine = Quarantine {
            pool: Weak::clone(&self.release.pool),
            thread_id: thread_id.to_owned(),
            token,
            process: Arc::clone(&self.process),
            profile: Arc::clone(&self.release.profile),
            slot: self.release.slot,
        };
        let durable = match write {
            None => Ok(()),
            Some(_) if self.process.identity.is_none() => {
                Err("the app-server's process identity could not be read".to_owned())
            }
            // A late write goes on; `Pool::expect_gone` refuses after a restart.
            Some(write) => tokio::time::timeout_at(asked + lock_wait, write)
                .await
                .unwrap_or(Ok(())),
        };
        let why = match (&lock, durable) {
            (Ok(_), Ok(())) => return Ok(quarantine),
            (Err(_), _) => "another open of the thread holds its lock".to_owned(),
            (Ok(_), Err(why)) => why,
        };
        // Refused until the stop the caller now starts is confirmed; then
        // the entry clears (an unconfirmed stop keeps it).
        tokio::spawn(quarantine.settle_on_stop());
        drop(lock);
        Err(why)
    }

    pub(crate) fn ensure_stopping(&self, cause: &str) {
        if self.process.stopped.get().is_none() {
            self.retire(cause);
        }
    }

    pub(crate) fn retirement_cause(&self) -> Option<Arc<str>> {
        self.process.retirement_cause.get().cloned()
    }

    pub(crate) fn process_stop(&self) -> ProcessStop {
        ProcessStop(Arc::clone(&self.process))
    }

    pub(crate) async fn wait_for_shutdown(&self) -> Result<bool, CodexError> {
        match self.process.stopped.get().cloned() {
            Some(done) => wait_for_stop(done).await.map(|()| true),
            None if self.connection().is_closed() => Err(CodexError::Shutdown(
                "the closed connection has no process-stop result".into(),
            )),
            None => Ok(false),
        }
    }

    /// A handle on this lease's process floor, for the session handle.
    #[must_use]
    pub fn process_floor(&self) -> ProcessFloor {
        ProcessFloor {
            stop: self.process.stop_result.subscribe(),
            pool: Weak::clone(&self.release.pool),
            profile: Arc::clone(&self.release.profile),
            slot: self.release.slot,
        }
    }
}

/// A quarantined thread (see [`Lease::quarantine`]). It does not hold a
/// lease: the process can drain and stop while it is outstanding.
pub(crate) struct Quarantine {
    pool: Weak<Inner>,
    thread_id: String,
    token: u64,
    process: Arc<PooledProcess>,
    profile: Arc<SpawnProfile>,
    slot: u64,
}

impl fmt::Debug for Quarantine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Quarantine")
            .field("thread_id", &self.thread_id)
            .finish_non_exhaustive()
    }
}

impl Quarantine {
    /// A handle on the stop of the quarantined thread's process.
    pub(crate) fn process_stop(&self) -> ProcessStop {
        ProcessStop(Arc::clone(&self.process))
    }

    /// Whether the quarantined thread's process stop has started.
    pub(crate) fn process_stopping(&self) -> bool {
        self.process.stopped.get().is_some()
    }

    /// The quarantined thread started a turn after its session left: nothing
    /// can end that turn but a stop of the process. Retires it (see
    /// [`Lease::retire`]); its other threads see an intentional interruption.
    pub(crate) fn retire(&self, cause: &str) {
        self.process.retirement_cause.get_or_init(|| {
            let affected_sessions = self.process.leased.load(Ordering::Relaxed);
            warn!(
                slot = self.slot,
                thread = %self.thread_id,
                other_active_turns = self.process.connection().other_active_turns(&self.thread_id),
                affected_sessions,
                cause,
                "retiring shared codex app-server"
            );
            Arc::from(cause)
        });
        self.process.start_shutdown();
        if let Some(pool) = self.pool.upgrade() {
            pool.discard(&self.profile, self.slot);
        }
    }

    /// The old process confirmed the unload: opens of the thread go ahead.
    pub(crate) fn clear(self) {
        if let Some(pool) = self.pool.upgrade() {
            pool.unquarantine(&self.thread_id, self.token);
        }
    }

    /// Waits until the old process has stopped. A confirmed stop clears the
    /// quarantine; an unconfirmed one keeps it, so the thread stays refused
    /// (the old writer may still run).
    pub(crate) async fn settle_on_stop(self) {
        let mut result = self.process.stop_result.subscribe();
        let stopped = result
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|r| r.clone());
        match stopped {
            Some(Ok(())) => self.clear(),
            Some(Err(err)) => {
                warn!(thread = %self.thread_id, %err, "codex thread stays quarantined: its old app-server's stop was not confirmed");
            }
            None => {}
        }
    }
}

/// The stop of one pooled process (see [`Quarantine::process_stop`]).
pub(crate) struct ProcessStop(Arc<PooledProcess>);

impl fmt::Debug for ProcessStop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProcessStop").finish_non_exhaustive()
    }
}

impl ProcessStop {
    /// The stop result, if the process stop has started (else `None`, and
    /// nothing is waited for).
    pub(crate) async fn result_if_stopping(&self) -> Option<StopResult> {
        let done = self.0.stopped.get()?.clone();
        Some(wait_for_stop(done).await)
    }

    /// Waits until the process has stopped, whenever that starts, and
    /// returns the stop result.
    pub(crate) async fn wait(&self) -> Option<StopResult> {
        let mut result = self.0.stop_result.subscribe();
        result
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|r| r.clone())
    }
}

/// The sticky floor of one pooled process (see the module docs).
#[derive(Clone)]
pub struct ProcessFloor {
    pub(crate) stop: StopReceiver,
    pool: Weak<Inner>,
    profile: Arc<SpawnProfile>,
    slot: u64,
}

impl fmt::Debug for ProcessFloor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProcessFloor")
            .field("slot", &self.slot)
            .finish_non_exhaustive()
    }
}

impl ProcessFloor {
    /// The lowest mode any thread on the process has run in. A thread may
    /// run in this mode or below it on the process; a higher mode needs a
    /// process for it (the session reopens). `Plan` once the pool or the
    /// process is gone, so nothing is raised in place then.
    #[must_use]
    pub fn get(&self) -> PermissionMode {
        let Some(pool) = self.pool.upgrade() else {
            return PermissionMode::Plan;
        };
        let state = pool.state.lock();
        state
            .profiles
            .get(self.profile.as_ref())
            .and_then(|slots| slots.iter().find(|s| s.id == self.slot))
            .map_or(PermissionMode::Plan, |slot| slot.floor)
    }

    /// Records that a thread on the process now runs in `mode`. A mode below
    /// the floor lowers it; once the floor is below the profile's mode the
    /// process drains. Taken under the pool lock, so no placement can land
    /// on the process after this returns.
    pub fn lower(&self, mode: PermissionMode) {
        let Some(pool) = self.pool.upgrade() else {
            return;
        };
        let bucket = self.profile.mode();
        let mut state = pool.state.lock();
        let Some(slot) = state
            .profiles
            .get_mut(self.profile.as_ref())
            .and_then(|slots| slots.iter_mut().find(|s| s.id == self.slot))
        else {
            return;
        };
        if mode.within(slot.floor) {
            slot.floor = mode;
        }
        if !slot.draining && slot.floor != bucket {
            slot.draining = true;
            debug!(
                slot = slot.id,
                floor = ?slot.floor,
                bucket = ?bucket,
                "codex app-server draining: a thread was lowered below its profile's mode"
            );
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.process.leased.fetch_sub(1, Ordering::Relaxed);
    }
}

struct Release {
    pool: Weak<Inner>,
    profile: Arc<SpawnProfile>,
    slot: u64,
}

impl Drop for Release {
    fn drop(&mut self) {
        if let Some(pool) = self.pool.upgrade() {
            Inner::release(&pool, &self.profile, self.slot);
        }
    }
}

impl Pool {
    /// A pool starting processes with `connector`.
    #[must_use]
    pub fn new(connector: Arc<dyn Connector>, cfg: PoolConfig) -> Self {
        let cfg = PoolConfig {
            max_threads_per_process: cfg.max_threads_per_process.max(1),
            ..cfg
        };
        Self {
            shutdown: tokio_util::sync::CancellationToken::new(),
            inner: Arc::new(Inner {
                gateway_env_names: GatewayEnvBinding::default(),
                connector,
                cfg,
                state: Mutex::new(State::default()),
                next_slot: AtomicU64::new(1),
                next_quarantine: AtomicU64::new(1),
                spawned_total: AtomicU64::new(0),
                reaped_total: AtomicU64::new(0),
                log: None,
                thread_locks: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// A pool that keeps quarantines in `path` across restarts (see the
    /// module docs). Loads the entries a previous run left whose old process
    /// still exists; the others are dropped from the file.
    #[must_use]
    pub fn with_quarantine_log(
        connector: Arc<dyn Connector>,
        cfg: PoolConfig,
        path: PathBuf,
    ) -> Self {
        let mut pool = Self::new(connector, cfg);
        // Temporary files of earlier runs: a late rename there then fails.
        let dir = path.parent().into_iter().flat_map(std::fs::read_dir);
        for old in dir.flatten().flatten().map(|old| old.path()) {
            let pid = old.extension().and_then(|pid| pid.to_str());
            // Only a pid as `write_tmp` writes it: not `+1`, `001` or `0`.
            let ours = |p: &str| p != "0" && p.parse::<u32>().is_ok_and(|n| n.to_string() == p);
            if pid.is_some_and(ours) && old.with_extension("") == path.with_extension("tmp") {
                let _ = std::fs::remove_file(old);
            }
        }
        let mut unreadable = None;
        let file = match std::fs::read(&path) {
            Ok(bytes) => match serde_json::from_slice::<QuarantineFile>(&bytes) {
                Ok(file) => file,
                Err(err) => {
                    unreadable = Some(err.to_string());
                    QuarantineFile::default()
                }
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => QuarantineFile::default(),
            Err(err) => {
                unreadable = Some(err.to_string());
                QuarantineFile::default()
            }
        };
        let inherited: HashMap<String, ProcIdentity> = file
            .threads
            .into_iter()
            .filter(|q| !q.process.gone())
            .map(|q| (q.thread, q.process))
            .collect();
        let swept: Vec<ProcIdentity> = file.swept.into_iter().filter(|p| !p.gone()).collect();
        if !swept.is_empty() {
            warn!(
                pids = ?swept.iter().map(|p| p.pid).collect::<Vec<_>>(),
                "codex threads stay refused until the earlier app-servers a restart signalled have exited"
            );
        }
        if let Some(err) = &unreadable {
            warn!(path = %path.display(), %err, "codex quarantine log unreadable; every resume and fork of a codex thread stays refused");
        }
        if !inherited.is_empty() {
            warn!(
                threads = inherited.len(),
                "codex threads stay refused while their earlier app-server still exists"
            );
        }
        if let Some(inner) = Arc::get_mut(&mut pool.inner) {
            let state = inner.state.get_mut();
            state.inherited = inherited;
            state.swept = swept;
            state.log_unreadable = unreadable;
            inner.log = Some(QuarantineLog {
                path,
                write: parking_lot::Mutex::new(()),
                turn: Arc::default(),
                waiting: Mutex::default(),
            });
        }
        // Drops the entries of processes that are gone. Not written while
        // the log is unreadable.
        if let Err(err) = pool.inner.persist() {
            warn!(%err, "could not write the codex quarantine log");
        }
        pool
    }

    /// Serializes the opens that load or read `thread_id` (resume, fork,
    /// transition), and the quarantine of the thread, from the quarantine
    /// check through the load, so none of them runs in between. At most
    /// `limit`, then [`CodexError::Quarantined`] (retryable).
    pub async fn lock_thread(
        &self,
        thread_id: &str,
        limit: Duration,
    ) -> Result<ThreadLock, CodexError> {
        Inner::lock_thread(&self.inner, thread_id, limit).await
    }

    pub(crate) fn set_gateway_env_names(
        &self,
        names: &GatewayEnvNames,
    ) -> Result<(), HarnessError> {
        self.inner.gateway_env_names.bind(names)
    }

    /// Selects or starts a process using the current environment policy.
    #[cfg(test)]
    pub(crate) async fn acquire(&self, profile: &SpawnProfile) -> Result<Lease, CodexError> {
        self.acquire_inner(profile, None, || Ok(())).await
    }

    pub(crate) async fn acquire_checked(
        &self,
        profile: &SpawnProfile,
        thread: Option<&str>,
        check: Option<&OpenCheck>,
    ) -> Result<Lease, HarnessError> {
        self.acquire_inner(profile, thread, || check_admission(check))
            .await
    }

    async fn acquire_inner<E: From<CodexError>>(
        &self,
        profile: &SpawnProfile,
        thread: Option<&str>,
        check_open: impl Fn() -> Result<(), E>,
    ) -> Result<Lease, E> {
        let inner = &self.inner;
        // One retry covers a process that died between selection and use. A
        // failed *start* is not retried: it is reported to every waiter.
        for _ in 0..2 {
            let key = profile.clone();
            #[cfg(unix)]
            let key = tokio::task::spawn_blocking(move || key.with_install_key())
                .await
                .map_err(|error| CodexError::Closed(error.to_string().into()))?;
            let (profile_arc, slot_id, start) = if let Some(names) = inner.gateway_env_names.get() {
                let names = names.read();
                self.reserve(key.with_env_removals(&names), thread)?
            } else {
                self.reserve(key, thread)?
            };
            let release = Release {
                pool: Arc::downgrade(&self.inner),
                profile: Arc::clone(&profile_arc),
                slot: slot_id,
            };
            let outcome = start
                .get_or_try_init(|| async {
                    check_open()?;
                    Ok::<_, E>(
                        inner
                            .connector
                            .connect_with_env_removals(profile, inner.gateway_env_names.get())
                            .await
                            .map(|process| {
                                inner.spawned_total.fetch_add(1, Ordering::Relaxed);
                                Arc::new(PooledProcess {
                                    identity: PooledProcess::identity(&process),
                                    process,
                                    stopped: OnceLock::new(),
                                    stop_result: watch::channel(None).0,
                                    retirement_cause: OnceLock::new(),
                                    leased: AtomicUsize::new(0),
                                })
                            }),
                    )
                })
                .await?;
            match outcome {
                Ok(process)
                    if !process.connection().is_closed() && process.stopped.get().is_none() =>
                {
                    if self.inner.state.lock().closing {
                        // `shutdown` drained the slot table while this start
                        // was in flight, so nobody else will ever stop this
                        // process. Stop it here; detached, so a caller that
                        // drops this future cannot leak it.
                        let process = Arc::clone(process);
                        drop(release);
                        tokio::spawn(async move { process.shutdown().await });
                        return Err(CodexError::ShuttingDown.into());
                    }
                    process.leased.fetch_add(1, Ordering::Relaxed);
                    return Ok(Lease {
                        shutdown: self.shutdown.clone(),
                        process: Arc::clone(process),
                        release,
                    });
                }
                Ok(_) => {
                    // Died between selection and use: drop the slot, try again.
                    self.inner.discard(&profile_arc, slot_id);
                    drop(release);
                }
                Err(err) => {
                    let err = err.clone();
                    self.inner.discard(&profile_arc, slot_id);
                    drop(release);
                    return Err(err.into());
                }
            }
        }
        Err(CodexError::Closed(Arc::from("app-server exited during startup")).into())
    }

    fn reserve(
        &self,
        profile: SpawnProfile,
        thread: Option<&str>,
    ) -> Result<(Arc<SpawnProfile>, u64, Arc<StartCell>), CodexError> {
        let max = self.inner.cfg.max_threads_per_process;
        let mut state = self.inner.state.lock();
        if state.closing {
            return Err(CodexError::ShuttingDown);
        }
        let key = match state.profiles.get_key_value(&profile) {
            Some((key, _)) => Arc::clone(key),
            None => Arc::new(profile),
        };
        let slots = state.profiles.entry(Arc::clone(&key)).or_default();
        // Fullest accepting slot first.
        let best = slots
            .iter_mut()
            .filter(|slot| {
                slot.accepts(max)
                    && !thread.is_some_and(|thread| {
                        slot.start.get().is_some_and(|result| {
                            result
                                .as_ref()
                                .is_ok_and(|process| process.connection().has_hosted_thread(thread))
                        })
                    })
            })
            .max_by_key(|s| s.used);
        if let Some(slot) = best {
            slot.used += 1;
            slot.idle_since = None;
            return Ok((key, slot.id, Arc::clone(&slot.start)));
        }
        let id = self.inner.next_slot.fetch_add(1, Ordering::Relaxed);
        let start = Arc::new(StartCell::new());
        slots.push(Slot {
            id,
            used: 1,
            idle_since: None,
            reaper_armed: false,
            start: Arc::clone(&start),
            floor: key.mode(),
            draining: false,
        });
        Ok((key, id, start))
    }

    /// Records app-servers of an earlier daemon run that the restart's
    /// orphan sweep found still running (it signals nothing and does not
    /// wait for them to exit). Until each
    /// is confirmed gone, every load of an existing thread waits in
    /// [`Self::await_release`]: any of them may still hold any thread,
    /// including one a crash kept out of the quarantine log.
    ///
    /// With a quarantine log they are also written there, and stay there
    /// until each one is confirmed gone: the sweep clears the child
    /// registry, so a second restart before they exit still refuses loads.
    pub fn expect_gone(&self, processes: impl IntoIterator<Item = (u32, fleet_proc::StartTime)>) {
        let processes: Vec<ProcIdentity> = processes
            .into_iter()
            .map(|(pid, start_time)| ProcIdentity { pid, start_time })
            .filter(|p| !p.gone())
            .collect();
        if processes.is_empty() {
            return;
        }
        warn!(
            pids = ?processes.iter().map(|p| p.pid).collect::<Vec<_>>(),
            "codex threads stay refused until the earlier app-servers found at the restart have exited"
        );
        {
            let mut state = self.inner.state.lock();
            for process in processes {
                if !state.swept.contains(&process) {
                    state.swept.push(process);
                }
            }
        }
        // A failed write keeps them in memory: this run still refuses.
        if let Err(err) = self.inner.persist() {
            warn!(%err, "could not write the swept codex app-servers to the quarantine log");
        }
    }

    /// The restart's orphan sweep could not prove gone a record that may be
    /// an app-server of the earlier run. Its identity is unknown, so it is
    /// never confirmed gone in this run: every load of an existing thread
    /// waits for it in [`Self::await_release`] and is refused at the limit
    /// (retryable). The record stays in the child registry, so a later
    /// restart that proves it gone lifts this.
    pub fn expect_unknown(&self) {
        warn!(
            "codex threads stay refused: an earlier run's process that may be a codex \
             app-server could not be proven gone"
        );
        self.inner.state.lock().swept_unknown = true;
    }

    /// Waits until no process that may still hold `thread_id` remains (see
    /// [`Lease::quarantine`]), at most `limit`. Returns
    /// [`CodexError::Quarantined`] (retryable) at the limit, and
    /// [`CodexError::Shutdown`] when the old process's stop was not confirmed
    /// and that process still exists. Call it under [`Self::lock_thread`].
    pub async fn await_release(&self, thread_id: &str, limit: Duration) -> Result<(), CodexError> {
        let deadline = Instant::now() + limit;
        self.await_swept(thread_id, deadline).await?;
        loop {
            let entry = {
                let state = self.inner.state.lock();
                if let Some(err) = &state.log_unreadable {
                    return Err(CodexError::QuarantineLog(err.clone()));
                }
                match state.quarantined.get(thread_id) {
                    Some(entry) => Some((
                        entry.token,
                        Arc::clone(&entry.process),
                        entry.identity,
                        entry.gone.subscribe(),
                    )),
                    None => None,
                }
            };
            let Some((token, process, identity, mut gone)) = entry else {
                return self.await_inherited(thread_id, deadline).await;
            };
            let mut stop = process.stop_result.subscribe();
            // The stop first: when the entry also went, the look again below
            // happens either way, and the order stays the same every time.
            tokio::select! {
                biased;
                stopped = stop.wait_for(Option::is_some) => {
                    let result = stopped.ok().and_then(|r| r.clone());
                    match result {
                        // The old process is gone. A newer quarantine of the
                        // thread may have replaced this one meanwhile: look
                        // again rather than return.
                        Some(Ok(())) => self.inner.unquarantine(thread_id, token),
                        Some(Err(_)) if identity.is_some_and(ProcIdentity::gone) => {
                            // Its stop was not confirmed, but the process no
                            // longer exists.
                            self.inner.unquarantine(thread_id, token);
                        }
                        Some(Err(err)) => {
                            return Err(CodexError::Shutdown(format!(
                                "The old Codex program may still run. Try again later. codex thread `{thread_id}`: {err}"
                            )));
                        }
                        // The sender lives as long as the process: look again.
                        None => {}
                    }
                }
                // The entry went (confirmed unload, or replaced): look again.
                _ = gone.changed() => {}
                () = tokio::time::sleep_until(deadline) => {
                    return Err(CodexError::Quarantined(thread_id.to_owned()));
                }
            }
        }
    }

    /// The part of [`Self::await_release`] for the earlier run's swept
    /// app-servers (see [`Self::expect_gone`]): waits until every one is
    /// confirmed gone. Their exit sends no event to this run, so this looks
    /// again every `INHERITED_POLL`. A process whose existence cannot be read
    /// counts as alive.
    async fn await_swept(&self, thread_id: &str, deadline: Instant) -> Result<(), CodexError> {
        loop {
            // The process reads happen outside the pool lock.
            let (swept, unknown) = {
                let state = self.inner.state.lock();
                (state.swept.clone(), state.swept_unknown)
            };
            if swept.is_empty() && !unknown {
                return Ok(());
            }
            let gone: Vec<ProcIdentity> = swept.iter().copied().filter(|p| p.gone()).collect();
            if !gone.is_empty() {
                let changed = {
                    let mut state = self.inner.state.lock();
                    let before = state.swept.len();
                    state.swept.retain(|p| !gone.contains(p));
                    state.swept.len() != before
                };
                // Removed from the log only now, after each exit is confirmed.
                if changed {
                    self.inner.persist_soon(Instant::now());
                }
                if gone.len() == swept.len() && !unknown {
                    continue;
                }
            }
            if Instant::now() >= deadline {
                debug!(
                    thread = thread_id,
                    pids = ?swept.iter().filter(|p| !gone.contains(p)).map(|p| p.pid).collect::<Vec<_>>(),
                    unknown,
                    "codex thread load refused: earlier app-servers still exist"
                );
                return Err(CodexError::Quarantined(thread_id.to_owned()));
            }
            tokio::time::sleep(INHERITED_POLL.min(deadline - Instant::now())).await;
        }
    }

    /// The part of [`Self::await_release`] for a quarantine that a previous
    /// daemon run logged: waits while that process still exists. Its exit
    /// sends no event to this run, so this looks again every
    /// `INHERITED_POLL`.
    async fn await_inherited(&self, thread_id: &str, deadline: Instant) -> Result<(), CodexError> {
        loop {
            let Some(identity) = self.inner.state.lock().inherited.get(thread_id).copied() else {
                return Ok(());
            };
            if identity.gone() {
                self.inner.forget_inherited(thread_id);
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(CodexError::Quarantined(thread_id.to_owned()));
            }
            tokio::time::sleep(INHERITED_POLL.min(deadline - Instant::now())).await;
        }
    }

    /// Why the quarantine log could not be read at the start, if so.
    pub(crate) fn log_problem(&self) -> Option<String> {
        self.inner.state.lock().log_unreadable.clone()
    }

    /// Current counters.
    #[must_use]
    pub fn stats(&self) -> PoolStats {
        let state = self.inner.state.lock();
        let (processes, leased, draining) = state
            .profiles
            .values()
            .flatten()
            .fold((0, 0, 0), |(p, l, d), s| {
                (p + 1, l + s.used, d + usize::from(s.draining))
            });
        PoolStats {
            processes,
            leased,
            draining,
            quarantined: state.quarantined.len(),
            spawned_total: self.inner.spawned_total.load(Ordering::Relaxed),
            reaped_total: self.inner.reaped_total.load(Ordering::Relaxed),
        }
    }

    /// Refuses new leases and shuts every process down, including drained
    /// ones whose slot is already gone (a quarantine or a stop in progress
    /// keeps them known). Sessions still open observe their connection
    /// closing.
    pub async fn shutdown(&self) {
        let (slots, quarantined): (Vec<Arc<StartCell>>, Vec<Arc<PooledProcess>>) = {
            let mut state = self.inner.state.lock();
            state.closing = true;
            let slots = state
                .profiles
                .drain()
                .flat_map(|(_, slots)| slots)
                .map(|s| s.start)
                .collect();
            let quarantined = state
                .quarantined
                .values()
                .map(|q| Arc::clone(&q.process))
                .chain(state.stopping.values().cloned())
                .collect();
            (slots, quarantined)
        };
        let slots = futures::future::join_all(slots.into_iter().map(|cell| async move {
            if let Some(Ok(process)) = cell.get() {
                process.shutdown().await;
            }
        }));
        let quarantined =
            futures::future::join_all(quarantined.iter().map(PooledProcess::shutdown));
        futures::future::join(slots, quarantined).await;
    }
}

/// Holds the open lock of one thread (see [`Pool::lock_thread`]).
pub struct ThreadLock {
    // Dropped before `entry`, so the entry sees only its own handle.
    _guard: tokio::sync::OwnedMutexGuard<()>,
    entry: LockEntry,
}

impl fmt::Debug for ThreadLock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ThreadLock")
            .field("thread_id", &self.entry.thread_id)
            .finish_non_exhaustive()
    }
}

/// A handle on one entry of the lock table. The last handle to go (a lock
/// holder, or a waiter that gave up or was cancelled) removes the entry.
struct LockEntry {
    pool: Weak<Inner>,
    thread_id: String,
    /// `None` only inside `drop`.
    lock: Option<Arc<tokio::sync::Mutex<()>>>,
}

impl LockEntry {
    fn lock(&self) -> &Arc<tokio::sync::Mutex<()>> {
        // Set from construction until `drop` takes it.
        self.lock
            .as_ref()
            .unwrap_or_else(|| unreachable!("taken only in drop"))
    }
}

impl Drop for LockEntry {
    fn drop(&mut self) {
        let Some(mine) = self.lock.take() else { return };
        let Some(pool) = self.pool.upgrade() else {
            return;
        };
        let mut locks = pool.thread_locks.lock();
        // The table and this handle are the only ones: nobody holds or waits.
        if locks
            .get(&self.thread_id)
            .is_some_and(|lock| Arc::ptr_eq(lock, &mine))
            && Arc::strong_count(&mine) == 2
        {
            locks.remove(&self.thread_id);
        }
        // Dropped under the table lock: two handles that go at the same time
        // see each other's count in turn, so the last one removes the entry.
        drop(mine);
    }
}

impl Inner {
    /// See [`Pool::lock_thread`].
    async fn lock_thread(
        self: &Arc<Self>,
        thread_id: &str,
        limit: Duration,
    ) -> Result<ThreadLock, CodexError> {
        let entry = LockEntry {
            pool: Arc::downgrade(self),
            thread_id: thread_id.to_owned(),
            lock: Some(Arc::clone(
                self.thread_locks
                    .lock()
                    .entry(thread_id.to_owned())
                    .or_default(),
            )),
        };
        // On a timeout or a cancellation the wait ends here, and `entry`
        // then removes the table entry if nobody else uses it.
        let guard = tokio::time::timeout(limit, Arc::clone(entry.lock()).lock_owned())
            .await
            .map_err(|_| CodexError::Quarantined(thread_id.to_owned()))?;
        Ok(ThreadLock {
            _guard: guard,
            entry,
        })
    }

    /// Writes the current quarantines to the log, if there is one: live
    /// ones with a known process identity, and inherited ones. Writes
    /// nothing over a log that could not be read (an error).
    fn persist(&self) -> std::io::Result<()> {
        let Some(log) = &self.log else { return Ok(()) };
        let _write = log.write.lock();
        // Before the content is taken: a later change gets a new write.
        *log.waiting.lock() = None;
        let file = {
            let state = self.state.lock();
            if let Some(err) = &state.log_unreadable {
                return Err(std::io::Error::other(format!(
                    "the quarantine log could not be read ({err})"
                )));
            }
            let mut threads: Vec<LoggedQuarantine> = state
                .quarantined
                .iter()
                .filter_map(|(thread, q)| {
                    q.identity.map(|process| LoggedQuarantine {
                        thread: thread.clone(),
                        process,
                    })
                })
                .collect();
            threads.extend(
                state
                    .inherited
                    .iter()
                    .filter(|(thread, _)| !state.quarantined.contains_key(thread.as_str()))
                    .map(|(thread, process)| LoggedQuarantine {
                        thread: thread.clone(),
                        process: *process,
                    }),
            );
            QuarantineFile {
                threads,
                swept: state.swept.clone(),
            }
        };
        let tmp = write_tmp(&log.path, &file)?;
        if self.state.lock().closing {
            // The next fleetd may own the log now.
            return std::fs::remove_file(tmp);
        }
        std::fs::rename(tmp, &log.path)
    }

    /// Runs [`Self::persist`] on a blocking thread, also when the result is
    /// dropped. `None` without a log. At most one write runs and one waits. A
    /// write takes its content when it starts, so it has every sharer's change.
    fn persist_soon(self: &Arc<Self>, asked: Instant) -> Option<LogWrite> {
        let log = self.log.as_ref()?;
        let mut waiting = log.waiting.lock();
        if waiting.is_none() {
            let (turn, pool) = (Arc::clone(&log.turn), Arc::clone(self));
            let write = async move {
                let turn = turn.lock_owned().await;
                let write = tokio::task::spawn_blocking(move || {
                    let _turn = turn;
                    let started = Instant::now();
                    let written = pool.persist();
                    let (wait, write) = (started - asked, started.elapsed());
                    let stopping = pool.state.lock().closing;
                    tracing::info!(?wait, ?write, stopping, "codex quarantine log write");
                    written
                });
                let written = write.await.unwrap_or_else(|err| Err(err.into()));
                written.map_err(|err| {
                    warn!(%err, "could not write the codex quarantine log");
                    format!("the quarantine log could not be written: {err}")
                })
            };
            let write = write.boxed().shared();
            tokio::spawn(write.clone());
            *waiting = Some(write);
        }
        waiting.clone()
    }

    /// Marks the lease's slot draining and records the quarantine, always.
    /// Returns the entry's token. If the quarantine is not durable, the caller
    /// retires the process, and the entry refuses the thread until the stop
    /// is confirmed.
    fn quarantine(
        &self,
        release: &Release,
        process: &Arc<PooledProcess>,
        thread_id: &str,
        cause: &str,
    ) -> u64 {
        let identity = process.identity;
        let token = self.next_quarantine.fetch_add(1, Ordering::Relaxed);
        let mut drains = false;
        let mut state = self.state.lock();
        if let Some(slot) = state
            .profiles
            .get_mut(release.profile.as_ref())
            .and_then(|slots| slots.iter_mut().find(|s| s.id == release.slot))
            && !slot.draining
        {
            slot.draining = true;
            drains = true;
        }
        // An earlier entry for this thread can only be one whose stop was not
        // confirmed (an open waits for any other); the newer process wins.
        // It is dropped without the lock: that may stop its process.
        let _older = state.quarantined.insert(
            thread_id.to_owned(),
            Quarantined {
                token,
                process: Arc::clone(process),
                identity,
                gone: watch::channel(()).0,
            },
        );
        drop(state);
        #[cfg(test)]
        if let Some(gate) = tests::STATE_IS_FREE.take() {
            gate();
        }
        if drains {
            warn!(
                slot = release.slot,
                leased = process.leased.load(Ordering::Relaxed),
                thread = thread_id,
                cause,
                "codex app-server draining: a thread unload was not confirmed; its running turns continue"
            );
        }
        token
    }

    /// Ends the quarantine `token` of `thread_id`, if it is still the current
    /// one. Dropping the entry wakes its waiters.
    fn unquarantine(self: &Arc<Self>, thread_id: &str, token: u64) {
        let removed = {
            let mut state = self.state.lock();
            match state.quarantined.get(thread_id) {
                Some(entry) if entry.token == token => state.quarantined.remove(thread_id),
                _ => None,
            }
        };
        // A failed write keeps the entry in the file: more refusal, not less.
        if removed.is_some() {
            self.persist_soon(Instant::now());
        }
        // Dropped outside the lock: it may drop the last process handle.
        drop(removed);
    }

    /// Forgets an inherited quarantine whose old process is gone.
    fn forget_inherited(self: &Arc<Self>, thread_id: &str) {
        let removed = self.state.lock().inherited.remove(thread_id);
        if removed.is_some() {
            self.persist_soon(Instant::now());
        }
    }

    /// Starts the stop of a process that [`remove_slot`] moved to
    /// `stopping` (so the stop barrier is set before the caller goes on), and
    /// forgets it once the stop has ended. Called outside the state lock.
    fn stop_removed(self: &Arc<Self>, slot_id: u64, process: &Arc<PooledProcess>) {
        let done = process.start_shutdown();
        let pool = Arc::downgrade(self);
        tokio::spawn(async move {
            let _ = wait_for_stop(done).await;
            if let Some(pool) = pool.upgrade() {
                let ended = pool.state.lock().stopping.remove(&slot_id);
                drop(ended);
            }
        });
    }

    /// Removes a slot (failed or dead process) and stops its process.
    fn discard(self: &Arc<Self>, profile: &Arc<SpawnProfile>, slot_id: u64) {
        let removed = {
            let mut state = self.state.lock();
            remove_slot(&mut state, profile, slot_id)
        };
        if let Some(process) = removed {
            self.stop_removed(slot_id, &process);
        }
    }

    fn release(self: &Arc<Self>, profile: &Arc<SpawnProfile>, slot_id: u64) {
        let mut arm = false;
        let mut dead = None;
        {
            let mut state = self.state.lock();
            let Some(slots) = state.profiles.get_mut(profile.as_ref()) else {
                return;
            };
            let Some(slot) = slots.iter_mut().find(|s| s.id == slot_id) else {
                return;
            };
            slot.used = slot.used.saturating_sub(1);
            if slot.used > 0 {
                return;
            }
            let is_dead = match slot.start.get() {
                Some(Ok(process)) => process.connection().is_closed(),
                Some(Err(_)) => true,
                None => false,
            };
            if is_dead {
                dead = remove_slot(&mut state, profile, slot_id);
            } else if slot.draining {
                // Nothing can be placed on it again: stop it now rather than
                // after `idle_ttl`.
                debug!(slot = slot_id, "reaping drained codex app-server");
                self.reaped_total.fetch_add(1, Ordering::Relaxed);
                dead = remove_slot(&mut state, profile, slot_id);
            } else {
                slot.idle_since = Some(Instant::now());
                if !slot.reaper_armed {
                    slot.reaper_armed = true;
                    arm = true;
                }
            }
        }
        if let Some(process) = dead {
            self.stop_removed(slot_id, &process);
        }
        if arm {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(reap_when_idle(
                    Arc::downgrade(self),
                    Arc::clone(profile),
                    slot_id,
                ));
            } else {
                // No runtime (shutting down): the process dies with the pool.
                warn!("cannot arm idle reaper outside a tokio runtime");
            }
        }
    }
}

/// Removes a slot and, in the same critical section, moves its started
/// process to `stopping`, so `Pool::shutdown` always finds it in one of the
/// two. Returns the process to stop (see [`Inner::stop_removed`]).
fn remove_slot(
    state: &mut State,
    profile: &Arc<SpawnProfile>,
    slot_id: u64,
) -> Option<Arc<PooledProcess>> {
    let slots = state.profiles.get_mut(profile.as_ref())?;
    let pos = slots.iter().position(|s| s.id == slot_id)?;
    let slot = slots.swap_remove(pos);
    if slots.is_empty() {
        state.profiles.remove(profile.as_ref());
    }
    let Some(Ok(process)) = slot.start.get() else {
        return None;
    };
    state.stopping.insert(slot_id, Arc::clone(process));
    Some(Arc::clone(process))
}

/// Writes `file` as JSON to this process's own temporary file beside `path`.
fn write_tmp(path: &std::path::Path, file: &QuarantineFile) -> std::io::Result<PathBuf> {
    let bytes = serde_json::to_vec_pretty(file).map_err(std::io::Error::other)?;
    let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
    let mut out = std::fs::File::create(&tmp)?;
    std::io::Write::write_all(&mut out, &bytes)?;
    out.sync_all()?;
    Ok(tmp)
}

/// Sleeps until the slot has been idle for `idle_ttl`, then removes and stops
/// it. Exits quietly if the slot becomes busy or disappears.
async fn reap_when_idle(pool: Weak<Inner>, profile: Arc<SpawnProfile>, slot_id: u64) {
    loop {
        let Some(inner) = pool.upgrade() else { return };
        let ttl = inner.cfg.idle_ttl;
        let deadline = {
            let mut state = inner.state.lock();
            let Some(slot) = state
                .profiles
                .get_mut(profile.as_ref())
                .and_then(|slots| slots.iter_mut().find(|s| s.id == slot_id))
            else {
                return;
            };
            if let (0, Some(since)) = (slot.used, slot.idle_since) {
                since + ttl
            } else {
                slot.reaper_armed = false;
                return;
            }
        };
        drop(inner);
        tokio::time::sleep_until(deadline).await;

        let Some(inner) = pool.upgrade() else { return };
        let victim = {
            let mut state = inner.state.lock();
            let Some(slot) = state
                .profiles
                .get_mut(profile.as_ref())
                .and_then(|slots| slots.iter_mut().find(|s| s.id == slot_id))
            else {
                return;
            };
            match (slot.used, slot.idle_since) {
                (0, Some(since)) if since + inner.cfg.idle_ttl <= Instant::now() => {
                    remove_slot(&mut state, &profile, slot_id)
                }
                (0, Some(_)) => continue, // re-idled later: sleep again
                _ => {
                    slot.reaper_armed = false;
                    return;
                }
            }
        };
        if let Some(process) = victim {
            inner.reaped_total.fetch_add(1, Ordering::Relaxed);
            debug!(slot = slot_id, "reaping idle codex app-server");
            inner.stop_removed(slot_id, &process);
        }
        return;
    }
}

#[cfg(test)]
pub(crate) mod tests;
