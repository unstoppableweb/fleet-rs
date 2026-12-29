//! The [`Supervisor`]: spawns children into their own process groups and
//! tracks them until reaped.

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use tokio::io::AsyncReadExt;
use tokio::process::ChildStderr;
#[cfg(any(not(windows), test))]
use tokio::process::Command;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinSet;

use crate::capture::{STDERR_TARGET, StderrBuf};
use crate::child::{Child, ChildShared, ExitResult, ShutdownLadder, ShutdownStage};
use crate::error::{ProcError, Result};
use crate::orphan::{OrphanRecord, OrphanRegistry, RegistrationToken};
use crate::reaper::{self, Leader, ReaperKind};
use crate::spec::{EnvPolicy, Priority, SpawnSpec};
use crate::sys;

/// Pauses before each retry of a spawn whose executable is busy, about 30 ms
/// in all.
const BUSY_BACKOFF: [Duration; 4] = [
    Duration::from_millis(2),
    Duration::from_millis(4),
    Duration::from_millis(8),
    Duration::from_millis(16),
];

/// Runs `spawn`, again after a short pause while it fails with
/// `ExecutableFileBusy` (`ETXTBSY`).
///
/// Exec refuses a file that any process holds open for writing. That window
/// is brief: an executable being replaced in place (an agent CLI updating
/// itself), or a script written just now while another thread forked and its
/// child still holds the inherited descriptor until it execs. Anything else
/// fails at once.
fn retry_busy<T>(
    mut spawn: impl FnMut() -> io::Result<T>,
    mut backoff: impl FnMut(Duration),
) -> io::Result<T> {
    for pause in BUSY_BACKOFF {
        match spawn() {
            Err(error) if error.kind() == io::ErrorKind::ExecutableFileBusy => {
                backoff(pause);
            }
            done => return done,
        }
    }
    spawn()
}

fn guarded_start<T>(
    guard: &mut impl FnMut(&mut dyn FnMut()) -> io::Result<()>,
    mut start: impl FnMut() -> io::Result<T>,
) -> io::Result<T> {
    let mut result = None;
    let check = guard(&mut || {
        result.get_or_insert_with(&mut start);
    });
    result.unwrap_or_else(|| check.and(Err(io::ErrorKind::PermissionDenied.into())))
}

#[cfg(any(not(windows), test))]
fn start_with_retry<T, U>(
    cmd: &mut Command,
    removals: Option<&RwLock<BTreeSet<String>>>,
    protected_env: &[&str],
    mut start: impl FnMut(&mut Command) -> io::Result<T>,
    mut register: impl FnMut(T) -> io::Result<U>,
    backoff: impl FnMut(Duration),
) -> Result<(U, usize)> {
    retry_busy(
        || {
            let names = removals.map(RwLock::read);
            if let Some(names) = &names {
                for name in names
                    .iter()
                    .filter(|name| !protected_env.contains(&name.as_str()))
                {
                    cmd.env_remove(name);
                }
            }
            let child = start(cmd)?;
            let generation = names.as_ref().map_or(0, |names| names.len());
            drop(names);
            Ok(register(child).map(|registered| (registered, generation)))
        },
        backoff,
    )
    .map_err(|source| ProcError::Spawn {
        program: cmd.as_std().get_program().to_string_lossy().into_owned(),
        source,
    })?
    .map_err(ProcError::Registration)
}

#[cfg(windows)]
fn start_windows_with_retry(
    spec: &SpawnSpec,
    removals: Option<&RwLock<BTreeSet<String>>>,
    protected_env: &[&str],
    outer_job: Option<std::os::windows::io::BorrowedHandle<'_>>,
    mut guard: impl FnMut(&mut dyn FnMut()) -> io::Result<()>,
    backoff: impl FnMut(Duration),
) -> Result<(reaper::Spawned, usize)> {
    retry_busy(
        || {
            let names = removals.map(RwLock::read);
            let child = guarded_start(&mut guard, || {
                crate::win_job::start(spec, names.as_deref(), protected_env, outer_job)
            })?;
            let generation = names.as_ref().map_or(0, |names| names.len());
            drop(names);
            Ok(crate::win_job::register(child).map(|registered| (registered, generation)))
        },
        backoff,
    )
    .map_err(|source| ProcError::Spawn {
        program: spec.program.to_string_lossy().into_owned(),
        source,
    })?
    .map_err(|source| ProcError::Io {
        context: "could not register the child process",
        source,
    })
}

/// Default per-child stderr ring capacity.
///
/// 16 KiB: the per-session memory budget is ~64 KiB in total, and a stderr
/// tail only needs to carry the last few error lines. Override per
/// supervisor via [`SupervisorConfig::stderr_tail_bytes`] or per child via
/// [`SpawnSpec::stderr_tail_bytes`](crate::SpawnSpec::stderr_tail_bytes).
pub const DEFAULT_STDERR_TAIL_BYTES: usize = 16 * 1024;
/// After the leader exits, keep draining stderr this long for output still in
/// flight (grandchildren may hold the pipe open forever).
const POST_EXIT_DRAIN: Duration = Duration::from_millis(250);
const READ_BUF: usize = 4096;
const ADMISSION_WAIT: Duration = Duration::from_millis(50);

/// Supervisor configuration.
#[derive(Debug, Clone)]
pub struct SupervisorConfig {
    /// Default stderr ring capacity per child.
    pub stderr_tail_bytes: usize,
    /// Optional crash-safety registry; every live child is recorded in it.
    pub orphans: Option<OrphanRegistry>,
    /// How leaders are reaped (default: [`ReaperKind::from_env`]).
    pub reaper: ReaperKind,
}

impl Default for SupervisorConfig {
    fn default() -> Self {
        Self {
            stderr_tail_bytes: DEFAULT_STDERR_TAIL_BYTES,
            orphans: None,
            reaper: ReaperKind::from_env(),
        }
    }
}

/// Snapshot of one live child, for metrics and diagnostics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildInfo {
    /// Process id.
    pub pid: u32,
    /// Process-group id.
    pub pgid: u32,
    /// Log label.
    pub label: String,
    /// Time since spawn.
    pub age: Duration,
}

/// How [`Supervisor::shutdown_all`] went.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShutdownAllReport {
    /// Children the ladder was run for.
    pub total: usize,
    /// Had already exited.
    pub already_exited: usize,
    /// Exited when stdin was closed.
    pub stdin_closed: usize,
    /// Exited after SIGTERM.
    pub terminated: usize,
    /// Needed SIGKILL.
    pub killed: usize,
    /// Ladder errors (e.g. reap timeout).
    pub failed: usize,
}

#[derive(Debug)]
struct Inner {
    config: SupervisorConfig,
    #[cfg(windows)]
    outer_job: Option<Arc<std::os::windows::io::OwnedHandle>>,
    children: Mutex<HashMap<u64, Arc<ChildShared>>>,
    spawned_total: AtomicU64,
    closing: AtomicBool,
    admission: RwLock<()>,
    #[cfg(all(test, unix))]
    test_admission: Mutex<Option<crate::tests::SpawnAdmission>>,
}

/// Spawns and tracks child processes. Cheap to clone; share one per daemon.
///
/// Must be used inside a Tokio runtime.
#[derive(Debug, Clone)]
pub struct Supervisor {
    inner: Arc<Inner>,
}

impl Default for Supervisor {
    fn default() -> Self {
        Self::new()
    }
}

impl Supervisor {
    /// A supervisor with default configuration and no orphan registry.
    #[must_use]
    pub fn new() -> Self {
        Self::with_config(SupervisorConfig::default())
    }

    /// A supervisor with explicit configuration.
    #[must_use]
    pub fn with_config(config: SupervisorConfig) -> Self {
        Self {
            inner: Arc::new(Inner {
                config,
                #[cfg(windows)]
                outer_job: None,
                children: Mutex::new(HashMap::new()),
                spawned_total: AtomicU64::new(0),
                closing: AtomicBool::new(false),
                admission: RwLock::new(()),
                #[cfg(all(test, unix))]
                test_admission: Mutex::new(None),
            }),
        }
    }

    /// A supervisor with explicit configuration and an outer Windows Job
    /// Object assigned to every spawned child while suspended
    /// (`CREATE_SUSPENDED` + `AssignProcessToJobObject` + resume).
    #[cfg(windows)]
    #[must_use]
    pub fn with_outer_job(
        config: SupervisorConfig,
        outer_job: Arc<std::os::windows::io::OwnedHandle>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                config,
                outer_job: Some(outer_job),
                children: Mutex::new(HashMap::new()),
                spawned_total: AtomicU64::new(0),
                closing: AtomicBool::new(false),
                admission: RwLock::new(()),
            }),
        }
    }

    #[cfg(all(test, unix))]
    pub(crate) fn set_test_admission(&self, admission: crate::tests::SpawnAdmission) {
        *self.inner.test_admission.lock() = Some(admission);
    }

    /// The configured outer Windows Job Object handle, if any.
    #[cfg(windows)]
    #[must_use]
    pub fn outer_job(&self) -> Option<&Arc<std::os::windows::io::OwnedHandle>> {
        self.inner.outer_job.as_ref()
    }

    /// Children spawned and not yet reaped.
    #[must_use]
    pub fn live_count(&self) -> usize {
        self.inner.children.lock().len()
    }

    /// Children ever spawned successfully.
    #[must_use]
    pub fn spawned_total(&self) -> u64 {
        self.inner.spawned_total.load(Ordering::Relaxed)
    }

    /// Snapshot of live children (O(live); for metrics endpoints, not hot paths).
    #[must_use]
    pub fn children(&self) -> Vec<ChildInfo> {
        self.inner
            .children
            .lock()
            .values()
            .map(|c| ChildInfo {
                pid: c.pid,
                pgid: c.pgid,
                label: c.label.to_string(),
                age: c.spawned.elapsed(),
            })
            .collect()
    }

    /// The configured orphan registry, if any.
    #[must_use]
    pub fn orphan_registry(&self) -> Option<&OrphanRegistry> {
        self.inner.config.orphans.as_ref()
    }

    /// Spawn a child in its own process group.
    ///
    /// stderr is always piped and drained in the background; stdin/stdout are
    /// piped or null per the spec. `kill_on_drop` is set as a last resort for
    /// runtime teardown.
    pub fn spawn(&self, spec: SpawnSpec) -> Result<Child> {
        self.spawn_with_env_removals(spec, None, &[])
    }

    /// Like [`Self::spawn`], with the current shared removals applied last.
    /// The set must be grow-only and does not apply to `protected_env` names.
    /// It is locked through each OS start attempt, but not during registration,
    /// cleanup waits, or retry backoff.
    #[allow(
        clippy::needless_pass_by_value,
        reason = "spec is a one-shot value; by-value keeps the call site natural"
    )]
    pub fn spawn_with_env_removals(
        &self,
        spec: SpawnSpec,
        removals: Option<&RwLock<BTreeSet<String>>>,
        protected_env: &[&str],
    ) -> Result<Child> {
        self.spawn_inner(Cow::Owned(spec), removals, protected_env, None, |start| {
            start();
            Ok(())
        })
    }

    pub fn spawn_guarded(
        &self,
        spec: &SpawnSpec,
        guard: impl FnMut(&mut dyn FnMut()) -> io::Result<()>,
    ) -> Result<Child> {
        self.spawn_inner(Cow::Borrowed(spec), None, &[], None, guard)
    }

    pub fn spawn_guarded_with_env_removals(
        &self,
        spec: &SpawnSpec,
        removals: Option<&RwLock<BTreeSet<String>>>,
        unix_start: Option<oneshot::Sender<reaper::Started>>,
        guard: impl FnMut(&mut dyn FnMut()) -> io::Result<()>,
    ) -> Result<Child> {
        self.spawn_inner(Cow::Borrowed(spec), removals, &[], unix_start, guard)
    }

    fn spawn_inner(
        &self,
        spec: Cow<'_, SpawnSpec>,
        removals: Option<&RwLock<BTreeSet<String>>>,
        protected_env: &[&str],
        unix_start: Option<oneshot::Sender<reaper::Started>>,
        guard: impl FnMut(&mut dyn FnMut()) -> io::Result<()>,
    ) -> Result<Child> {
        #[cfg(windows)]
        drop(unix_start);
        if self.inner.closing.load(Ordering::Acquire) {
            return Err(ProcError::ShuttingDown);
        }
        let runtime = tokio::runtime::Handle::try_current().map_err(|e| ProcError::Io {
            context: "Supervisor::spawn requires a tokio runtime",
            source: io::Error::other(e),
        })?;
        // Fail closed: without our SIGCHLD handler an inherited SIG_IGN lets
        // the kernel reap a child between a gate's check and its signal.
        sys::claim_sigchld().map_err(|source| ProcError::Io {
            context: "Supervisor::spawn refused: cannot install the SIGCHLD handler that stops \
                      the kernel from reaping children by itself",
            source,
        })?;

        #[cfg(all(test, unix))]
        let mut test_admission = self.inner.test_admission.lock().take();
        #[cfg(all(test, unix))]
        let test_start = test_admission
            .take_if(|test| test.point == crate::tests::SpawnPause::BeforeStart)
            .map(crate::tests::SpawnAdmission::pause);

        let admission = self.inner.admission.read();
        if self.inner.closing.load(Ordering::Acquire) {
            return Err(ProcError::ShuttingDown);
        }
        #[cfg(all(test, unix))]
        if test_start.is_some() {
            return Err(ProcError::Unsupported("test process start"));
        }
        #[cfg(all(test, unix))]
        if let Some(test) =
            test_admission.take_if(|test| test.point == crate::tests::SpawnPause::Admitted)
        {
            test.pause();
        }

        #[cfg(not(windows))]
        let (
            reaper::Spawned {
                pid,
                gate,
                leader,
                stdin,
                stdout,
                stderr,
            },
            removal_generation,
        ) = 'start: {
            #[cfg(all(test, unix))]
            if test_admission.is_some() {
                break 'start (reaper::spawn_fixture(), 0);
            }
            let mut cmd = tokio::process::Command::new(&spec.program);
            cmd.args(&spec.args)
                .stdin(spec.stdin)
                .stdout(spec.stdout)
                .stderr(spec.stderr)
                .kill_on_drop(true);
            if let Some(cwd) = &spec.cwd {
                cmd.current_dir(cwd);
            }
            spec.env.apply(&mut cmd);
            #[cfg(unix)]
            configure_unix_spawn(&mut cmd);

            let mut guard = guard;
            let mut unix_start = unix_start;
            break 'start start_with_retry(
                &mut cmd,
                removals,
                protected_env,
                |cmd| guarded_start(&mut guard, || reaper::start(cmd, &mut unix_start)),
                |child| reaper::register(child, self.inner.config.reaper),
                std::thread::sleep,
            )?;
        };
        #[cfg(windows)]
        let (
            reaper::Spawned {
                pid,
                gate,
                leader,
                stdin,
                stdout,
                stderr,
            },
            removal_generation,
        ) = {
            use std::os::windows::io::AsHandle;
            let outer_job = self.inner.outer_job.as_deref().map(AsHandle::as_handle);
            start_windows_with_retry(
                &spec,
                removals,
                protected_env,
                outer_job,
                guard,
                std::thread::sleep,
            )?
        };
        // We asked for a fresh group with the child as leader.
        let pgid = pid;
        let label: Arc<str> = Arc::from(spec.resolved_label());

        if spec.priority == Priority::Background
            && let Err(error) = sys::set_group_nice(pgid, sys::BACKGROUND_NICE)
        {
            tracing::debug!(%label, pid, %error, "could not lower child priority");
        }

        let id = self.inner.spawned_total.fetch_add(1, Ordering::Relaxed);
        let buf = StderrBuf::new(
            spec.stderr_tail_bytes
                .unwrap_or(self.inner.config.stderr_tail_bytes),
            spec.private_stderr,
        );
        buf.ring.lock().probe = spec.stderr_probe;
        let (tx, rx) = watch::channel(None);
        let shared = Arc::new(ChildShared {
            pid,
            pgid,
            label: Arc::clone(&label),
            spawned: Instant::now(),
            stdin: Mutex::new(stdin),
            gate,
            exit: rx,
            stderr: Arc::clone(&buf),
        });

        // Register before the reaper can possibly finish, so removal can
        // never precede insertion.
        let mut deregister = Deregister {
            inner: Arc::clone(&self.inner),
            id,
            pid,
            orphan_token: None,
        };
        {
            #[cfg(all(test, unix))]
            if let Some(test) =
                test_admission.take_if(|test| test.point == crate::tests::SpawnPause::Registration)
            {
                test.pause();
            }
            &self.inner.children
        }
        .lock()
        .insert(id, Arc::clone(&shared));
        drop(admission);
        if self.inner.closing.load(Ordering::Acquire)
            && let Err(error) = shared.kill_tree()
        {
            tracing::warn!(pgid, %error, "could not kill process group");
        }
        deregister.orphan_token = self.inner.config.orphans.as_ref().and_then(|orphans| {
            #[cfg(all(test, unix))]
            if let Some(test) =
                test_admission.take_if(|test| test.point == crate::tests::SpawnPause::OrphanRecord)
            {
                test.pause();
            }
            shared.gate.while_open(|| {
                let mut record = OrphanRecord::for_pid(pid, pgid, label.to_string())
                    .with_program(spec.program.to_string_lossy());
                record.job_owned = cfg!(windows);
                orphans.record_with_token(record)
            })
        });
        let log = spec.log_stderr.then_some(label);
        let env = (stderr.is_some() && !buf.private).then(|| spec.into_owned().env);
        runtime.spawn(run_child(leader, stderr, buf, tx, deregister, log, env));
        tracing::debug!(label = %shared.label, pid, "spawned child");
        Ok(Child {
            shared,
            stdout,
            removal_generation,
        })
    }

    fn close_and_snapshot(&self) -> Vec<Arc<ChildShared>> {
        self.inner.closing.store(true, Ordering::Release);
        drop(self.inner.admission.try_write_for(ADMISSION_WAIT));
        self.snapshot()
    }

    fn snapshot(&self) -> Vec<Arc<ChildShared>> {
        self.inner.children.lock().values().cloned().collect()
    }

    /// Emergency stop for daemon exit. Refuses new spawns, waits up to 50 ms
    /// for admitted launches, then synchronously sends SIGKILL through the
    /// gates of the snapshot's children. Returns the count of successful
    /// kill requests, including no-ops for gates that already closed.
    pub fn kill_all_now(&self) -> usize {
        let victims = self.close_and_snapshot();
        let mut signalled = 0;
        for victim in victims {
            match victim.kill_tree() {
                Ok(()) => signalled += 1,
                Err(error) => {
                    tracing::warn!(pgid = victim.pgid, %error, "could not kill process group");
                }
            }
        }
        signalled
    }

    /// Wait one ladder budget (at least 50 ms) for admitted launches, then stop the snapshot's
    /// children concurrently with the ladder. Late registrations kill their
    /// own trees and are reaped outside the report. Finally flush the
    /// orphan registry. After this call the supervisor refuses new spawns
    /// ([`ProcError::ShuttingDown`]).
    ///
    /// Stdin pipes the caller took via [`Child::take_stdin`] cannot be closed
    /// from here; those children are stopped by SIGTERM/SIGKILL.
    pub async fn shutdown_all(&self, ladder: ShutdownLadder) -> ShutdownAllReport {
        self.inner.closing.store(true, Ordering::Release);
        if self.inner.admission.try_write().is_none() {
            let wait = ladder
                .grace_stdin
                .saturating_add(ladder.grace_term)
                .saturating_add(ladder.grace_kill)
                .max(ADMISSION_WAIT);
            let start = Instant::now();
            let inner = Arc::clone(&self.inner);
            let drain = tokio::task::spawn_blocking(move || {
                let remaining = wait.saturating_sub(start.elapsed());
                drop(inner.admission.try_write_for(remaining));
            });
            let _ = tokio::time::timeout(wait, drain).await;
        }
        let victims = self.snapshot();
        let mut report = ShutdownAllReport {
            total: victims.len(),
            ..ShutdownAllReport::default()
        };

        let mut set = JoinSet::new();
        for victim in victims {
            set.spawn(async move { victim.shutdown(ladder, || ()).await });
        }
        while let Some(joined) = set.join_next().await {
            match joined {
                Ok(Ok(outcome)) => match outcome.stage {
                    ShutdownStage::AlreadyExited => report.already_exited += 1,
                    ShutdownStage::StdinClosed => report.stdin_closed += 1,
                    ShutdownStage::Terminated => report.terminated += 1,
                    ShutdownStage::Killed => report.killed += 1,
                },
                Ok(Err(error)) => {
                    tracing::warn!(%error, "shutdown ladder failed");
                    report.failed += 1;
                }
                Err(error) => {
                    tracing::warn!(%error, "shutdown task panicked");
                    report.failed += 1;
                }
            }
        }
        if let Some(orphans) = &self.inner.config.orphans {
            orphans.flush().await;
        }
        report
    }
}

/// Removes a child from the registries when dropped (also if the reaper
/// task is cancelled or panics).
struct Deregister {
    inner: Arc<Inner>,
    id: u64,
    pid: u32,
    orphan_token: Option<RegistrationToken>,
}

impl Drop for Deregister {
    fn drop(&mut self) {
        self.inner.children.lock().remove(&self.id);
        if let (Some(orphans), Some(token)) = (&self.inner.config.orphans, self.orphan_token) {
            let _ = orphans.remove_with_token(self.pid, token);
        }
    }
}

/// One task per child: reaps the leader and drains stderr, so neither can
/// block the other (a full stderr pipe would otherwise stall the child).
async fn run_child(
    mut leader: Leader,
    mut stderr: Option<ChildStderr>,
    buf: Arc<StderrBuf>,
    tx: watch::Sender<Option<ExitResult>>,
    deregister: Deregister,
    log: Option<Arc<str>>,
    mut env: Option<EnvPolicy>,
) {
    let diagnostic = env.is_some();
    let mut chunk = vec![0u8; READ_BUF];
    let mut exit: Option<ExitResult> = None;
    let mut drain_deadline: Option<tokio::time::Instant> = None;

    loop {
        if exit.is_some() && stderr.is_none() {
            break;
        }
        tokio::select! {
            // The reap path closes the child's gate (and kills what the
            // leader left in its group) before it reaps the leader.
            res = leader.wait(), if exit.is_none() => {
                exit = Some(res.map_err(|e| e.kind()));
                #[cfg(all(test, unix))]
                if let Some(pause) = reaper::DRAIN.take() {
                    let _ = pause.await;
                }
                drain_deadline = Some(tokio::time::Instant::now() + POST_EXIT_DRAIN);
            }
            read = async {
                match stderr.as_mut() {
                    Some(s) => s.read(&mut chunk).await,
                    None => std::future::pending().await,
                }
            }, if stderr.is_some() => {
                match read {
                    Ok(0) => stderr = None,
                    Err(_) => {
                        buf.mark_truncated();
                        stderr = None;
                    }
                    Ok(n) => buf.push(&chunk[..n], env.take()),
                }
            }
            () = async {
                match drain_deadline {
                    Some(d) => tokio::time::sleep_until(d).await,
                    None => std::future::pending().await,
                }
            }, if drain_deadline.is_some() => {
                buf.mark_truncated();
                break;
            }
        }
    }
    #[cfg(windows)]
    leader.release_drain_job();
    if diagnostic && env.is_none() {
        let tail = buf.finish();
        if let Some(label) = log {
            tracing::debug!(target: STDERR_TARGET, child = %label, stderr = ?tail);
        }
    }
    // Deregister before publishing so that `wait()` returning implies the
    // supervisor no longer counts the child as live.
    drop(deregister);
    let _ = tx.send(Some(exit.unwrap_or(Err(io::ErrorKind::Other))));
}

#[cfg(unix)]
#[expect(unsafe_code, reason = "set signal dispositions before exec")]
fn configure_unix_spawn(command: &mut tokio::process::Command) {
    command.process_group(0);
    let signals = [libc::SIGHUP, libc::SIGINT, libc::SIGQUIT];
    // The parent's dispositions are read once, here.
    let needs_reset = signals.into_iter().any(|signal| {
        let mut action = std::mem::MaybeUninit::<libc::sigaction>::uninit();
        // SAFETY: The output pointer is valid and read only after sigaction succeeds.
        unsafe {
            libc::sigaction(signal, std::ptr::null(), action.as_mut_ptr()) != 0
                || action.assume_init().sa_sigaction == libc::SIG_IGN
        }
    });
    if !needs_reset {
        return;
    }
    // SAFETY: The hook calls only `reset_ignored_dispositions`, which uses
    // stack data and async-signal-safe libc functions.
    unsafe {
        command.pre_exec(move || reset_ignored_dispositions(signals));
    }
}

/// Sets the default disposition for each of `signals` that is ignored. A
/// signal with a handler is left as it is: exec clears a handler. It calls
/// only `sigemptyset` and `sigaction`, so it allocates nothing and is safe to
/// run between fork and exec.
///
/// # Errors
///
/// The operating system error of the first failing call.
#[cfg(unix)]
#[expect(unsafe_code, reason = "query and set signal dispositions")]
fn reset_ignored_dispositions(signals: [libc::c_int; 3]) -> io::Result<()> {
    for signal in signals {
        // SAFETY: Every pointer refers to a local that outlives the call, and
        // `current` is zeroed before sigaction fills it.
        unsafe {
            let mut current: libc::sigaction = std::mem::zeroed();
            if libc::sigaction(signal, std::ptr::null(), &raw mut current) != 0 {
                return Err(io::Error::last_os_error());
            }
            if current.sa_sigaction != libc::SIG_IGN {
                continue;
            }
            let mut action: libc::sigaction = std::mem::zeroed();
            action.sa_sigaction = libc::SIG_DFL;
            if libc::sigemptyset(&raw mut action.sa_mask) != 0
                || libc::sigaction(signal, &raw const action, std::ptr::null_mut()) != 0
            {
                return Err(io::Error::last_os_error());
            }
        }
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod spawn_tests {
    use super::{configure_unix_spawn, reset_ignored_dispositions};
    use std::mem::MaybeUninit;
    use std::process::Command;
    use std::ptr;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use crate::tests::{SpawnPause, pause_spawn};

    #[tokio::test]
    async fn stop_snapshot_includes_an_admitted_child() {
        let supervisor = super::Supervisor::new();
        let (resume, spawn) = pause_spawn(&supervisor, SpawnPause::Registration).await;
        let snapshot = tokio::task::spawn_blocking(move || {
            let ready = supervisor.inner.admission.try_write().is_some();
            let before_resume = ready.then(|| supervisor.close_and_snapshot());
            resume.send(()).unwrap();
            before_resume.unwrap_or_else(|| supervisor.close_and_snapshot())
        })
        .await
        .unwrap();
        let child = spawn.await.unwrap().unwrap();
        assert_eq!(snapshot.len(), 1, "expected one admitted child");
        assert_eq!(snapshot[0].pid, child.pid());
    }

    #[tokio::test]
    async fn stop_snapshot_proceeds_during_orphan_recording() {
        let dir = tempfile::tempdir().unwrap();
        let orphans = crate::OrphanRegistry::in_run_dir(dir.path()).unwrap();
        let supervisor = super::Supervisor::with_config(crate::SupervisorConfig {
            orphans: Some(orphans),
            ..crate::SupervisorConfig::default()
        });
        let (resume, spawn) = pause_spawn(&supervisor, SpawnPause::OrphanRecord).await;
        let ready = supervisor.inner.admission.try_write().is_some();
        let snapshot = ready.then(|| supervisor.close_and_snapshot());
        resume.send(()).unwrap();
        let child = spawn.await.unwrap().unwrap();
        let snapshot = snapshot.expect("expected stop snapshot during orphan recording");
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].pid, child.pid());
    }

    #[tokio::test]
    async fn closed_child_preserves_current_orphan_record() {
        let dir = tempfile::tempdir().unwrap();
        let orphans = crate::OrphanRegistry::in_run_dir(dir.path()).unwrap();
        let supervisor = super::Supervisor::with_config(crate::SupervisorConfig {
            orphans: Some(orphans.clone()),
            ..crate::SupervisorConfig::default()
        });
        let (resume, spawn) = pause_spawn(&supervisor, SpawnPause::OrphanRecord).await;
        let pid = supervisor.children()[0].pid;
        let current = crate::OrphanRecord {
            pid,
            pgid: pid,
            start_time: Some(20),
            label: "current".into(),
            program: "fixture".into(),
            spawned_at: 20,
            job_owned: false,
        };
        orphans.record(current.clone());
        resume.send(()).unwrap();
        let _child = spawn.await.unwrap().unwrap();
        orphans.flush().await;
        let stored = crate::OrphanRegistry::open(orphans.path())
            .unwrap()
            .inherited();
        assert_eq!(stored, [current], "expected current orphan record");
    }

    #[tokio::test]
    async fn emergency_stop_signals_children_during_graceful_shutdown() {
        let supervisor = super::Supervisor::new();
        let (resume, registered) = pause_spawn(&supervisor, SpawnPause::Registration).await;
        resume.send(()).unwrap();
        let _registered = registered.await.unwrap().unwrap();
        let (resume, spawn) = pause_spawn(&supervisor, SpawnPause::Registration).await;
        let graceful = supervisor.clone();
        let graceful = tokio::task::spawn_blocking(move || graceful.close_and_snapshot());
        let deadline = Duration::from_secs(1);
        let waiting = tokio::time::timeout(deadline, async {
            while !supervisor.inner.closing.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await;
        let mut emergency = tokio::task::spawn_blocking(move || supervisor.kill_all_now());
        let stopped = tokio::time::timeout(deadline, &mut emergency).await;
        resume.send(()).unwrap();
        if stopped.is_err() {
            emergency.await.unwrap();
        }
        let child = spawn.await.unwrap().unwrap();
        graceful.await.unwrap();
        waiting.unwrap();
        assert_eq!(
            stopped.ok().map(Result::unwrap),
            Some(1),
            "expected emergency stop before registration"
        );
        let gate = &child.shared.gate;
        assert!(
            gate.kill_requested.load(Ordering::Relaxed),
            "expected late child to request a kill"
        );
    }

    #[expect(unsafe_code, reason = "read signal dispositions with sigaction")]
    fn assert_dispositions(expected: libc::sighandler_t) {
        for signal in [libc::SIGHUP, libc::SIGINT, libc::SIGQUIT] {
            let mut action = MaybeUninit::<libc::sigaction>::uninit();
            // SAFETY: The output pointer is valid. A null input reads the disposition.
            let status = unsafe { libc::sigaction(signal, ptr::null(), action.as_mut_ptr()) };
            assert_eq!(status, 0, "read signal {signal}");
            // SAFETY: sigaction initialized the output on success.
            let disposition = unsafe { action.assume_init() }.sa_sigaction;
            assert_eq!(disposition, expected, "signal {signal}");
        }
    }

    extern "C" fn caught(_signal: libc::c_int) {}

    #[expect(unsafe_code, reason = "set a signal disposition with sigaction")]
    fn set_disposition(signal: libc::c_int, disposition: libc::sighandler_t) {
        // SAFETY: The action is zeroed and then initialized, and the pointers
        // are valid for the call.
        let status = unsafe {
            let mut action: libc::sigaction = std::mem::zeroed();
            action.sa_sigaction = disposition;
            libc::sigemptyset(&raw mut action.sa_mask);
            libc::sigaction(signal, &raw const action, ptr::null_mut())
        };
        assert_eq!(status, 0, "set signal {signal}");
    }

    #[expect(unsafe_code, reason = "read a signal disposition with sigaction")]
    fn disposition(signal: libc::c_int) -> libc::sighandler_t {
        let mut action = MaybeUninit::<libc::sigaction>::uninit();
        // SAFETY: The output pointer is valid. A null input reads the disposition.
        let status = unsafe { libc::sigaction(signal, ptr::null(), action.as_mut_ptr()) };
        assert_eq!(status, 0, "read signal {signal}");
        // SAFETY: sigaction initialized the output on success.
        unsafe { action.assume_init() }.sa_sigaction
    }

    #[test]
    fn reset_changes_only_ignored_dispositions() {
        const PHASE: &str = "FLEET_PROC_MIXED_DISPOSITION_TEST";
        const TEST: &str = "supervisor::spawn_tests::reset_changes_only_ignored_dispositions";
        if std::env::var(PHASE).as_deref() == Ok("helper") {
            // One ignored, one with a handler, one default; observed right
            // after the reset and before any exec.
            let handler = caught as *const () as libc::sighandler_t;
            set_disposition(libc::SIGHUP, libc::SIG_IGN);
            set_disposition(libc::SIGINT, handler);
            set_disposition(libc::SIGQUIT, libc::SIG_DFL);
            reset_ignored_dispositions([libc::SIGHUP, libc::SIGINT, libc::SIGQUIT]).unwrap();
            assert_eq!(disposition(libc::SIGHUP), libc::SIG_DFL);
            assert_eq!(disposition(libc::SIGINT), handler);
            assert_eq!(disposition(libc::SIGQUIT), libc::SIG_DFL);
            return;
        }
        let executable = std::env::current_exe().unwrap();
        let output = Command::new(executable)
            .args(["--exact", TEST])
            .env(PHASE, "helper")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}"
        );
    }

    #[test]
    fn spawned_child_has_default_terminal_signal_dispositions() {
        const PHASE: &str = "FLEET_PROC_DISPOSITION_TEST";
        const TEST: &str =
            "supervisor::spawn_tests::spawned_child_has_default_terminal_signal_dispositions";
        let phase = std::env::var(PHASE);
        if phase.as_deref() == Ok("child") {
            assert_dispositions(libc::SIG_DFL);
            return;
        }
        let executable = std::env::current_exe().unwrap();
        let output = if phase.as_deref() == Ok("parent") {
            assert_dispositions(libc::SIG_IGN);
            let mut command = tokio::process::Command::new(executable);
            configure_unix_spawn(&mut command);
            command
                .as_std_mut()
                .args(["--exact", TEST])
                .env(PHASE, "child")
                .output()
        } else {
            Command::new("/bin/sh")
                .args(["-c", "trap '' HUP INT QUIT; exec \"$@\"", "sh"])
                .arg(executable)
                .args(["--exact", TEST])
                .env(PHASE, "parent")
                .output()
        }
        .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}"
        );
    }
}

#[cfg(test)]
mod busy_tests {
    use super::*;

    #[test]
    fn registration_not_found_is_not_a_spawn_failure() {
        let error = start_with_retry(
            &mut Command::new("fake-app-server"),
            None,
            &[],
            |_| Ok(()),
            |()| Err::<(), _>(io::ErrorKind::NotFound.into()),
            |_| {},
        )
        .unwrap_err();
        assert!(matches!(error, ProcError::Registration(_)));
    }

    #[test]
    fn app_server_policy_is_locked_only_for_start_and_refreshed_after_backoff() {
        const NAME: &str = "OPENAI_FLEET_TEST_START_RETRY";
        let removals = RwLock::new(BTreeSet::new());
        let mut cmd = Command::new("fake-app-server");
        cmd.env(NAME, "obvious-fake-value");
        let mut attempts = Vec::new();
        let ((), generation) = start_with_retry(
            &mut cmd,
            Some(&removals),
            &[],
            |cmd| {
                let removed = cmd
                    .as_std()
                    .get_envs()
                    .any(|(name, value)| name == NAME && value.is_none());
                attempts.push((removed, removals.try_write().is_none()));
                if attempts.len() == 1 {
                    Err(io::ErrorKind::ExecutableFileBusy.into())
                } else {
                    Ok(())
                }
            },
            |()| {
                assert!(
                    removals.try_write().is_some(),
                    "policy lock must be released before pipe registration"
                );
                Ok(())
            },
            |_| assert!(removals.try_write().unwrap().insert(NAME.into())),
        )
        .unwrap();
        assert_eq!(attempts, [(false, true), (true, true)]);
        assert_eq!(generation, 1);
    }

    #[test]
    fn a_busy_executable_is_tried_again_until_it_frees_up() {
        let mut calls = 0;
        let result = retry_busy(
            || {
                calls += 1;
                if calls < 3 {
                    Err(io::Error::from(io::ErrorKind::ExecutableFileBusy))
                } else {
                    Ok(calls)
                }
            },
            |_| {},
        );
        assert_eq!(result.unwrap(), 3);
    }

    #[test]
    fn a_busy_executable_gives_up_after_the_last_pause() {
        let mut calls = 0;
        let result: io::Result<()> = retry_busy(
            || {
                calls += 1;
                Err(io::Error::from(io::ErrorKind::ExecutableFileBusy))
            },
            |_| {},
        );
        assert_eq!(
            result.unwrap_err().kind(),
            io::ErrorKind::ExecutableFileBusy
        );
        assert_eq!(calls, BUSY_BACKOFF.len() + 1);
    }

    #[test]
    fn other_spawn_errors_are_not_retried() {
        let mut calls = 0;
        let result: io::Result<()> = retry_busy(
            || {
                calls += 1;
                Err(io::Error::from(io::ErrorKind::NotFound))
            },
            |_| {},
        );
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::NotFound);
        assert_eq!(calls, 1);
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn windows_drain_keeps_job_handle_until_stderr_finishes_or_aborts() {
        use crate::gate::Gate;
        use std::io::Write as _;
        use std::os::windows::{io::OwnedHandle, process::CommandExt as _};
        use std::process::{Command as StdCmd, Stdio};
        let mut cmd = StdCmd::new(std::env::current_exe().unwrap());
        cmd.args(["--exact", "__fleet_proc_noop__"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(0x0800_0000);
        for mode in 0..3u64 {
            let job = Arc::new(crate::win_job::JobHandle::create().unwrap());
            let gate = Arc::new(Gate::with_job(0, Arc::clone(&job)));
            let leader =
                crate::win_job::WindowsLeader::new(cmd.spawn().unwrap().into(), Arc::clone(&gate))
                    .unwrap();
            let (r, mut w) = std::io::pipe().unwrap();
            let err = ChildStderr::from_std(OwnedHandle::from(r).into()).unwrap();
            let (buf, (tx, mut rx)) = (StderrBuf::new(1024, false), watch::channel(None));
            let sup = Supervisor::new();
            let dereg = Deregister {
                inner: Arc::clone(&sup.inner),
                id: mode,
                pid: 0,
                orphan_token: None,
            };
            let t = tokio::spawn(run_child(
                Leader::Windows(leader),
                Some(err),
                Arc::clone(&buf),
                tx,
                dereg,
                None,
                None,
            ));
            let end = tokio::time::Instant::now() + Duration::from_secs(5);
            while gate.is_open() {
                assert!(tokio::time::Instant::now() < end);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(Arc::strong_count(&job), 2);
            if mode == 2 {
                t.abort();
            } else {
                let hold = sup.inner.children.lock();
                if mode == 0 {
                    w.write_all(b"tail\n").unwrap();
                    drop(w);
                }
                while Arc::strong_count(&job) != 1 {
                    assert!(tokio::time::Instant::now() < end);
                    std::thread::sleep(Duration::from_millis(5));
                }
                assert!(!rx.has_changed().unwrap() && !t.is_finished());
                drop(hold);
                rx.changed().await.unwrap();
                assert!(Arc::strong_count(&job) == 1 && (mode != 0 || buf.tail().contains("tail")));
            }
            let _ = t.await;
            assert_eq!(Arc::strong_count(&job), 1);
        }
    }
}
