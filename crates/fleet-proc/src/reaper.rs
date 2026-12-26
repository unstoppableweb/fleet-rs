//! How a spawned leader is waited for and reaped.
//!
//! [`start`] only spawns the child. [`register`] sets up its stdio pipes and
//! returns a [`Leader`] whose `wait` resolves when it exits.
//!
//! - **portable** (every Unix; `ReaperKind::Tokio` names it): fleet holds the
//!   `std::process::Child` and learns of the exit without reaping it. On
//!   Linux that is one `pidfd` per child (the only one: tokio never sees the
//!   child), so O(1) per exit. Without a `pidfd` (macOS with
//!   `FLEET_PROC_REAPER=tokio`, Linux before 5.3) every child waits for
//!   `SIGCHLD` and then checks *itself* with `waitid(WNOHANG | WNOWAIT)`, so
//!   one child exiting costs one syscall for **every** supervised child
//!   (O(children) per exit, O(n^2) under churn; measured in
//!   `docs/perf/scale.md` for tokio's equivalent path). Other targets use
//!   `tokio::process`.
//! - **kqueue** (macOS, the default there): one process-wide thread blocks in
//!   `kevent(2)` on `EVFILT_PROC | NOTE_EXIT` registrations, one per child.
//!   An exit wakes exactly the thread that reaps exactly that child and
//!   completes exactly that child's waiter: O(1) per exit, no `SIGCHLD`
//!   involved, no matter how many children are alive.
//!
//! Select with [`ReaperKind`] (`FLEET_PROC_REAPER=tokio` forces the portable
//! path, which is how the before/after numbers are reproduced).
//!
//! Both close the child's [`Gate`] (and sweep its group) after the leader
//! exited and *before* they reap it, so no signal can reach a recycled pid.
//! The reap is fleet's own `wait`/`try_wait`, always after the gate closed.

use std::io;
use std::process::ExitStatus;
use std::sync::Arc;
#[cfg(unix)]
use std::sync::LazyLock;
#[cfg(unix)]
use std::time::Duration;

#[cfg(unix)]
use parking_lot::{Condvar, Mutex};

#[cfg(not(windows))]
use tokio::process::Command;
use tokio::process::{ChildStderr, ChildStdin, ChildStdout};
use tokio::sync::oneshot;

use crate::gate::Gate;

/// Which implementation reaps leaders.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ReaperKind {
    /// The best one for the platform: kqueue `EVFILT_PROC` on macOS,
    /// `RegisterWaitForSingleObject` with Job Objects on Windows, and the
    /// portable path (`pidfd` on Linux) elsewhere. Falls back to the
    /// portable path if the kqueue reaper cannot start.
    #[default]
    Auto,
    /// Always the portable path (`SIGCHLD`-driven on macOS). Named for the
    /// `tokio::process` path it replaced (ignored on Windows).
    Tokio,
    #[cfg(feature = "test-support")]
    FailRegistration,
    #[cfg(feature = "test-support")]
    MissingStdout,
}

impl ReaperKind {
    /// [`ReaperKind::Tokio`] when `FLEET_PROC_REAPER=tokio`, else
    /// [`ReaperKind::Auto`]. Read on every call; cheap.
    #[must_use]
    pub fn from_env() -> Self {
        match std::env::var_os("FLEET_PROC_REAPER") {
            Some(v) if v.eq_ignore_ascii_case("tokio") => Self::Tokio,
            _ => Self::Auto,
        }
    }
}

/// A freshly spawned leader and its pipes.
pub(crate) struct Spawned {
    pub(crate) pid: u32,
    /// The only way to signal the child (see [`Gate`]).
    pub(crate) gate: Arc<Gate>,
    pub(crate) leader: Leader,
    pub(crate) stdin: Option<ChildStdin>,
    pub(crate) stdout: Option<ChildStdout>,
    pub(crate) stderr: Option<ChildStderr>,
}

#[cfg(all(test, unix))]
pub(crate) fn spawn_fixture() -> Spawned {
    let gate = Arc::new(Gate::new(0));
    gate.close();
    Spawned {
        pid: 0,
        gate,
        leader: Leader::Fixture,
        stdin: None,
        stdout: None,
        stderr: None,
    }
}

/// Waits for the leader to exit (and reaps it).
pub(crate) enum Leader {
    #[cfg(all(test, unix))]
    Fixture,
    #[cfg(unix)]
    Polled(PolledLeader),
    #[cfg(windows)]
    Windows(crate::win_job::WindowsLeader),
    #[cfg(not(any(unix, windows)))]
    Tokio(TokioLeader),
    #[cfg(target_os = "macos")]
    Kqueue(kqueue::Waiter),
}

impl Leader {
    /// Resolves with the exit status once the leader was reaped. Cancel-safe.
    pub(crate) async fn wait(&mut self) -> io::Result<ExitStatus> {
        match self {
            #[cfg(all(test, unix))]
            Self::Fixture => std::future::pending().await,
            #[cfg(unix)]
            Self::Polled(leader) => leader.wait().await,
            #[cfg(windows)]
            Self::Windows(leader) => leader.wait().await,
            #[cfg(not(any(unix, windows)))]
            Self::Tokio(leader) => leader.wait().await,
            #[cfg(target_os = "macos")]
            Self::Kqueue(waiter) => waiter.wait().await,
        }
    }

    /// Releases the Windows Job Object retained during post-exit stderr drain.
    #[cfg(windows)]
    pub(crate) fn release_drain_job(&mut self) {
        let Self::Windows(leader) = self;
        leader.release_drain_job();
    }
}

/// A leader on the portable path: fleet holds the `std` child and reaps it
/// itself, only after its gate closed.
#[cfg(unix)]
pub(crate) struct PolledLeader {
    /// `None` once reaped: nothing is left to kill or reap.
    child: Option<RawChild>,
    gate: Arc<Gate>,
    exit: exit_watch::ExitWatch,
}

#[cfg(unix)]
impl PolledLeader {
    async fn wait(&mut self) -> io::Result<ExitStatus> {
        loop {
            match self.exit.exited().await {
                exit_watch::Exit::Exited => self.gate.sweep_and_close(),
                exit_watch::Exit::NotOurs => self.gate.close(),
            }
            let Some(child) = self.child.as_mut() else {
                return Err(io::Error::other("the leader was already reaped"));
            };
            // The gate is closed: only now is the leader reaped. No await
            // between the two, so a cancelled `wait` cannot split them.
            match child.try_wait() {
                // Exited per `waitid` but not reapable yet: look again soon.
                Ok(None) => tokio::time::sleep(std::time::Duration::from_millis(5)).await,
                done => {
                    self.child = None;
                    return done.and_then(|status| {
                        status.ok_or_else(|| io::Error::other("no exit status"))
                    });
                }
            }
        }
    }
}

#[cfg(unix)]
impl Drop for PolledLeader {
    /// The reaper task is gone (runtime teardown) before the leader was
    /// reaped: kill its group while it is unreaped, close the gate, then kill
    /// the leader through its own handle if ownership is confirmed. The
    /// persistent reaper polls until the child can be reaped.
    fn drop(&mut self) {
        let Some(child) = self.child.take() else {
            return;
        };
        let owned = self.gate.kill_and_close();
        reap_dropped_child(child, owned);
    }
}

#[cfg(unix)]
type ReapWorker = Box<dyn FnOnce() + Send>;

#[cfg(unix)]
#[derive(Default)]
struct ReapQueue {
    pending: Vec<RawChild>,
    alive: bool,
    closed: bool,
}

#[cfg(unix)]
#[derive(Default)]
struct ReapHub {
    queue: Mutex<ReapQueue>,
    wake: Condvar,
    #[cfg(test)]
    after_poll: Mutex<Option<ReapWorker>>,
}

#[cfg(unix)]
static REAP_HUB: LazyLock<Arc<ReapHub>> = LazyLock::new(|| Arc::new(ReapHub::default()));

/// Returns whether a child must stay parked after `try_wait()`: reaped
/// (`Ok(Some)`) and confirmed `ECHILD` drop the handle, while still-running
/// (`Ok(None)`) and inconclusive wait errors retain it for retry.
#[cfg(unix)]
fn keep_after_try_wait(result: &io::Result<Option<ExitStatus>>) -> bool {
    match result {
        Ok(Some(_)) => false,
        Ok(None) => true,
        Err(err) => err.raw_os_error() != Some(rustix::io::Errno::CHILD.raw_os_error()),
    }
}

#[cfg(unix)]
impl ReapHub {
    fn enqueue(
        self: &Arc<Self>,
        child: RawChild,
        owned: bool,
        start: impl FnOnce(ReapWorker) -> io::Result<()>,
    ) {
        let mut queue = self.queue.lock();
        queue.pending.push(child);
        self.wake.notify_one();
        if queue.alive {
            return;
        }

        let hub = Arc::clone(self);
        match start(Box::new(move || reap_loop(&hub))) {
            Ok(()) => queue.alive = true,
            Err(error) => {
                let inline = if owned { queue.pending.pop() } else { None };
                drop(queue);
                tracing::warn!(%error, "could not start dropped-child reaper");
                if let Some(mut child) = inline {
                    let _ = child.wait();
                }
            }
        }
    }
}

#[cfg(unix)]
fn reap_loop(hub: &ReapHub) {
    struct AliveGuard<'a>(parking_lot::MutexGuard<'a, ReapQueue>);
    impl Drop for AliveGuard<'_> {
        fn drop(&mut self) {
            // Clear liveness before unlocking, including on unwind.
            self.0.alive = false;
        }
    }

    let mut alive = AliveGuard(hub.queue.lock());
    let queue = &mut alive.0;
    loop {
        queue
            .pending
            .retain_mut(|child| keep_after_try_wait(&child.try_wait()));
        #[cfg(test)]
        if let Some(after_poll) = hub.after_poll.lock().take() {
            after_poll();
        }
        if queue.pending.is_empty() {
            if queue.closed {
                return;
            }
            hub.wake.wait(queue);
        } else {
            hub.wake.wait_for(queue, Duration::from_millis(25));
        }
    }
}

#[cfg(unix)]
fn reap_with(
    hub: &Arc<ReapHub>,
    mut child: RawChild,
    owned: bool,
    start: impl FnOnce(ReapWorker) -> io::Result<()>,
) {
    if owned {
        let _ = child.process.kill();
    }
    if keep_after_try_wait(&child.try_wait()) {
        hub.enqueue(child, owned, start);
    }
}

#[cfg(unix)]
fn reap_dropped_child(child: RawChild, owned: bool) {
    reap_with(&REAP_HUB, child, owned, |run| {
        std::thread::Builder::new()
            .name("fleet-proc-reap".into())
            .spawn(run)
            .map(drop)
    });
}

/// Kills a confirmed owned child through its handle after the gate closed,
/// then reaps it.
#[cfg(unix)]
fn kill_and_reap(mut child: RawChild) {
    let _ = child.process.kill();
    let _ = child.wait();
}

/// A leader on targets without the portable or Windows Job Object path.
#[cfg(not(any(unix, windows)))]
pub(crate) struct TokioLeader {
    child: tokio::process::Child,
    gate: Arc<Gate>,
}

#[cfg(not(any(unix, windows)))]
impl TokioLeader {
    async fn wait(&mut self) -> io::Result<ExitStatus> {
        // No signals exist here (`sys` returns `Unsupported`).
        self.gate.close();
        self.child.wait().await
    }
}

#[cfg(unix)]
mod exit_watch {
    //! Learns that a leader exited *without* reaping it.

    use std::time::Duration;

    use rustix::io::Errno;
    use rustix::process::{Pid, WaitId, WaitIdOptions, waitid};

    /// Longest wait between two looks when no wake-up source works.
    const BACKSTOP: Duration = Duration::from_secs(1);

    /// What [`ExitWatch::exited`] learned.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) enum Exit {
        /// The leader exited and is not reaped yet: its zombie holds the
        /// pid and the group id.
        Exited,
        /// `ECHILD`: the pid is not an unreaped child of ours (something
        /// else reaped it), so it may already be recycled. A running child
        /// of ours never answers this.
        NotOurs,
    }

    /// Decides from one `waitid(WEXITED | WNOHANG | WNOWAIT)` answer: `None`
    /// means look again later. Any error other than `ECHILD` leaves the
    /// state unknown, and an unknown state is never taken for an exit.
    pub(super) fn classify(answer: rustix::io::Result<bool>) -> Option<Exit> {
        match answer {
            Ok(true) => Some(Exit::Exited),
            Err(Errno::CHILD) => Some(Exit::NotOurs),
            Ok(false) | Err(_) => None,
        }
    }

    pub(super) struct ExitWatch {
        pid: Option<Pid>,
        /// Readable once the leader exited (Linux 5.3+).
        #[cfg(target_os = "linux")]
        pidfd: Option<tokio::io::unix::AsyncFd<std::os::fd::OwnedFd>>,
        /// Fallback wake-up: any child's exit. O(children) per exit, as
        /// tokio's own `SIGCHLD` reaping is.
        sigchld: Option<tokio::signal::unix::Signal>,
    }

    /// A `pidfd` for `pid` (our unreaped child, so the pid cannot be
    /// recycled under it), registered with the runtime. `None` before Linux
    /// 5.3 or when registration fails.
    #[cfg(target_os = "linux")]
    #[expect(
        unsafe_code,
        reason = "tokio's only non-deprecated way to watch a raw fd is the unsafe `AsyncFd::register`"
    )]
    pub(super) fn watch_pidfd(pid: Pid) -> Option<tokio::io::unix::AsyncFd<std::os::fd::OwnedFd>> {
        let fd = rustix::process::pidfd_open(pid, rustix::process::PidfdFlags::empty()).ok()?;
        // SAFETY: invariant: the pidfd is owned and outlives the
        // registration. `register` needs the fd to stay open and to be the
        // same fd for the whole life of the `AsyncFd`. The `AsyncFd` takes
        // the `OwnedFd` by value, so nothing else can close it; `OwnedFd`
        // closes it only when the `AsyncFd` drops it, after the
        // deregistration, and `as_raw_fd` always returns that same fd.
        // `pidfd_watch_keeps_its_owned_fd` (below) checks it.
        unsafe { tokio::io::unix::AsyncFd::register(fd) }.ok()
    }

    impl ExitWatch {
        /// Must be called inside a tokio runtime, right after the spawn.
        pub(super) fn new(raw: u32) -> Self {
            let pid = i32::try_from(raw).ok().and_then(Pid::from_raw);
            #[cfg(target_os = "linux")]
            let pidfd = pid.and_then(watch_pidfd);
            #[cfg(target_os = "linux")]
            let need_sigchld = pidfd.is_none();
            #[cfg(not(target_os = "linux"))]
            let need_sigchld = true;
            let sigchld = need_sigchld
                .then(|| tokio::signal::unix::signal(tokio::signal::unix::SignalKind::child()).ok())
                .flatten();
            Self {
                pid,
                #[cfg(target_os = "linux")]
                pidfd,
                sigchld,
            }
        }

        /// Resolves once the leader exited (or is known not to be an
        /// unreaped child of ours). Never resolves on an unknown state: an
        /// error other than `ECHILD` is logged and looked at again, and the
        /// gate stays open meanwhile. Cancel-safe.
        pub(super) async fn exited(&mut self) -> Exit {
            let Some(pid) = self.pid else {
                // Not a pid we could ever signal (see `sys::valid_pid`).
                return Exit::NotOurs;
            };
            #[cfg(target_os = "linux")]
            if let Some(fd) = &self.pidfd {
                // Readiness stays set once the leader exited; the look below
                // confirms it.
                let _ = fd.readable().await;
            }
            loop {
                let options = WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT;
                let answer = waitid(WaitId::Pid(pid), options).map(|status| status.is_some());
                if let Some(exit) = classify(answer) {
                    return exit;
                }
                if let Err(error) = answer
                    && error != Errno::INTR
                {
                    tracing::warn!(
                        pid = pid.as_raw_nonzero().get(),
                        %error,
                        "cannot read whether a child exited; its gate stays open, looking again"
                    );
                }
                let open = if let Some(signal) = self.sigchld.as_mut() {
                    tokio::select! {
                        got = signal.recv() => got.is_some(),
                        () = tokio::time::sleep(BACKSTOP) => true,
                    }
                } else {
                    tokio::time::sleep(BACKSTOP).await;
                    true
                };
                if !open {
                    // The signal driver is gone: the backstop alone remains.
                    self.sigchld = None;
                }
            }
        }
    }

    #[cfg(test)]
    mod tests {
        //! Decisions and invariants only: nothing here sends a signal.

        use super::*;

        #[test]
        fn only_a_confirmed_exit_or_echild_ends_the_watch() {
            assert_eq!(classify(Ok(true)), Some(Exit::Exited));
            assert_eq!(classify(Err(Errno::CHILD)), Some(Exit::NotOurs));
            assert_eq!(classify(Ok(false)), None, "still running");
            for error in [Errno::INTR, Errno::INVAL, Errno::FAULT, Errno::NOSYS] {
                assert_eq!(
                    classify(Err(error)),
                    None,
                    "{error}: unknown is not an exit"
                );
            }
        }

        /// The `SAFETY` invariant of `watch_pidfd`: the `AsyncFd` owns its
        /// pidfd, which stays open and the same while registered, and the
        /// registration works (readiness at the child's exit).
        #[cfg(target_os = "linux")]
        #[tokio::test]
        async fn pidfd_watch_keeps_its_owned_fd() {
            use std::os::fd::AsRawFd as _;

            let mut child = tokio::process::Command::new("sh")
                .args(["-c", "read _"])
                .stdin(std::process::Stdio::piped())
                .spawn()
                .expect("spawn sh");
            let raw = child.id().expect("pid");
            let pid = Pid::from_raw(i32::try_from(raw).expect("pid fits")).expect("pid > 0");
            let watch = watch_pidfd(pid).expect("pidfd on a CI kernel");
            let fd = watch.as_raw_fd();
            assert_eq!(watch.get_ref().as_raw_fd(), fd, "the same fd it registered");
            assert!(
                rustix::io::fcntl_getfd(watch.get_ref()).is_ok(),
                "open while registered"
            );
            // The child exits on its own when its stdin closes.
            drop(child.stdin.take());
            let _ready = tokio::time::timeout(Duration::from_secs(10), watch.readable())
                .await
                .expect("readable at the exit")
                .expect("registered");
            assert_eq!(watch.get_ref().as_raw_fd(), fd, "still the same fd");
            assert!(
                rustix::io::fcntl_getfd(watch.get_ref()).is_ok(),
                "still open"
            );
            child.wait().await.expect("reap");
        }
    }
}

#[derive(Debug)]
pub struct Started {
    pub pid: u32,
    pub start: Option<crate::StartTime>,
    pub reaped: oneshot::Receiver<ExitStatus>,
}

#[cfg(unix)]
pub(crate) struct RawChild {
    process: std::process::Child,
    proof: Option<oneshot::Sender<ExitStatus>>,
}

#[cfg(unix)]
impl RawChild {
    fn new(process: std::process::Child, notify: Option<oneshot::Sender<Started>>) -> Self {
        let proof = notify.map(|notify| {
            let (proof, reaped) = oneshot::channel();
            let pid = process.id();
            let start = crate::process_start_time(pid);
            let _ = notify.send(Started { pid, start, reaped });
            proof
        });
        Self { process, proof }
    }

    fn id(&self) -> u32 {
        self.process.id()
    }

    fn report(&mut self, status: Option<ExitStatus>) {
        if let Some(status) = status
            && let Some(proof) = self.proof.take()
        {
            let _ = proof.send(status);
        }
    }

    fn wait(&mut self) -> io::Result<ExitStatus> {
        let status = self.process.wait()?;
        self.report(Some(status));
        Ok(status)
    }

    fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        let status = self.process.try_wait()?;
        self.report(status);
        Ok(status)
    }
}

#[cfg(not(any(unix, windows)))]
type RawChild = tokio::process::Child;

/// Starts the child without registering its pipes or waiting for its exit.
#[cfg(not(windows))]
pub(crate) fn start(
    cmd: &mut Command,
    notify: &mut Option<oneshot::Sender<Started>>,
) -> io::Result<RawChild> {
    #[cfg(unix)]
    return Ok(RawChild::new(cmd.as_std_mut().spawn()?, notify.take()));
    #[cfg(not(unix))]
    {
        let _ = notify;
        cmd.spawn()
    }
}

/// Registers the pipes and arranges for the child's exit to be observed.
/// Must be called inside a Tokio runtime and without the environment lock.
#[cfg(not(windows))]
pub(crate) fn register(child: RawChild, kind: ReaperKind) -> io::Result<Spawned> {
    #[cfg(all(unix, feature = "test-support"))]
    if let ReaperKind::FailRegistration | ReaperKind::MissingStdout = kind
        && child.proof.is_some()
    {
        let mut child = child;
        if let Some(mut pipe) = child.process.stdout.take() {
            let _ = std::io::copy(&mut pipe, &mut std::io::sink());
        }
        FAIL_PIPE.set(kind == ReaperKind::FailRegistration);
        return register_polled(child);
    }
    #[cfg(target_os = "macos")]
    if kind == ReaperKind::Auto
        && let Some(reaper) = kqueue::global()
    {
        return kqueue::register(child, reaper);
    }
    let _ = kind;
    register_polled(child)
}

/// The child's pipes, wrapped for tokio.
#[cfg(unix)]
type Pipes = (Option<ChildStdin>, Option<ChildStdout>, Option<ChildStderr>);

#[cfg(unix)]
fn cleanup_registration(mut child: RawChild, owned: bool) {
    if child.proof.is_some() {
        reap_dropped_child(child, owned);
    } else if owned {
        kill_and_reap(child);
    } else if keep_after_try_wait(&child.try_wait()) {
        reap_dropped_child(child, false);
    }
}

#[cfg(unix)]
#[test]
fn registration_cleanup_respects_ownership() {
    use crate::sys::{ChildState, child_state, owned_by_handle};
    use std::process::{Command, Stdio};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    for state in [ChildState::Running, ChildState::Unknown] {
        let mut child = Command::new("/bin/cat")
            .stdin(Stdio::piped())
            .spawn()
            .expect("start fixture");
        let pid = child.id();
        let stdin = child.stdin.take().expect("hold stdin open");
        let (done, finished) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            cleanup_registration(RawChild::new(child, None), owned_by_handle(state));
            let _ = done.send(child_state(pid));
        });
        let observed = finished.recv_timeout(Duration::from_secs(1));
        if observed.is_err() {
            drop(stdin);
            let _ = worker.join();
            panic!("cleanup blocked on unknown ownership");
        }
        worker.join().expect("cleanup thread");
        let observed = observed.expect("cleanup thread exited before sending state");
        if state == ChildState::Running {
            drop(stdin);
            assert_eq!(observed, ChildState::NotOurs);
        } else {
            assert_eq!(observed, ChildState::Running);
            drop(stdin);
            let deadline = Instant::now() + Duration::from_secs(2);
            while child_state(pid) != ChildState::NotOurs && Instant::now() < deadline {
                std::thread::yield_now();
            }
            assert_eq!(
                child_state(pid),
                ChildState::NotOurs,
                "unknown-ownership child must be reaped without caller wait()"
            );
        }
    }
}

#[cfg(test)]
#[cfg(unix)]
fn deferred_fixture() -> (RawChild, std::process::ChildStdin) {
    let mut child = std::process::Command::new("/bin/cat")
        .stdin(std::process::Stdio::piped())
        .spawn()
        .expect("start fixture");
    let stdin = child.stdin.take().expect("hold stdin open");
    (RawChild::new(child, None), stdin)
}

#[cfg(unix)]
#[test]
fn isolated_reaper_falls_back_when_worker_cannot_start() {
    use crate::sys::{ChildState, child_state};
    use std::sync::mpsc;

    let (child, stdin) = deferred_fixture();
    let pid = child.id();
    let (done, finished) = mpsc::channel();
    let hub = Arc::new(ReapHub::default());
    let failed = Arc::clone(&hub);
    let worker = std::thread::spawn(move || {
        let fail = |_: ReapWorker| Err(io::ErrorKind::Other.into());
        let (mut owned, _input) = deferred_fixture();
        let owned_pid = owned.id();
        owned.process.kill().unwrap();
        // Exercise enqueue directly: the fast path might reap the killed child.
        failed.enqueue(owned, true, fail);
        assert_eq!(child_state(owned_pid), ChildState::NotOurs);
        reap_with(&failed, child, false, fail);
        let _ = done.send(child_state(pid));
    });
    let observed = finished.recv_timeout(Duration::from_secs(2));
    if observed.is_err() {
        drop(stdin);
        let _ = worker.join();
        panic!("unowned fallback blocked on live child");
    }
    worker.join().expect("fallback thread");
    assert_eq!(observed.unwrap(), ChildState::Running);
    let mut queue = hub.queue.lock();
    assert!(!queue.alive);
    assert_eq!(queue.pending.len(), 1);
    let mut child = queue.pending.pop().unwrap();
    drop(queue);
    drop(stdin);
    assert_eq!(child.wait().unwrap().code(), Some(0));
}

#[cfg(unix)]
#[test]
fn isolated_reaper_recovers_from_active_worker_unwind() {
    use crate::sys::{ChildState, child_state};
    use std::sync::mpsc;
    use std::time::Instant;

    let hub = Arc::new(ReapHub::default());
    let (polled, observed) = mpsc::channel();
    *hub.after_poll.lock() = Some(Box::new(move || {
        polled.send(()).unwrap();
        panic!("injected reaper unwind after polling");
    }));

    let (child, stdin) = deferred_fixture();
    let pid = child.id();
    let mut worker = None;
    reap_with(&hub, child, false, |run| {
        worker = Some(std::thread::spawn(run));
        Ok(())
    });
    observed
        .recv_timeout(Duration::from_secs(2))
        .expect("first worker polled the deferred child");
    assert!(worker.take().unwrap().join().is_err());
    {
        let queue = hub.queue.lock();
        assert!(!queue.alive);
        assert_eq!(queue.pending.len(), 1);
    }
    assert_eq!(child_state(pid), ChildState::Running);

    let (polled, observed) = mpsc::channel();
    *hub.after_poll.lock() = Some(Box::new(move || polled.send(()).unwrap()));
    let (trigger, trigger_input) = deferred_fixture();
    let trigger_pid = trigger.id();
    reap_with(&hub, trigger, false, |run| {
        worker = Some(std::thread::spawn(run));
        Ok(())
    });
    let worker = worker.expect("second worker started");
    observed
        .recv_timeout(Duration::from_secs(2))
        .expect("replacement worker polled the deferred children");
    drop(stdin);
    drop(trigger_input);

    let deadline = Instant::now() + Duration::from_secs(2);
    while child_state(pid) != ChildState::NotOurs || child_state(trigger_pid) != ChildState::NotOurs
    {
        assert!(
            Instant::now() < deadline,
            "replacement reaper did not drain"
        );
        std::thread::yield_now();
    }
    hub.queue.lock().closed = true;
    hub.wake.notify_one();
    while !worker.is_finished() {
        assert!(Instant::now() < deadline, "replacement reaper did not exit");
        std::thread::yield_now();
    }
    worker.join().expect("replacement reaper");
    assert!(!hub.queue.lock().alive);
}

#[cfg(unix)]
#[test]
fn non_echild_wait_error_retains_handle() {
    let eintr = io::Error::from_raw_os_error(rustix::io::Errno::INTR.raw_os_error());
    let echild = io::Error::from_raw_os_error(rustix::io::Errno::CHILD.raw_os_error());
    assert!(
        keep_after_try_wait(&Err(eintr)),
        "non-ECHILD wait error must retain child handle"
    );
    assert!(
        !keep_after_try_wait(&Err(echild)),
        "confirmed ECHILD should drop child handle"
    );
}

#[cfg(all(any(test, feature = "test-support"), unix))]
thread_local! {
    pub(crate) static FAIL_PIPE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    #[cfg(test)]
    pub(crate) static DRAIN: std::cell::Cell<Option<oneshot::Receiver<()>>> = const { std::cell::Cell::new(None) };
}

#[cfg(unix)]
fn register_pipes(mut child: RawChild) -> io::Result<(RawChild, Pipes)> {
    // Wrapping the pipes registers them with the reactor and can fail; the
    // child must not be left running unwatched when it does.
    let stdin = child.process.stdin.take();
    let stdout = child.process.stdout.take();
    let stderr = child.process.stderr.take();
    let pipes = (|| -> io::Result<Pipes> {
        #[cfg(any(test, feature = "test-support"))]
        if FAIL_PIPE.replace(false) {
            return Err(io::ErrorKind::Other.into());
        }
        Ok((
            stdin.map(ChildStdin::from_std).transpose()?,
            stdout.map(ChildStdout::from_std).transpose()?,
            stderr.map(ChildStderr::from_std).transpose()?,
        ))
    })();
    match pipes {
        Ok(pipes) => Ok((child, pipes)),
        Err(error) => {
            let owned = Gate::new(child.id()).kill_and_close();
            cleanup_registration(child, owned);
            Err(error)
        }
    }
}

#[cfg(unix)]
fn register_polled(child: RawChild) -> io::Result<Spawned> {
    let (child, (stdin, stdout, stderr)) = register_pipes(child)?;
    let pid = child.id();
    let gate = Arc::new(Gate::new(pid));
    Ok(Spawned {
        pid,
        gate: Arc::clone(&gate),
        leader: Leader::Polled(PolledLeader {
            gate,
            exit: exit_watch::ExitWatch::new(pid),
            child: Some(child),
        }),
        stdin,
        stdout,
        stderr,
    })
}

#[cfg(not(any(unix, windows)))]
fn register_polled(mut child: RawChild) -> io::Result<Spawned> {
    let pid = child
        .id()
        .ok_or_else(|| io::Error::other("child exited before its pid could be read"))?;
    let (stdin, stdout, stderr) = (child.stdin.take(), child.stdout.take(), child.stderr.take());
    let gate = Arc::new(Gate::new(pid));
    Ok(Spawned {
        pid,
        gate: Arc::clone(&gate),
        leader: Leader::Tokio(TokioLeader { child, gate }),
        stdin,
        stdout,
        stderr,
    })
}

#[cfg(target_os = "macos")]
mod kqueue {
    //! The macOS `EVFILT_PROC | NOTE_EXIT` reaper. See the parent module.
    //!
    //! Everything but one `kevent` call goes through rustix's safe API.
    //!
    //! # Who reaps a child
    //!
    //! A child sits in [`Reaper::table`] until something takes it out and
    //! `wait`s on it. Exactly one of these does, whichever gets there first
    //! (the table lock arbitrates; the others find no entry and return):
    //!
    //! - the event loop thread, on `NOTE_EXIT` (the normal path);
    //! - [`Reaper::finish_exited`], inline, when registration said `ESRCH` and
    //!   the zombie is already waitable (a plain `try_wait`, never blocking);
    //! - a `fleet-proc-wait` thread ([`Reaper::wait_on_thread`]), for every
    //!   child kqueue cannot report: registration failed, the zombie was not
    //!   yet waitable, or the event loop died.

    use std::collections::HashMap;
    use std::io;
    use std::mem::MaybeUninit;
    use std::os::fd::OwnedFd;
    use std::process::ExitStatus;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{Arc, OnceLock};

    use parking_lot::Mutex;
    use rustix::buffer::Buffer;
    use rustix::event::kqueue::{Event, EventFilter, EventFlags, ProcessEvents};
    use rustix::io::{Errno, FdFlags, fcntl_setfd};
    use rustix::process::{Pid, WaitId, WaitIdOptions, waitid};
    use tokio::sync::oneshot;

    use super::exit_watch::{Exit as Seen, classify};
    use super::{Leader, RawChild, Spawned};

    /// Takes the entry under `pid` out of `table` only if `matches` says it
    /// is the one meant (its entry id). Any other entry stays.
    fn take_matching<V>(
        table: &mut HashMap<Pid, V>,
        pid: Pid,
        matches: impl FnOnce(&V) -> bool,
    ) -> Option<V> {
        if table.get(&pid).is_some_and(matches) {
            table.remove(&pid)
        } else {
            None
        }
    }

    /// What [`Reaper::settle`] did.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Settle {
        /// Reaped, or no longer this caller's to settle.
        Done,
        /// The child's state cannot be read: the entry and its open gate
        /// stay; look again later.
        Retry,
    }
    use crate::gate::Gate;
    use crate::sys::Sig;

    /// How often the event loop looks again at a pending child.
    const RETRY_EVERY: std::time::Duration = std::time::Duration::from_secs(1);

    /// Events fetched per `kevent` call.
    const BATCH: usize = 64;

    type Exit = io::Result<ExitStatus>;

    /// A child the reaper owns until it is reaped.
    struct Entry {
        /// Distinguishes this child from a later one that reuses its pid.
        id: u64,
        child: RawChild,
        /// Closed (and the group swept) before `child` is reaped.
        gate: Arc<Gate>,
        tx: oneshot::Sender<Exit>,
    }

    pub(super) struct Reaper {
        kq: OwnedFd,
        /// Unreaped children by pid. A pid is unique among them: the reaper
        /// holds each one unreaped, so the kernel cannot recycle it.
        table: Mutex<HashMap<Pid, Entry>>,
        next_id: AtomicU64,
        /// The event loop died; new children use the tokio path.
        broken: AtomicBool,
        /// Children whose state could not be read after their one-shot
        /// event and that no thread could take: the event loop looks at
        /// them again every `RETRY_EVERY` until they settle.
        pending: Mutex<Vec<(Pid, u64)>>,
        /// Tests: make every wait-thread start fail, as when the process is
        /// out of threads.
        #[cfg(test)]
        fail_thread_start: AtomicBool,
    }

    /// The process-wide reaper, started on first use. `None` when kqueue is
    /// unavailable or the event loop died.
    pub(super) fn global() -> Option<&'static Reaper> {
        static REAPER: OnceLock<Option<&'static Reaper>> = OnceLock::new();
        let reaper = (*REAPER.get_or_init(start))?;
        (!reaper.broken.load(Ordering::Acquire)).then_some(reaper)
    }

    fn start() -> Option<&'static Reaper> {
        let kq = match new_kqueue() {
            Ok(kq) => kq,
            Err(error) => {
                tracing::warn!(%error, "kqueue unavailable; reaping children through tokio");
                return None;
            }
        };
        let reaper: &'static Reaper = Box::leak(Box::new(Reaper::new(kq)));
        let spawned = std::thread::Builder::new()
            .name("fleet-proc-reaper".into())
            .spawn(move || reaper.run());
        if let Err(error) = spawned {
            tracing::warn!(%error, "could not start the reaper thread; reaping through tokio");
            return None;
        }
        Some(reaper)
    }

    fn new_kqueue() -> rustix::io::Result<OwnedFd> {
        let fd = rustix::event::kqueue::kqueue()?;
        fcntl_setfd(&fd, FdFlags::CLOEXEC)?;
        Ok(fd)
    }

    pub(super) fn register(child: RawChild, reaper: &'static Reaper) -> io::Result<Spawned> {
        let (child, (stdin, stdout, stderr)) = super::register_pipes(child)?;
        let pid = child.id();
        let gate = Arc::new(Gate::new(pid));
        let waiter = reaper.watch(child, Arc::clone(&gate));
        Ok(Spawned {
            pid,
            gate,
            leader: Leader::Kqueue(waiter),
            stdin,
            stdout,
            stderr,
        })
    }

    impl Reaper {
        fn new(kq: OwnedFd) -> Self {
            Self {
                kq,
                table: Mutex::new(HashMap::new()),
                next_id: AtomicU64::new(1),
                broken: AtomicBool::new(false),
                pending: Mutex::new(Vec::new()),
                #[cfg(test)]
                fail_thread_start: AtomicBool::new(false),
            }
        }

        /// Takes ownership of `child` and returns the waiter for its exit.
        ///
        /// Never blocks: the worst case is a thread spawn.
        fn watch(&'static self, child: RawChild, gate: Arc<Gate>) -> Waiter {
            let waiter = self.adopt(child, gate);
            let (pid, id) = (waiter.pid, waiter.id);
            let handed_off = match self.register(pid, id) {
                // The event loop died around now: `fail_over` may have taken
                // its snapshot of the table before this entry went in, so
                // nobody else will ever reap this child. A second thread for
                // a child `fail_over` also covers is harmless: whichever
                // takes the entry first wins, the other finds none.
                Ok(()) if self.broken.load(Ordering::Acquire) => self.wait_on_thread(pid, id),
                Ok(()) => Ok(()),
                // The child had already exited when we registered.
                Err(Errno::SRCH) => self.finish_exited(pid, id),
                // Registration failed for another reason (resource limits):
                // wait for this one child on a thread of its own instead.
                Err(error) => {
                    tracing::warn!(%pid, %error, "kqueue registration failed; waiting on a thread");
                    self.wait_on_thread(pid, id)
                }
            };
            if let Err(error) = handed_off {
                // Out of threads: keep the entry and its open gate, and let
                // the event loop look at it once a second until it settles.
                // Never a kill or a blocking wait here (a spawn worker).
                tracing::warn!(%pid, %error, "no thread for a child; the reaper retries it");
                self.retry_later(pid, id);
            }
            waiter
        }

        /// Puts `child` in the table under a fresh id and returns its waiter.
        /// Registers nothing with kqueue.
        fn adopt(&'static self, child: RawChild, gate: Arc<Gate>) -> Waiter {
            let pid = Pid::from_child(&child.process);
            let (tx, rx) = oneshot::channel();
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            // Insert before registering: the event can fire the instant the
            // registration succeeds.
            self.table.lock().insert(
                pid,
                Entry {
                    id,
                    child,
                    gate,
                    tx,
                },
            );
            Waiter {
                reaper: self,
                pid,
                id,
                rx,
                done: false,
            }
        }

        /// Asks kqueue to report `pid`'s exit once (`EV_ONESHOT`, so no stale
        /// event outlives the child and meets a recycled pid).
        ///
        /// `Err(ESRCH)` means the process has already exited (it may be a
        /// zombie we have not reaped, or not yet waitable at all).
        ///
        /// The event carries the entry id (`udata`), so a late event never
        /// acts on a later child that reuses the pid.
        fn register(&self, pid: Pid, id: u64) -> rustix::io::Result<()> {
            let change = Event::new(
                EventFilter::Proc {
                    pid,
                    flags: ProcessEvents::EXIT,
                },
                EventFlags::ADD | EventFlags::ONESHOT,
                std::ptr::without_provenance_mut(usize::try_from(id).unwrap_or(0)),
            );
            // No event list: the change either succeeds or fails the call,
            // so a failed registration cannot be mistaken for an event.
            self.kevent(&[change], &mut [] as &mut [Event], None)
                .map(|_: usize| ())
        }

        /// `kevent(2)` on this reaper's queue, with no timeout.
        ///
        /// Every `Event` passed in this module is an [`EventFilter::Proc`].
        #[expect(
            unsafe_code,
            reason = "rustix marks `kevent` unsafe because an `Event` can name a file descriptor"
        )]
        fn kevent<B: Buffer<Event>>(
            &self,
            changes: &[Event],
            events: B,
            timeout: Option<std::time::Duration>,
        ) -> rustix::io::Result<B::Output> {
            // SAFETY: rustix requires that the file descriptors named by the
            // `Event`s stay valid for the lifetime of the queue. `Proc`
            // events (all this module builds) name a pid, not a descriptor,
            // so there is nothing to keep valid. The buffers are the
            // caller's own safe slices.
            unsafe { rustix::event::kqueue::kevent(&self.kq, changes, events, timeout) }
        }

        /// Keeps entry `id` under `pid` for the event loop to settle later.
        fn retry_later(&self, pid: Pid, id: u64) {
            self.pending.lock().push((pid, id));
        }

        /// Settles each pending entry once with `settle`; keeps those that
        /// still say [`Settle::Retry`].
        fn retry_pending(&self, mut settle: impl FnMut(Pid, u64) -> Settle) {
            let pending = std::mem::take(&mut *self.pending.lock());
            let left: Vec<(Pid, u64)> = pending
                .into_iter()
                .filter(|&(pid, id)| settle(pid, id) == Settle::Retry)
                .collect();
            self.pending.lock().extend(left);
        }

        /// Registration said `ESRCH`: `pid` exited before it could be
        /// registered. Reap it here if it is waitable, else hand it to a
        /// thread. The usual case is *not* yet waitable: the kernel reports
        /// ESRCH while the child is still tearing down, so a blocking `wait`
        /// here would stall the caller, a tokio worker inside
        /// `Supervisor::spawn`. Never blocks.
        fn finish_exited(&'static self, pid: Pid, id: u64) -> io::Result<()> {
            let mut table = self.table.lock();
            let Some(entry) = table.get_mut(&pid).filter(|entry| entry.id == id) else {
                return Ok(());
            };
            let options = WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT;
            let answer = waitid(WaitId::Pid(pid), options).map(|status| status.is_some());
            match classify(answer) {
                // A waitable zombie: sweep, close, then reap below.
                Some(Seen::Exited) => entry.gate.sweep_and_close(),
                // Not our unreaped child any more: no signal, no handle kill.
                Some(Seen::NotOurs) => entry.gate.close(),
                // Not waitable yet, or an unknown error: keep the entry and
                // its open gate, and let a thread settle it.
                None => {
                    drop(table);
                    return self.wait_on_thread(pid, id);
                }
            }
            let result = match entry.child.try_wait() {
                Ok(Some(status)) => Ok(status),
                Ok(None) => {
                    drop(table);
                    return self.wait_on_thread(pid, id);
                }
                Err(error) => Err(error),
            };
            if let Some(entry) = table.remove(&pid) {
                // The waiter may have been dropped; the child is reaped either way.
                let _ = entry.tx.send(result);
            }
            Ok(())
        }

        /// Settles entry `id` under `pid` once it has exited: waits (a hair,
        /// at most) for its zombie without reaping, then reaps it. Blocks, so
        /// only the reaper's own threads call it.
        ///
        /// Only a confirmed exit sweeps the group and closes the gate;
        /// `ECHILD` closes it with no signal; any other error keeps the entry
        /// and its open gate (no signal, no reap) and says [`Settle::Retry`].
        /// With `block` false it never waits: a child still running is
        /// [`Settle::Retry`] too.
        fn settle(&self, pid: Pid, id: u64, block: bool) -> Settle {
            if self
                .table
                .lock()
                .get(&pid)
                .is_none_or(|entry| entry.id != id)
            {
                // Taken by another path, or a later child on the same pid.
                return Settle::Done;
            }
            // `NOTE_EXIT` can precede the moment the zombie is waitable by a
            // hair (about 3 in 18,500 in a measurement). Wait for that hair
            // without reaping, so the zombie is complete (and listed in its
            // group) when its group is swept.
            let options = if block {
                WaitIdOptions::EXITED | WaitIdOptions::NOWAIT
            } else {
                WaitIdOptions::EXITED | WaitIdOptions::NOWAIT | WaitIdOptions::NOHANG
            };
            let exit = loop {
                let answer = waitid(WaitId::Pid(pid), options).map(|status| status.is_some());
                match (answer, classify(answer)) {
                    (Err(Errno::INTR), _) => {}
                    // Not exited yet (only without `block`): look again later.
                    (Ok(false), _) => return Settle::Retry,
                    (_, exit) => break exit,
                }
            };
            let Some(exit) = exit else {
                tracing::warn!(%pid, "cannot read whether a child exited; its gate stays open");
                return Settle::Retry;
            };
            // The guard is a temporary of this statement: the lock is not
            // held while waiting.
            let Some(mut entry) =
                take_matching(&mut self.table.lock(), pid, |entry| entry.id == id)
            else {
                return Settle::Done;
            };
            match exit {
                Seen::Exited => entry.gate.sweep_and_close(),
                Seen::NotOurs => entry.gate.close(),
            }
            let result = entry.child.wait();
            // The waiter may have been dropped; the child is reaped either way.
            let _ = entry.tx.send(result);
            Settle::Done
        }

        /// Waits for entry `id` under `pid` on a thread of its own, then
        /// reaps it.
        ///
        /// The entry stays in the table while the thread waits, so a waiter
        /// dropped meanwhile can still kill its child. That needs a wait
        /// that does not reap (`WNOWAIT`): until the entry is taken, the
        /// zombie keeps the pid from being recycled.
        fn wait_on_thread(&'static self, pid: Pid, id: u64) -> io::Result<()> {
            #[cfg(test)]
            if self.fail_thread_start.load(Ordering::Relaxed) {
                return Err(io::Error::other("test: no thread can start"));
            }
            std::thread::Builder::new()
                .name("fleet-proc-wait".into())
                .spawn(move || {
                    while self.settle(pid, id, true) == Settle::Retry {
                        std::thread::sleep(std::time::Duration::from_secs(1));
                    }
                })
                .map(drop)
        }

        /// The event loop. Runs for the life of the process; after a kqueue
        /// failure it stays on as the retry loop for pending children.
        fn run(&'static self) {
            let mut buf = [MaybeUninit::<Event>::uninit(); BATCH];
            loop {
                // Wake at least once a second: other threads add pending
                // children without waking this one.
                match self.kevent(&[], &mut buf, Some(RETRY_EVERY)) {
                    Ok((events, _)) => {
                        for event in events {
                            if let EventFilter::Proc { pid, .. } = event.filter() {
                                let id = u64::try_from(event.udata().addr()).unwrap_or(0);
                                if self.settle(pid, id, true) == Settle::Retry
                                    && let Err(error) = self.wait_on_thread(pid, id)
                                {
                                    // The one-shot event is spent: this loop
                                    // looks again until it settles.
                                    tracing::warn!(%pid, %error, "no thread for a child; retrying it here");
                                    self.retry_later(pid, id);
                                }
                            }
                        }
                    }
                    Err(Errno::INTR) => {}
                    Err(error) => {
                        // Pending entries are still in the table, so
                        // `fail_over` hands them to threads too.
                        tracing::error!(%error, "kqueue reaper failed; children fall back to threads");
                        self.fail_over();
                        loop {
                            std::thread::sleep(RETRY_EVERY);
                            self.retry_pending(|pid, id| self.settle(pid, id, false));
                        }
                    }
                }
                self.retry_pending(|pid, id| self.settle(pid, id, false));
            }
        }

        /// The event loop is gone: stop using it and hand every unreaped
        /// child to a waiting thread.
        fn fail_over(&'static self) {
            self.broken.store(true, Ordering::Release);
            let entries: Vec<(Pid, u64)> = self
                .table
                .lock()
                .iter()
                .map(|(&pid, entry)| (pid, entry.id))
                .collect();
            for (pid, id) in entries {
                if let Err(error) = self.wait_on_thread(pid, id) {
                    // Kept with its open gate; this thread retries it.
                    tracing::error!(%pid, %error, "no thread for a child; the reaper retries it");
                    self.retry_later(pid, id);
                }
            }
        }

        /// SIGKILLs the group of the child registered as `id` under `pid`
        /// if it is still unreaped. Its gate makes "still unreaped" and
        /// "kill" atomic with respect to the reap, so a recycled pid is
        /// never signalled.
        fn kill_unreaped(&self, pid: Pid, id: u64) {
            if let Some(entry) = self.table.lock().get(&pid)
                && entry.id == id
            {
                let _ = entry.gate.signal(Sig::Kill);
            }
        }
    }

    /// The handle `run_child` waits on.
    pub(crate) struct Waiter {
        reaper: &'static Reaper,
        pid: Pid,
        id: u64,
        rx: oneshot::Receiver<Exit>,
        /// The result was delivered; nothing is left to kill.
        done: bool,
    }

    impl Waiter {
        pub(crate) async fn wait(&mut self) -> Exit {
            let result = (&mut self.rx).await;
            self.done = true;
            result.unwrap_or_else(|_| Err(io::Error::other("the reaper dropped the child")))
        }
    }

    impl Drop for Waiter {
        /// Dropping the waiter of a running child kills it (tokio's
        /// `kill_on_drop` semantics, which the supervisor relies on as a last
        /// resort when the runtime is torn down). The reaper still reaps it.
        fn drop(&mut self) {
            if !self.done {
                self.reaper.kill_unreaped(self.pid, self.id);
            }
        }
    }

    impl std::fmt::Debug for Waiter {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("Waiter")
                .field("pid", &self.pid)
                .finish_non_exhaustive()
        }
    }

    #[cfg(test)]
    mod tests {
        //! Deterministic tests of the fallback paths. Each drives a private
        //! [`Reaper`] (leaked to get `'static`) directly, so the process-wide
        //! one that the supervisor tests use is never put in a bad state.

        use std::fs::File;
        use std::os::unix::process::ExitStatusExt as _;
        use std::process::{Command, Stdio};
        use std::time::{Duration, Instant};

        use rustix::process::{Signal, kill_process, test_kill_process};

        use super::*;

        /// A reaper on a real queue whose event loop was never started: it
        /// registers children but nothing ever reports their exit.
        fn silent() -> &'static Reaper {
            Box::leak(Box::new(Reaper::new(new_kqueue().expect("kqueue"))))
        }

        /// A reaper whose "queue" is not one: every `kevent` fails with
        /// something other than ESRCH, as a registration failure or a dead
        /// event loop would.
        fn broken_queue() -> &'static Reaper {
            let not_a_queue = OwnedFd::from(File::open("/dev/null").expect("open /dev/null"));
            Box::leak(Box::new(Reaper::new(not_a_queue)))
        }

        fn shell(script: &str) -> std::process::Child {
            Command::new("/bin/sh")
                .args(["-c", script])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn sh")
        }

        /// [`Reaper::watch`] with a fresh gate for `child`.
        fn watch(reaper: &'static Reaper, child: std::process::Child) -> Waiter {
            let gate = Arc::new(Gate::new(child.id()));
            reaper.watch(RawChild::new(child, None), gate)
        }

        /// [`Reaper::adopt`] with a fresh gate for `child`.
        fn adopt(reaper: &'static Reaper, child: std::process::Child) -> Waiter {
            let gate = Arc::new(Gate::new(child.id()));
            reaper.adopt(RawChild::new(child, None), gate)
        }

        fn sleeper() -> std::process::Child {
            shell("exec sleep 30")
        }

        /// Blocks until `child` has exited, *without* reaping it.
        fn become_zombie(child: &std::process::Child) {
            let pid = Pid::from_child(child);
            while matches!(
                waitid(
                    WaitId::Pid(pid),
                    WaitIdOptions::EXITED | WaitIdOptions::NOWAIT
                ),
                Err(Errno::INTR)
            ) {}
        }

        /// Whether `pid` is gone entirely: reaped, not merely dead (a zombie
        /// still answers signal 0).
        fn reaped(pid: Pid) -> bool {
            test_kill_process(pid) == Err(Errno::SRCH)
        }

        fn is_tracked(reaper: &Reaper, pid: Pid) -> bool {
            reaper.table.lock().contains_key(&pid)
        }

        async fn within<T>(what: &str, fut: impl Future<Output = T>) -> T {
            tokio::time::timeout(Duration::from_secs(10), fut)
                .await
                .unwrap_or_else(|_| panic!("timed out waiting for: {what}"))
        }

        async fn eventually(what: &str, mut pred: impl FnMut() -> bool) {
            let start = Instant::now();
            while !pred() {
                assert!(
                    start.elapsed() < Duration::from_secs(10),
                    "timed out waiting for: {what}"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }

        #[tokio::test]
        async fn registering_an_exited_child_fails_with_esrch_and_is_reaped_inline() {
            let reaper = silent();
            let child = shell("exit 7");
            let pid = Pid::from_child(&child);
            become_zombie(&child);

            // The kernel behaviour the whole ESRCH path rests on.
            assert_eq!(reaper.register(pid, 1), Err(Errno::SRCH));

            let mut waiter = watch(reaper, child);
            // A zombie is waitable, so this settled before `watch` returned:
            // no thread, no event loop.
            assert!(!is_tracked(reaper, pid), "reaped synchronously");
            assert!(reaped(pid));
            let status = within("the status", waiter.wait()).await.expect("status");
            assert_eq!(status.code(), Some(7));
        }

        #[tokio::test]
        async fn a_child_that_is_not_yet_waitable_is_handed_to_a_thread_not_waited_on_inline() {
            let reaper = silent();
            // A live child stands in for "ESRCH came back but the zombie is
            // not waitable yet": `try_wait` says `None` for both.
            let child = sleeper();
            let pid = Pid::from_child(&child);
            let gate = Arc::new(Gate::new(child.id()));
            let mut waiter = reaper.adopt(RawChild::new(child, None), Arc::clone(&gate));

            let started = Instant::now();
            reaper.finish_exited(pid, waiter.id).expect("hand off");
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "finish_exited must not wait for the child (it sleeps for 30 s)"
            );
            assert!(is_tracked(reaper, pid), "the thread owns it until it exits");
            // A child that is not waitable yet is neither swept nor shut out:
            // its gate stays open and it still runs.
            assert!(gate.is_open(), "no sweep before the zombie is waitable");
            let options = WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT;
            assert!(
                matches!(waitid(WaitId::Pid(pid), options), Ok(None)),
                "finish_exited did not stop the child"
            );

            kill_process(pid, Signal::KILL).expect("kill");
            let status = within("the thread to reap", waiter.wait())
                .await
                .expect("status");
            assert_eq!(status.signal(), Some(Signal::KILL.as_raw()));
            assert!(!is_tracked(reaper, pid));
            assert!(reaped(pid), "no zombie left");
        }

        #[tokio::test]
        async fn a_registration_failure_falls_back_to_a_waiting_thread() {
            let reaper = broken_queue();
            let child = sleeper();
            let pid = Pid::from_child(&child);
            assert!(matches!(reaper.register(pid, 1), Err(e) if e != Errno::SRCH));

            let mut waiter = watch(reaper, child);
            assert!(
                tokio::time::timeout(Duration::from_millis(100), waiter.wait())
                    .await
                    .is_err(),
                "still running"
            );

            kill_process(pid, Signal::KILL).expect("kill");
            let status = within("the thread to reap", waiter.wait())
                .await
                .expect("status");
            assert_eq!(status.signal(), Some(Signal::KILL.as_raw()));
            assert!(reaped(pid));
            assert!(!is_tracked(reaper, pid));
        }

        #[tokio::test]
        async fn a_waiter_dropped_during_the_thread_fallback_still_kills_its_child() {
            let reaper = broken_queue();
            let child = sleeper();
            let pid = Pid::from_child(&child);
            let waiter = watch(reaper, child);
            assert!(is_tracked(reaper, pid));
            // Let the thread get well into its wait: the kill must work then,
            // not only in the window before the thread has started.
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert!(is_tracked(reaper, pid), "the entry stays while it waits");

            drop(waiter);

            eventually("the child to be killed and reaped", || {
                reaped(pid) && !is_tracked(reaper, pid)
            })
            .await;
        }

        #[tokio::test]
        async fn a_stale_id_never_kills_the_child_now_holding_the_pid() {
            let reaper = silent();
            let child = sleeper();
            let pid = Pid::from_child(&child);
            let waiter = adopt(reaper, child);
            let alive = |reaper: &Reaper| {
                reaper
                    .table
                    .lock()
                    .get_mut(&pid)
                    .is_some_and(|e| matches!(e.child.try_wait(), Ok(None)))
            };

            reaper.kill_unreaped(pid, waiter.id + 1);
            // A kill would show within a few ms; give it that.
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(alive(reaper), "another child's id must not match");

            reaper.kill_unreaped(pid, waiter.id);
            eventually("the matching id to kill it", || !alive(reaper)).await;
            // Reap it here: this reaper has no event loop.
            assert_eq!(reaper.settle(pid, waiter.id, true), Settle::Done);
        }

        /// A child whose state could not be read after its one-shot event,
        /// and that no thread could take, stays pending and is looked at
        /// again until it settles. A fake settle step: no process, no signal.
        #[test]
        fn an_unsettled_child_is_retried_until_it_settles() {
            let reaper = silent();
            let pid = Pid::from_raw(4242).expect("a pid value");
            reaper.retry_later(pid, 7);
            let mut answers = vec![Settle::Done, Settle::Retry];
            let mut calls = Vec::new();
            for _ in 0..2 {
                reaper.retry_pending(|p, id| {
                    calls.push((p, id));
                    answers.pop().expect("an answer")
                });
            }
            assert_eq!(calls, [(pid, 7), (pid, 7)], "retried once more after Retry");
            reaper.retry_pending(|_, _| panic!("settled entries are not retried"));
        }

        /// No thread can start for a child kqueue cannot watch: the entry
        /// and its open gate stay, queued for the event loop, and the
        /// non-blocking retry reaps it once it has exited on its own. The
        /// child reads its stdin, held open here until the checks are done,
        /// so it cannot exit before them; closing the pipe ends it. The test
        /// sends no signal: the final settle takes the normal gated sweep
        /// (`Gate::sweep_and_close`, as at every reap of an exited child).
        #[tokio::test]
        async fn a_child_no_thread_can_take_stays_queued_with_its_gate_open() {
            let reaper = broken_queue();
            reaper.fail_thread_start.store(true, Ordering::Relaxed);
            let mut child = Command::new("/bin/sh")
                .args(["-c", "read line; exit 0"])
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn sh");
            let hold = child.stdin.take().expect("the child's stdin");
            let pid = Pid::from_child(&child);
            let gate = Arc::new(Gate::new(child.id()));
            let mut waiter = reaper.watch(RawChild::new(child, None), Arc::clone(&gate));
            assert!(is_tracked(reaper, pid), "the entry stays");
            assert!(gate.is_open(), "the gate stays open");
            assert_eq!(
                *reaper.pending.lock(),
                [(pid, waiter.id)],
                "queued for a retry"
            );
            // Still running (its stdin is open): a non-blocking retry keeps
            // it queued, with its entry and its gate.
            reaper.retry_pending(|p, id| reaper.settle(p, id, false));
            assert_eq!(reaper.pending.lock().len(), 1);
            assert!(is_tracked(reaper, pid));
            assert!(gate.is_open());
            // End of input: the child exits on its own.
            drop(hold);
            eventually("the retry to settle it after it exits", || {
                reaper.retry_pending(|p, id| reaper.settle(p, id, false));
                reaper.pending.lock().is_empty()
            })
            .await;
            assert!(!is_tracked(reaper, pid));
            assert!(!gate.is_open());
            let status = within("the status", waiter.wait()).await.expect("status");
            assert_eq!(status.code(), Some(0));
        }

        /// An entry whose id does not match stays in the table: a late event
        /// or hand-off never takes a later child on the same pid. Fake
        /// entries only; no process, no signal.
        #[test]
        fn only_the_matching_entry_is_taken() {
            let pid = Pid::from_raw(4242).expect("a pid value");
            let mut table: HashMap<Pid, u64> = HashMap::from([(pid, 7)]);
            assert_eq!(take_matching(&mut table, pid, |&id| id == 8), None);
            assert_eq!(table.get(&pid), Some(&7), "a mismatched entry stays");
            assert_eq!(take_matching(&mut table, pid, |&id| id == 7), Some(7));
            assert!(!table.contains_key(&pid));
        }

        /// A late event or hand-off for an entry that is no longer this one
        /// (another child on the same pid) does nothing: it neither waits nor
        /// reaps nor closes. The child exits on its own; nothing is signalled.
        #[tokio::test]
        async fn settling_is_by_entry_id_not_by_pid() {
            let reaper = silent();
            let child = shell("sleep 0.3");
            let pid = Pid::from_child(&child);
            let gate = Arc::new(Gate::new(child.id()));
            let mut waiter = reaper.adopt(RawChild::new(child, None), Arc::clone(&gate));

            let started = Instant::now();
            assert_eq!(reaper.settle(pid, waiter.id + 1, true), Settle::Done);
            assert!(
                started.elapsed() < Duration::from_millis(200),
                "it did not wait"
            );
            assert!(is_tracked(reaper, pid), "the entry is not taken");
            assert!(gate.is_open(), "the gate is not closed");

            assert_eq!(reaper.settle(pid, waiter.id, true), Settle::Done);
            assert!(!is_tracked(reaper, pid));
            assert!(!gate.is_open());
            let status = within("the status", waiter.wait()).await.expect("status");
            assert!(status.success());
        }

        #[tokio::test]
        async fn fail_over_completes_every_pending_waiter_and_leaves_no_zombie() {
            let reaper = silent();
            let mut waiters = Vec::new();
            for _ in 0..3 {
                waiters.push(watch(reaper, sleeper()));
            }
            let pids: Vec<Pid> = waiters.iter().map(|w| w.pid).collect();
            assert!(pids.iter().all(|pid| is_tracked(reaper, *pid)));

            reaper.fail_over();
            assert!(reaper.broken.load(Ordering::Acquire));

            for pid in &pids {
                kill_process(*pid, Signal::KILL).expect("kill");
            }
            for waiter in &mut waiters {
                let status = within("a waiter", waiter.wait()).await.expect("status");
                assert_eq!(status.signal(), Some(Signal::KILL.as_raw()));
            }
            for pid in pids {
                assert!(reaped(pid), "{pid} left a zombie");
                assert!(!is_tracked(reaper, pid));
            }
        }

        #[tokio::test]
        async fn a_child_watched_after_the_event_loop_died_still_completes() {
            let reaper = silent();
            reaper.broken.store(true, Ordering::Release);
            let child = sleeper();
            let pid = Pid::from_child(&child);

            // Registration succeeds on the (live) queue, but nobody reads it.
            let mut waiter = watch(reaper, child);
            kill_process(pid, Signal::KILL).expect("kill");
            let status = within("the thread to reap", waiter.wait())
                .await
                .expect("status");
            assert_eq!(status.signal(), Some(Signal::KILL.as_raw()));
            assert!(reaped(pid));
        }

        #[tokio::test]
        async fn an_event_loop_that_fails_marks_the_reaper_broken_and_fails_over() {
            let reaper = broken_queue();
            let child = sleeper();
            let pid = Pid::from_child(&child);
            let mut waiter = adopt(reaper, child);

            // `kevent` on a non-queue fails at once: `run` marks the reaper
            // broken, hands its children to threads, and stays on as the
            // retry loop for children no thread could take (so it never
            // returns; this leaked test reaper keeps it).
            std::thread::Builder::new()
                .name("test-reaper-loop".into())
                .spawn(move || reaper.run())
                .expect("start the loop");
            eventually("the reaper to be marked broken", || {
                reaper.broken.load(Ordering::Acquire)
            })
            .await;

            kill_process(pid, Signal::KILL).expect("kill");
            let status = within("the fallback thread", waiter.wait())
                .await
                .expect("status");
            assert_eq!(status.signal(), Some(Signal::KILL.as_raw()));
            assert!(reaped(pid));
        }

        #[tokio::test]
        async fn the_event_loop_reaps_each_exit_exactly_once() {
            let reaper = silent();
            std::thread::spawn(move || reaper.run());
            let mut waiters = Vec::new();
            for code in 0..8 {
                waiters.push((code, watch(reaper, shell(&format!("exit {code}")))));
            }
            for (code, waiter) in &mut waiters {
                let status = within("an exit", waiter.wait()).await.expect("status");
                assert_eq!(status.code(), Some(*code));
            }
            assert!(reaper.table.lock().is_empty());
        }
    }
}
