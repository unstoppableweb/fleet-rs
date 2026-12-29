//! The [`Child`] handle and the shutdown ladder.

use std::io;
use std::process::ExitStatus;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::watch;

use crate::capture::StderrBuf;
use crate::error::{ProcError, Result};
use crate::exit::ExitKind;
use crate::gate::Gate;
use crate::sys::Sig;

/// Outcome of reaping: the status, or the kind of the `waitpid` error.
pub(crate) type ExitResult = std::result::Result<ExitStatus, io::ErrorKind>;

/// Grace periods of the shutdown ladder:
/// close stdin (only if the [`Child`] still holds it), wait `grace_stdin`; SIGTERM the process group, wait
/// `grace_term`; SIGKILL the group, wait up to `grace_kill` for the reap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShutdownLadder {
    /// How long a child gets to exit after its stdin is closed (default 1 s).
    pub grace_stdin: Duration,
    /// How long it gets after SIGTERM to the group (default 2 s).
    pub grace_term: Duration,
    /// How long to wait for the reap after SIGKILL before reporting
    /// [`ProcError::ReapTimeout`] (default 5 s).
    pub grace_kill: Duration,
}

impl Default for ShutdownLadder {
    fn default() -> Self {
        Self {
            grace_stdin: Duration::from_secs(1),
            grace_term: Duration::from_secs(2),
            grace_kill: Duration::from_secs(5),
        }
    }
}

impl ShutdownLadder {
    /// Override the stdin-close grace.
    #[must_use]
    pub fn grace_stdin(mut self, d: Duration) -> Self {
        self.grace_stdin = d;
        self
    }

    /// Override the SIGTERM grace.
    #[must_use]
    pub fn grace_term(mut self, d: Duration) -> Self {
        self.grace_term = d;
        self
    }

    /// Override the post-SIGKILL reap wait.
    #[must_use]
    pub fn grace_kill(mut self, d: Duration) -> Self {
        self.grace_kill = d;
        self
    }
}

/// The ladder step at which the child finally went away.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ShutdownStage {
    /// Exit was confirmed at entry or before SIGTERM without a stdin close.
    AlreadyExited,
    /// It exited after stdin was closed.
    StdinClosed,
    /// It exited during the SIGTERM step, even if the gate withheld the signal.
    Terminated,
    /// It needed SIGKILL.
    Killed,
}

/// Result of a completed [`Child::shutdown`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShutdownOutcome {
    /// Step at which the leader exited.
    pub stage: ShutdownStage,
    /// Its exit status.
    pub status: ExitStatus,
}

impl ShutdownOutcome {
    /// Classified exit.
    #[must_use]
    pub fn kind(&self) -> ExitKind {
        ExitKind::from_status(self.status)
    }
}

/// State shared between the [`Child`] handle, the supervisor registry and the
/// reaper task.
#[derive(Debug)]
pub(crate) struct ChildShared {
    pub(crate) pid: u32,
    pub(crate) pgid: u32,
    pub(crate) label: Arc<str>,
    pub(crate) spawned: Instant,
    /// Kept here (not in the handle) so `Supervisor::shutdown_all` can close it.
    pub(crate) stdin: Mutex<Option<ChildStdin>>,
    /// The only way to signal the child; closed before the leader is reaped.
    pub(crate) gate: Arc<Gate>,
    pub(crate) exit: watch::Receiver<Option<ExitResult>>,
    pub(crate) stderr: Arc<StderrBuf>,
}

impl ChildShared {
    pub(crate) fn exit_now(&self) -> Option<ExitResult> {
        *self.exit.borrow()
    }

    /// Wait for the reaper to publish; `None` if the reaper task vanished.
    async fn wait_raw(&self) -> Option<ExitResult> {
        let mut rx = self.exit.clone();
        let seen = rx.wait_for(Option::is_some).await.ok()?;
        *seen
    }

    async fn wait_within(&self, grace: Duration) -> Option<Option<ExitResult>> {
        tokio::time::timeout(grace, self.wait_raw()).await.ok()
    }

    fn resolve(&self, r: Option<ExitResult>) -> Result<ExitStatus> {
        match r {
            Some(Ok(status)) => Ok(status),
            Some(Err(kind)) => Err(ProcError::Wait {
                pid: self.pid,
                kind,
            }),
            None => Err(ProcError::TaskLost { pid: self.pid }),
        }
    }

    pub(crate) async fn wait(&self) -> Result<ExitStatus> {
        let r = self.wait_raw().await;
        self.resolve(r)
    }

    /// Close stdin if we still own it. Returns whether a handle was dropped.
    pub(crate) fn close_stdin(&self) -> bool {
        self.stdin.lock().take().is_some()
    }

    /// SIGKILL the group while the leader is unreaped; nothing after the reap.
    pub(crate) fn kill_tree(&self) -> Result<()> {
        self.gate.signal(Sig::Kill)
    }

    /// The ladder. What the leader leaves in its group is killed by the reap
    /// path itself (see [`Gate::sweep_and_close`]), before the reap.
    pub(crate) async fn shutdown(
        &self,
        ladder: ShutdownLadder,
        mut stopping: impl FnMut(),
    ) -> Result<ShutdownOutcome> {
        if let Some(r) = self.exit_now() {
            return Ok(ShutdownOutcome {
                stage: ShutdownStage::AlreadyExited,
                status: self.resolve(Some(r))?,
            });
        }

        // Step 1: close stdin; well-behaved stdio servers exit on EOF. Only
        // worth waiting if we actually held the pipe: when the caller took it
        // (or it was never piped) the caller owns closing it, and waiting out
        // the grace for an EOF that cannot come from us would just delay
        // SIGTERM. A child that exits on its own is still caught by the
        // SIGTERM wait below.
        let closed_stdin = self.close_stdin();
        if closed_stdin
            && !ladder.grace_stdin.is_zero()
            && let Some(r) = self.wait_within(ladder.grace_stdin).await
        {
            return self.finish(ShutdownStage::StdinClosed, r);
        }

        // Step 2: SIGTERM the whole group. Signalling errors never abort the
        // ladder (macOS answers EPERM for a group of zombies, which is not an
        // emergency): only a reap timeout is reported.
        let mut stage = if self.signal_best_effort(Sig::Term, &mut stopping) {
            ShutdownStage::Terminated
        } else if closed_stdin {
            ShutdownStage::StdinClosed
        } else {
            ShutdownStage::AlreadyExited
        };
        if let Some(r) = self.wait_within(ladder.grace_term).await {
            return self.finish(stage, r);
        }

        // Step 3: SIGKILL the group, then reap.
        if self.signal_best_effort(Sig::Kill, &mut stopping) {
            stage = ShutdownStage::Killed;
        }
        match self.wait_within(ladder.grace_kill).await {
            Some(r) => self.finish(stage, r),
            None => Err(ProcError::ReapTimeout {
                pid: self.pid,
                stage,
            }),
        }
    }

    fn signal_best_effort(&self, sig: Sig, stopping: &mut impl FnMut()) -> bool {
        #[cfg(not(windows))]
        let (state, result) = self.gate.signal_observed(sig);
        #[cfg(not(windows))]
        let running = state == crate::sys::ChildState::Running;
        #[cfg(windows)]
        let (running, result) = (true, self.gate.signal(sig));
        if let Err(error) = result {
            tracing::debug!(pid = self.pid, ?sig, %error, "group signal failed; continuing ladder");
        }
        if running {
            stopping();
        }
        #[cfg(not(windows))]
        if matches!(sig, Sig::Term) {
            return state != crate::sys::ChildState::Exited;
        }
        running
    }

    fn finish(&self, stage: ShutdownStage, r: Option<ExitResult>) -> Result<ShutdownOutcome> {
        // No signal here: the leader is reaped, so its group id may already
        // belong to someone else. The reap path swept the group before it.
        let status = self.resolve(r)?;
        Ok(ShutdownOutcome { stage, status })
    }
}

/// Handle to a supervised child. Each child leads its own process group.
///
/// Dropping the handle SIGKILLs its process group (best effort, non-blocking)
/// while the leader is unreaped, and never after; the supervisor's reaper
/// task reaps the leader and deregisters it. Use [`Child::shutdown`] for a graceful stop.
#[derive(Debug)]
pub struct Child {
    pub(crate) shared: Arc<ChildShared>,
    pub(crate) stdout: Option<ChildStdout>,
    pub(crate) removal_generation: usize,
}

impl Child {
    /// Size of the grow-only environment removal set at the successful OS start.
    #[must_use]
    pub fn removal_generation(&self) -> usize {
        self.removal_generation
    }

    /// OS process id (also the process-group id).
    #[must_use]
    pub fn pid(&self) -> u32 {
        self.shared.pid
    }

    /// Process-group id (equals [`pid`](Self::pid) on Unix).
    #[must_use]
    pub fn pgid(&self) -> u32 {
        self.shared.pgid
    }

    /// Log label.
    #[must_use]
    pub fn label(&self) -> &str {
        &self.shared.label
    }

    /// Take the stdin pipe (`None` if null, or already taken). Once taken,
    /// closing it is the caller's job: [`shutdown`](Self::shutdown) skips its
    /// stdin-close step (and the `grace_stdin` wait) for a child whose stdin
    /// it no longer holds and goes straight to SIGTERM, so drop the handle
    /// *before* calling `shutdown` if you want the child to see EOF first.
    pub fn take_stdin(&mut self) -> Option<ChildStdin> {
        self.shared.stdin.lock().take()
    }

    /// Take the stdout pipe (`None` if null, or already taken).
    pub fn take_stdout(&mut self) -> Option<ChildStdout> {
        self.stdout.take()
    }

    /// Wait for the leader to exit and be reaped. Cancel-safe; may be called
    /// repeatedly and concurrently.
    pub async fn wait(&self) -> Result<ExitStatus> {
        self.shared.wait().await
    }

    /// Observes confirmed leader reap without retaining a child or signal handle.
    /// Resolves to `None` if the supervisor cannot provide an exit status.
    pub fn reap_notification(&self) -> impl Future<Output = Option<ExitKind>> + Send + use<> {
        let mut receiver = self.shared.exit.clone();
        async move {
            let outcome = *receiver.wait_for(Option::is_some).await.ok()?;
            outcome?.ok().map(ExitKind::from_status)
        }
    }

    /// Exit status if the leader has already exited, without waiting.
    #[must_use]
    pub fn try_status(&self) -> Option<ExitStatus> {
        self.shared.exit_now().and_then(std::result::Result::ok)
    }

    /// Classified exit if the leader has exited.
    #[must_use]
    pub fn try_exit_kind(&self) -> Option<ExitKind> {
        match self.shared.exit_now()? {
            Ok(status) => Some(ExitKind::from_status(status)),
            Err(_) => Some(ExitKind::Unknown),
        }
    }

    /// Immediately SIGKILL the child's whole process group. Does not wait;
    /// follow with [`wait`](Self::wait). Once the leader is reaped this is a
    /// no-op: the group id may have been recycled, and the reap path already
    /// killed what the leader left in its group.
    pub fn kill_tree(&self) -> Result<()> {
        self.shared.kill_tree()
    }

    /// [`Self::kill_tree`] that never waits: if another call holds the gate, it
    /// sends nothing.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub fn try_kill_tree(&self) {
        self.shared.gate.try_kill();
    }

    /// The highest memory use of the child since its start, in bytes. `None` once
    /// it exited or its gate is closed. A value that cannot be read is an error, also
    /// for a short time while the child ends.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub fn peak_memory(&self) -> Option<io::Result<u64>> {
        let gate = &self.shared.gate;
        gate.while_running(crate::sys::child_state, crate::sys::peak_memory)
    }

    /// Holds the signal gate while `action` runs, as a stalled call would.
    #[cfg(feature = "test-support")]
    pub fn hold_gate(&self, action: impl FnOnce()) {
        self.shared.gate.while_open(action);
    }

    /// Sets the address space limit of the running child and confirms it.
    /// `None` once it exited.
    #[cfg(target_os = "linux")]
    pub fn limit_address_space(&self, bytes: u64) -> Option<io::Result<()>> {
        let limit = |pid| crate::sys::limit_address_space(pid, bytes);
        let gate = &self.shared.gate;
        gate.while_running(crate::sys::child_state, limit)
    }

    /// Graceful stop: close stdin → wait `grace_stdin` → SIGTERM the group →
    /// wait `grace_term` → SIGKILL the group → reap. Stragglers in the group
    /// are killed (SIGKILL) when the leader exits, before it is reaped.
    /// On Windows, SIGTERM does nothing and the kill step terminates the Job Object.
    pub async fn shutdown(&self, ladder: ShutdownLadder) -> Result<ShutdownOutcome> {
        self.shutdown_with(ladder, || ()).await
    }

    /// [`shutdown`](Self::shutdown) that calls `stopping`, with no lock held, after each signal
    /// that found the leader running and before the wait for its exit.
    pub async fn shutdown_with(
        &self,
        ladder: ShutdownLadder,
        stopping: impl FnMut(),
    ) -> Result<ShutdownOutcome> {
        self.shared.shutdown(ladder, stopping).await
    }

    /// Bounded stderr text. After overflow, trim the first partial
    /// line when possible, except for private capture.
    #[must_use]
    pub fn stderr_tail(&self) -> String {
        self.shared.stderr.tail()
    }

    /// [`Self::stderr_tail`], and what `SpawnSpec::stderr_probe` answered
    /// for the original text.
    pub fn stderr_tail_with_match(&self) -> (String, bool) {
        let mut ring = self.shared.stderr.ring.lock();
        (ring.tail().0, ring.matched)
    }

    /// Bytes of stderr discarded because the ring was full.
    #[must_use]
    pub fn stderr_dropped_bytes(&self) -> u64 {
        self.shared.stderr.dropped()
    }

    /// Capture overflowed, failed, or timed out before EOF.
    #[must_use]
    pub fn stderr_truncated(&self) -> bool {
        self.shared.stderr.truncated()
    }
}

impl Drop for Child {
    fn drop(&mut self) {
        // Best effort; a no-op once the leader is reaped.
        let _ = self.shared.gate.signal(Sig::Kill);
    }
}
