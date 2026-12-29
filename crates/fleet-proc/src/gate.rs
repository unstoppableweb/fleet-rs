//! The leader gate: the only way to signal a supervised child.
//!
//! A [`Gate`] holds the child's pid while the child is unreaped. Every
//! signal takes the gate's lock, checks that the gate is still open, looks at
//! the child without reaping it (`waitid(WNOWAIT)`: running, an unreaped
//! zombie, or reaped by another path, which closes the gate), checks that
//! it still leads its own process group, and signals under the lock. The reap path closes the gate under the same lock *before* it
//! reaps the leader, so no signal can follow the reap: after the reap the
//! pid, and so the group id, may belong to an unrelated process.
//!
//! Closing is also when the group is swept: the leader has exited but is
//! not reaped yet, so its zombie still holds the group id, and a SIGKILL to
//! the group takes down whatever the leader left behind (MCP servers,
//! background shells).

#[cfg(windows)]
use std::sync::Arc;

use parking_lot::Mutex;

#[cfg(windows)]
use crate::error::ProcError;
use crate::error::Result;
use crate::sys::Sig;
#[cfg(any(not(windows), test))]
use crate::sys::{self, ChildState, Target};

/// See the module docs.
#[cfg(not(windows))]
#[derive(Debug)]
pub(crate) struct Gate {
    /// The child's pid while it is unreaped; `None` once closed.
    leader: Mutex<Option<u32>>,
    exited: std::sync::OnceLock<()>,
    #[cfg(all(test, unix))]
    pub(crate) kill_requested: std::sync::atomic::AtomicBool,
}

#[cfg(windows)]
#[derive(Debug)]
struct WinGateState {
    pid: u32,
    job: Option<Arc<crate::win_job::JobHandle>>,
}

/// See the module docs. On Windows, holds the child's Job Object handle while
/// the leader is unreaped; closing the gate drops the handle so no later signal
/// can act on it.
#[cfg(windows)]
#[derive(Debug)]
pub(crate) struct Gate {
    state: Mutex<Option<WinGateState>>,
}

impl Gate {
    /// An open gate for the freshly spawned child `pid`.
    #[cfg(any(not(windows), test))]
    pub(crate) fn new(pid: u32) -> Self {
        #[cfg(not(windows))]
        {
            Self {
                leader: Mutex::new(Some(pid)),
                exited: std::sync::OnceLock::new(),
                #[cfg(all(test, unix))]
                kill_requested: std::sync::atomic::AtomicBool::new(false),
            }
        }
        #[cfg(windows)]
        {
            Self {
                state: Mutex::new(Some(WinGateState { pid, job: None })),
            }
        }
    }

    /// An open gate for a Windows child bound to `job`.
    #[cfg(windows)]
    pub(crate) fn with_job(pid: u32, job: Arc<crate::win_job::JobHandle>) -> Self {
        Self {
            state: Mutex::new(Some(WinGateState {
                pid,
                job: Some(job),
            })),
        }
    }

    /// Signals the child's process group (only the child when it left that
    /// group) while the child is unreaped. Does nothing once the gate is
    /// closed.
    #[cfg(not(windows))]
    pub(crate) fn signal(&self, sig: Sig) -> Result<()> {
        self.signal_observed(sig).1
    }

    #[cfg(not(windows))]
    pub(crate) fn signal_observed(&self, sig: Sig) -> (ChildState, Result<()>) {
        #[cfg(all(test, unix))]
        if matches!(sig, Sig::Kill) {
            self.kill_requested
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
        let mut leader = self.leader.lock();
        if self.exited.get().is_some() {
            return (ChildState::Exited, Ok(()));
        }
        send(&mut leader, sig)
    }

    /// Terminates the child's Job Object on [`Sig::Kill`] while the gate is
    /// open. [`Sig::Term`] is a no-op on Windows (the shutdown ladder closes
    /// stdin first and escalates to [`Sig::Kill`]). Does nothing once closed.
    #[cfg(windows)]
    pub(crate) fn signal(&self, sig: Sig) -> Result<()> {
        let guard = self.state.lock();
        let Some(state) = guard.as_ref() else {
            return Ok(());
        };
        match sig {
            Sig::Term => Ok(()),
            Sig::Kill => match &state.job {
                Some(job) => job.terminate(1).map_err(|source| ProcError::Signal {
                    pid: state.pid,
                    source,
                }),
                None => Ok(()),
            },
        }
    }

    /// The leader has exited and is not reaped yet: SIGKILL what is left of
    /// its group, then close the gate. Call it right before the reap.
    #[cfg(unix)]
    pub(crate) fn sweep_and_close(&self) {
        let mut leader = self.leader.lock();
        let _ = self.exited.set(());
        if let Err(error) = send(&mut leader, Sig::Kill).1 {
            tracing::debug!(pid = ?*leader, %error, "group sweep at the leader's exit failed");
        }
        *leader = None;
    }

    /// The leader has exited (or the reaper is tearing down): close the gate
    /// and terminate its Job Object so no descendants survive.
    #[cfg(windows)]
    pub(crate) fn sweep_and_close(&self) -> Option<Arc<crate::win_job::JobHandle>> {
        self.sweep_and_close_with(|job| job.terminate(1))
    }
    #[cfg(windows)]
    fn sweep_and_close_with(
        &self,
        term: impl FnOnce(&crate::win_job::JobHandle) -> std::io::Result<()>,
    ) -> Option<Arc<crate::win_job::JobHandle>> {
        let state = self.state.lock().take()?;
        let job = state.job?;
        if let Err(error) = term(&job) {
            tracing::debug!(pid = state.pid, %error, "job sweep at the leader's exit failed");
            return None;
        }
        Some(job)
    }

    /// Run an operation under the gate lock while the leader is unreaped.
    pub(crate) fn while_open<T>(&self, action: impl FnOnce() -> T) -> Option<T> {
        #[cfg(not(windows))]
        let guard = self.leader.lock();
        #[cfg(windows)]
        let guard = self.state.lock();
        guard.as_ref().map(|_| action())
    }

    /// Runs an operation on the pid under the gate lock, only while the child is
    /// seen running. `None` once it exited or the gate is closed. An ending child
    /// can give an error for a short time, until its exit is confirmed.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub(crate) fn while_running<T>(
        &self,
        probe: impl Fn(u32) -> ChildState,
        action: impl FnOnce(u32) -> std::io::Result<T>,
    ) -> Option<std::io::Result<T>> {
        let leader = self.leader.lock();
        let pid = (*leader)?;
        match probe(pid) {
            ChildState::Running => match action(pid) {
                Err(_) if matches!(probe(pid), ChildState::Exited | ChildState::NotOurs) => None,
                result => Some(result),
            },
            ChildState::Exited | ChildState::NotOurs => None,
            ChildState::Unknown => Some(Err(std::io::ErrorKind::Other.into())),
        }
    }

    /// [`Self::signal`] with `Kill`, but only if no other call holds the gate.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub(crate) fn try_kill(&self) {
        if let Some(mut leader) = self.leader.try_lock()
            && self.exited.get().is_none()
        {
            let _ = send(&mut leader, Sig::Kill);
        }
    }

    /// Whether signals may still pass (the leader is unreaped).
    #[cfg(test)]
    pub(crate) fn is_open(&self) -> bool {
        #[cfg(not(windows))]
        {
            self.leader.lock().is_some()
        }
        #[cfg(windows)]
        {
            self.state.lock().is_some()
        }
    }

    /// Runtime teardown or a last resort: SIGKILL the group (per the usual
    /// check), close the gate, and say whether the child was still provably
    /// ours right then (running or an unreaped zombie). Only then may the
    /// caller also kill it through its own `std::process::Child` handle: after
    /// `ECHILD` or an unknown state the pid may name another process.
    #[cfg(unix)]
    pub(crate) fn kill_and_close(&self) -> bool {
        self.kill_and_close_with(sys::child_state, sys::leads_own_group, |target| {
            if let Err(error) = deliver(target, Sig::Kill) {
                tracing::debug!(?target, %error, "group kill at teardown failed");
            }
        })
    }

    /// [`Self::kill_and_close`] with its OS reads and its signal passed in:
    /// ONE state read (`probe`, `FnOnce`) decides both the signal and the
    /// ownership answer, all under the gate lock.
    #[cfg(any(unix, test))]
    fn kill_and_close_with(
        &self,
        probe: impl FnOnce(u32) -> ChildState,
        leads: impl FnOnce(u32) -> bool,
        sink: impl FnOnce(Target),
    ) -> bool {
        #[cfg(not(windows))]
        let mut guard = self.leader.lock();
        #[cfg(windows)]
        let mut guard = self.state.lock();
        #[cfg(not(windows))]
        let Some(pid) = guard.take() else {
            return false;
        };
        #[cfg(windows)]
        let Some(WinGateState { pid, .. }) = guard.take() else {
            return false;
        };
        let state = probe(pid);
        let leads_group = matches!(state, ChildState::Running | ChildState::Exited) && leads(pid);
        sink(sys::decide(Some(pid), state, leads_group).target);
        sys::owned_by_handle(state)
    }

    /// Closes the gate without a signal: for a leader whose state is not
    /// known (it may already be reaped).
    #[cfg(not(windows))]
    pub(crate) fn close(&self) {
        *self.leader.lock() = None;
    }
}

/// Signals `leader` per [`sys::decide`], after a non-reaping look at the
/// child right before the signal. The caller holds the gate lock. An exit
/// seen by another path (`ECHILD`) closes the gate here, with no signal.
#[cfg(not(windows))]
fn send(leader: &mut Option<u32>, sig: Sig) -> (ChildState, Result<()>) {
    let Some(pid) = *leader else {
        return (ChildState::Unknown, Ok(()));
    };
    let state = sys::child_state(pid);
    #[cfg(all(test, unix))]
    let state = if crate::tests::UNKNOWN_ONCE.replace(false) {
        ChildState::Unknown
    } else {
        state
    };
    let leads_group =
        matches!(state, ChildState::Running | ChildState::Exited) && sys::leads_own_group(pid);
    let decision = sys::decide(Some(pid), state, leads_group);
    let mut observed = state;
    if decision.close {
        tracing::warn!(
            pid,
            "a child's exit was reaped outside fleet; its gate is closed unsignalled"
        );
        *leader = None;
        observed = ChildState::Unknown;
    }
    (observed, deliver(decision.target, sig))
}

/// Sends `sig` to `target` (the one place the gate signals).
#[cfg(not(windows))]
fn deliver(target: Target, sig: Sig) -> Result<()> {
    match target {
        Target::Group(pgid) => sys::kill_group(pgid, sig),
        Target::Leader(pid) => sys::kill_pid(pid, sig),
        Target::Nothing => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    //! The teardown decision with a fake state probe and a fake signal sink:
    //! no process is read and no signal is sent. The pid is never handed to
    //! a real signal path.
    use super::Gate;
    use crate::sys::{ChildState, Target};

    /// Only a confirmed exit replaces the error of a failed operation.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn a_failed_operation_stays_an_error_until_the_exit_is_confirmed() {
        use std::io::{Error, ErrorKind};
        let mut child = std::process::Command::new("/bin/cat")
            .stdin(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let gate = Gate::new(child.id());
        for (state, gone) in [
            (ChildState::Running, false),
            (ChildState::Unknown, false),
            (ChildState::Exited, true),
            (ChildState::NotOurs, true),
        ] {
            // The child is seen running, the operation fails, then `state` is seen.
            let states = std::cell::Cell::new(ChildState::Running);
            let failed = gate.while_running(
                |_| states.replace(state),
                |_| Err::<(), _>(Error::from(ErrorKind::NotFound)),
            );
            let kind = failed.map(|result| result.unwrap_err().kind());
            assert_eq!(kind, (!gone).then_some(ErrorKind::NotFound), "{state:?}");
            // In any other first state, the operation never runs.
            if state != ChildState::Running {
                let refused = gate.while_running(|_| state, |_| -> Result<(), _> { panic!() });
                assert_eq!(refused.is_none(), gone, "{state:?}");
            }
        }
        drop(child.stdin.take());
        child.wait().unwrap();
    }

    /// One state read feeds both the signal and "owned"; the probe is
    /// `FnOnce`, so a second read cannot compile.
    #[test]
    fn teardown_reads_the_child_once_for_the_signal_and_ownership() {
        for (state, leads, sent, owned) in [
            (ChildState::Running, true, Target::Group(4242), true),
            (ChildState::Exited, false, Target::Leader(4242), true),
            (ChildState::NotOurs, true, Target::Nothing, false),
            (ChildState::Unknown, true, Target::Nothing, false),
        ] {
            let gate = Gate::new(4242);
            let mut seen = Vec::new();
            let got = gate.kill_and_close_with(|_| state, |_| leads, |target| seen.push(target));
            assert_eq!(seen, [sent], "{state:?}");
            assert_eq!(got, owned, "{state:?}");
            assert!(!gate.is_open(), "{state:?}: closed");
            // Closed: nothing more, and nothing read.
            let again = gate.kill_and_close_with(
                |_| panic!("a closed gate reads nothing"),
                |_| panic!("a closed gate reads nothing"),
                |_| panic!("a closed gate sends nothing"),
            );
            assert!(!again);
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_sweep_and_close_retains_job_only_when_terminate_succeeds() {
        let j1 = std::sync::Arc::new(crate::win_job::JobHandle::create().unwrap());
        let g1 = Gate::with_job(10, std::sync::Arc::clone(&j1));
        let kept = g1.sweep_and_close();
        assert!(kept.is_some() && !g1.is_open() && std::sync::Arc::strong_count(&j1) == 2);
        drop(kept);
        let j2 = std::sync::Arc::new(crate::win_job::JobHandle::create().unwrap());
        let g2 = Gate::with_job(11, std::sync::Arc::clone(&j2));
        let got = g2.sweep_and_close_with(|_| Err(std::io::Error::other("fail")));
        assert!(got.is_none() && !g2.is_open() && std::sync::Arc::strong_count(&j2) == 1);
    }
}
