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

use parking_lot::Mutex;

use crate::error::Result;
use crate::sys::{self, ChildState, Sig, Target};

/// See the module docs.
#[derive(Debug)]
pub(crate) struct Gate {
    /// The child's pid while it is unreaped; `None` once closed.
    leader: Mutex<Option<u32>>,
}

impl Gate {
    /// An open gate for the freshly spawned child `pid`.
    pub(crate) fn new(pid: u32) -> Self {
        Self {
            leader: Mutex::new(Some(pid)),
        }
    }

    /// Signals the child's process group (only the child when it left that
    /// group) while the child is unreaped. Does nothing once the gate is
    /// closed.
    pub(crate) fn signal(&self, sig: Sig) -> Result<()> {
        let mut leader = self.leader.lock();
        send(&mut leader, sig)
    }

    /// The leader has exited and is not reaped yet: SIGKILL what is left of
    /// its group, then close the gate. Call it right before the reap.
    #[cfg(any(unix, test))]
    pub(crate) fn sweep_and_close(&self) {
        let mut leader = self.leader.lock();
        if let Err(error) = send(&mut leader, Sig::Kill) {
            tracing::debug!(pid = ?*leader, %error, "group sweep at the leader's exit failed");
        }
        *leader = None;
    }

    /// Whether signals may still pass (the leader is unreaped).
    #[cfg(test)]
    pub(crate) fn is_open(&self) -> bool {
        self.leader.lock().is_some()
    }

    /// Runtime teardown or a last resort: SIGKILL the group (per the usual
    /// check), close the gate, and say whether the child was still provably
    /// ours right then (running or an unreaped zombie). Only then may the
    /// caller also kill it through its own `std::process::Child` handle: after
    /// `ECHILD` or an unknown state the pid may name another process.
    #[cfg(any(unix, test))]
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
        let mut leader = self.leader.lock();
        let Some(pid) = leader.take() else {
            return false;
        };
        let state = probe(pid);
        let leads_group = matches!(state, ChildState::Running | ChildState::Exited) && leads(pid);
        sink(sys::decide(Some(pid), state, leads_group).target);
        sys::owned_by_handle(state)
    }

    /// Closes the gate without a signal: for a leader whose state is not
    /// known (it may already be reaped).
    pub(crate) fn close(&self) {
        *self.leader.lock() = None;
    }
}

/// Signals `leader` per [`sys::decide`], after a non-reaping look at the
/// child right before the signal. The caller holds the gate lock. An exit
/// seen by another path (`ECHILD`) closes the gate here, with no signal.
fn send(leader: &mut Option<u32>, sig: Sig) -> Result<()> {
    let Some(pid) = *leader else {
        return Ok(());
    };
    let state = sys::child_state(pid);
    let leads_group =
        matches!(state, ChildState::Running | ChildState::Exited) && sys::leads_own_group(pid);
    let decision = sys::decide(Some(pid), state, leads_group);
    if decision.close {
        tracing::warn!(
            pid,
            "a child's exit was reaped outside fleet; its gate is closed unsignalled"
        );
        *leader = None;
    }
    deliver(decision.target, sig)
}

/// Sends `sig` to `target` (the one place the gate signals).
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
}
