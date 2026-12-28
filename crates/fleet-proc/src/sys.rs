//! Thin platform layer: signalling process groups and priorities.
//!
//! Unix paths use safe `rustix` wrappers, except one `libc` call that reads a
//! child's memory use on macOS; non-Unix targets return
//! [`ProcError::Unsupported`]. Every signal goes through `pid_of`, which
//! refuses anything that is not a positive pid greater than 1.

#[cfg(not(windows))]
use crate::error::ProcError;
use crate::error::Result;

/// The two signals the ladder uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Sig {
    Term,
    Kill,
}

/// Where a signal for a supervised child may go.
#[cfg(any(not(windows), test))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Target {
    /// The child's own process group (the group id is the child's pid).
    Group(u32),
    /// Only the child: it no longer leads the group it was started in.
    Leader(u32),
    /// Nothing: the child was reaped (or is about to be), or the pid is not
    /// one that may be signalled.
    Nothing,
}

/// Decides where a signal for a supervised child goes. Pure: sends nothing.
///
/// `unreaped` is the child's pid while it is still unreaped (`None` once the
/// reap path closed its gate); `leads_group` is whether, checked right
/// before the signal, the child's process group id equals its pid.
#[cfg(any(not(windows), test))]
pub(crate) fn target(unreaped: Option<u32>, leads_group: bool) -> Target {
    match unreaped {
        Some(pid) if valid_pid(pid) && leads_group => Target::Group(pid),
        Some(pid) if valid_pid(pid) => Target::Leader(pid),
        _ => Target::Nothing,
    }
}

/// What a non-reaping look (`waitid(WEXITED | WNOHANG | WNOWAIT)`) says about
/// a child whose gate is open.
#[cfg(any(not(windows), test))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    all(not(unix), not(windows), not(test)),
    expect(
        dead_code,
        reason = "Unix waitid child states are only constructed on Unix"
    )
)]
pub(crate) enum ChildState {
    /// It runs.
    Running,
    /// It exited and is not reaped: its zombie holds the pid and group id.
    Exited,
    /// `ECHILD`: it is no unreaped child of ours. Its exit was seen and
    /// reaped by another path (the kernel, when `SIGCHLD` is ignored), so the
    /// pid may already belong to someone else.
    NotOurs,
    /// Any other error: the state cannot be read.
    Unknown,
}

/// What [`decide`] tells the gate to do.
#[cfg(any(not(windows), test))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Decision {
    /// Where the signal goes.
    pub(crate) target: Target,
    /// Close the gate for good: the child's exit was observed elsewhere.
    pub(crate) close: bool,
}

/// The gate's whole decision, made right before a signal. Pure: sends
/// nothing. Only a child that is unreaped and seen running or as an
/// unreaped zombie is signalled; `NotOurs` closes the gate; an unknown state
/// sends nothing and leaves the gate as it is.
#[cfg(any(not(windows), test))]
pub(crate) fn decide(unreaped: Option<u32>, state: ChildState, leads_group: bool) -> Decision {
    match (unreaped, state) {
        (Some(_), ChildState::NotOurs) => Decision {
            target: Target::Nothing,
            close: true,
        },
        (Some(_), ChildState::Running | ChildState::Exited) => Decision {
            target: target(unreaped, leads_group),
            close: false,
        },
        _ => Decision {
            target: Target::Nothing,
            close: false,
        },
    }
}

/// Whether a child may still be signalled through its own
/// `std::process::Child` handle, from what the gate saw right before it
/// closed: only a child seen running or as an unreaped zombie is still ours.
/// `NotOurs` (reaped by another path) or an unknown state: never. Pure.
#[cfg(any(unix, test))]
pub(crate) fn owned_by_handle(state: ChildState) -> bool {
    matches!(state, ChildState::Running | ChildState::Exited)
}

/// A pid that may be signalled: greater than 1 and a positive `pid_t`.
/// 0 would mean "our own group", 1 is init, and anything above `i32::MAX`
/// would turn into a negative (group or broadcast) target.
#[cfg(any(not(windows), test))]
fn valid_pid(raw: u32) -> bool {
    i32::try_from(raw).is_ok_and(|p| p > 1)
}

/// The `VmHWM` value of a `/proc/<pid>/status` text, in bytes. A missing line is
/// an error and not zero: the caller must not take it for a good check.
#[cfg(any(target_os = "linux", all(unix, test)))]
fn peak_from_status(status: &str) -> std::io::Result<u64> {
    let line = status.lines().find_map(|line| line.strip_prefix("VmHWM:"));
    line.and_then(|line| line.trim().strip_suffix(" kB")?.parse::<u64>().ok())
        .and_then(|kib| kib.checked_mul(1024))
        .ok_or_else(|| std::io::ErrorKind::InvalidData.into())
}

/// Nice value applied for [`crate::Priority::Background`].
pub(crate) const BACKGROUND_NICE: i32 = 10;

#[cfg(unix)]
mod imp {
    use super::{ProcError, Result, Sig};
    use rustix::io::Errno;
    use rustix::process::{self, Pid, Signal};

    /// The one pid check: see [`super::valid_pid`].
    fn pid_of(raw: u32) -> Option<Pid> {
        if !super::valid_pid(raw) {
            return None;
        }
        i32::try_from(raw).ok().and_then(Pid::from_raw)
    }

    /// The highest memory footprint of `raw` since its start, in bytes.
    #[cfg(target_os = "macos")]
    pub(crate) fn peak_memory(raw: u32) -> std::io::Result<u64> {
        let pid = pid_of(raw).ok_or(std::io::ErrorKind::InvalidInput)?;
        let mut usage = std::mem::MaybeUninit::<libc::rusage_info_v4>::zeroed();
        // SAFETY: `usage` is a writable buffer of the type that this flavor
        // fills. The call keeps no pointer to it.
        let result = unsafe {
            libc::proc_pid_rusage(
                pid.as_raw_nonzero().get(),
                libc::RUSAGE_INFO_V4,
                usage.as_mut_ptr().cast(),
            )
        };
        if result != 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: the buffer started zeroed, a valid value for this all-integer
        // struct, and the call succeeded.
        let usage = unsafe { usage.assume_init() };
        Ok(usage
            .ri_lifetime_max_phys_footprint
            .max(usage.ri_phys_footprint))
    }

    /// The highest resident memory of `raw` since its start, in bytes.
    #[cfg(target_os = "linux")]
    pub(crate) fn peak_memory(raw: u32) -> std::io::Result<u64> {
        super::peak_from_status(&std::fs::read_to_string(format!("/proc/{raw}/status"))?)
    }

    /// Limits the address space of `raw`. The second call returns the limit that
    /// the first one set.
    #[cfg(target_os = "linux")]
    pub(crate) fn limit_address_space(raw: u32, bytes: u64) -> std::io::Result<()> {
        let pid = pid_of(raw).ok_or(std::io::ErrorKind::InvalidInput)?;
        let limit = process::Rlimit {
            current: Some(bytes),
            maximum: Some(bytes),
        };
        process::prlimit(Some(pid), process::Resource::As, limit)?;
        if process::prlimit(Some(pid), process::Resource::As, limit)? != limit {
            return Err(std::io::ErrorKind::Other.into());
        }
        Ok(())
    }

    /// A non-reaping look at our child `raw` (see [`super::ChildState`]).
    pub(crate) fn child_state(raw: u32) -> super::ChildState {
        use super::ChildState;
        use rustix::process::{WaitId, WaitIdOptions, waitid};
        let Some(pid) = pid_of(raw) else {
            return ChildState::Unknown;
        };
        let options = WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT;
        loop {
            return match waitid(WaitId::Pid(pid), options) {
                Ok(None) => ChildState::Running,
                Ok(Some(_)) => ChildState::Exited,
                Err(Errno::INTR) => continue,
                Err(Errno::CHILD) => ChildState::NotOurs,
                Err(_) => ChildState::Unknown,
            };
        }
    }

    /// Stops the kernel from reaping our children by itself: with `SIGCHLD`
    /// ignored (an inherited `SIG_IGN`), Linux and macOS reap an exited
    /// child at once, so its pid could be reused while its gate looks open.
    /// Installing a handler (tokio's, kept for the life of the process) ends
    /// that; `SA_NOCLDWAIT`, the other way to get it, does not survive
    /// `exec`. Children still start with the default disposition, because
    /// `exec` resets a caught signal to `SIG_DFL`. Needs a tokio runtime.
    pub(crate) fn claim_sigchld() -> std::io::Result<()> {
        use std::sync::atomic::{AtomicBool, Ordering};
        static CLAIMED: AtomicBool = AtomicBool::new(false);
        if CLAIMED.load(Ordering::Acquire) {
            return Ok(());
        }
        // Dropping the stream keeps the handler: tokio never removes one.
        drop(tokio::signal::unix::signal(
            tokio::signal::unix::SignalKind::child(),
        )?);
        CLAIMED.store(true, Ordering::Release);
        Ok(())
    }

    /// Whether `raw` (an unreaped child of ours) still leads the process
    /// group it was started in: its group id equals its pid. Linux's
    /// `getpgid` reports a zombie's group; macOS answers `ESRCH` for one, so
    /// there one `KERN_PROC_PID` query for that one pid is asked instead.
    /// O(1) per call: never a process-table scan.
    pub(crate) fn leads_own_group(raw: u32) -> bool {
        let Some(pid) = pid_of(raw) else {
            return false;
        };
        match process::getpgid(Some(pid)) {
            Ok(pgid) => pgid == pid,
            Err(Errno::SRCH) => crate::identity::process_group(raw) == Some(raw),
            Err(_) => false,
        }
    }

    fn signal(sig: Sig) -> Signal {
        match sig {
            Sig::Term => Signal::TERM,
            Sig::Kill => Signal::KILL,
        }
    }

    /// Signal an entire process group. `ESRCH` (already gone) is success,
    /// and so is `EPERM`: macOS returns it for a group whose only member is
    /// a zombie, and a group we may not signal is not one we own.
    pub(crate) fn kill_group(pgid: u32, sig: Sig) -> Result<()> {
        let Some(pid) = pid_of(pgid) else {
            return Ok(());
        };
        match process::kill_process_group(pid, signal(sig)) {
            Ok(()) | Err(Errno::SRCH | Errno::PERM) => Ok(()),
            Err(e) => Err(ProcError::Signal {
                pid: pgid,
                source: e.into(),
            }),
        }
    }

    /// Signal a single process. `ESRCH` is success.
    pub(crate) fn kill_pid(raw: u32, sig: Sig) -> Result<()> {
        let Some(pid) = pid_of(raw) else {
            return Ok(());
        };
        match process::kill_process(pid, signal(sig)) {
            Ok(()) | Err(Errno::SRCH) => Ok(()),
            Err(e) => Err(ProcError::Signal {
                pid: raw,
                source: e.into(),
            }),
        }
    }

    /// Whether any process (zombies included) remains in the group. Reads
    /// the process table; sends nothing, not even a signal-0 probe.
    #[cfg(test)]
    pub(crate) fn group_exists(pgid: u32) -> bool {
        // An incomplete list counts as "present": the tests wait on it.
        crate::identity::group_members(pgid).is_none_or(|members| !members.is_empty())
    }

    /// True if `pgid` is the process group of the calling process.
    pub(crate) fn is_own_group(pgid: u32) -> bool {
        i32::try_from(pgid).is_ok_and(|g| g == process::getpgrp().as_raw_nonzero().get())
    }

    /// Set the nice value of a whole process group.
    pub(crate) fn set_group_nice(pgid: u32, nice: i32) -> Result<()> {
        let Some(pid) = pid_of(pgid) else {
            return Ok(());
        };
        process::setpriority_pgrp(Some(pid), nice).map_err(|e| ProcError::Io {
            context: "setpriority",
            source: e.into(),
        })
    }
}

#[cfg(not(unix))]
mod imp {
    use super::Result;
    #[cfg(not(windows))]
    use super::{ProcError, Sig};

    #[cfg(not(windows))]
    pub(crate) fn kill_group(_pgid: u32, _sig: Sig) -> Result<()> {
        Err(ProcError::Unsupported("process-group signalling"))
    }
    #[cfg(not(windows))]
    pub(crate) fn kill_pid(_pid: u32, _sig: Sig) -> Result<()> {
        Err(ProcError::Unsupported("signalling"))
    }
    #[cfg(not(windows))]
    pub(crate) fn leads_own_group(_pid: u32) -> bool {
        false
    }
    #[cfg(not(windows))]
    pub(crate) fn child_state(_pid: u32) -> super::ChildState {
        super::ChildState::Unknown
    }
    #[expect(
        clippy::unnecessary_wraps,
        reason = "matches the Unix signature; SIGCHLD does not exist outside Unix"
    )]
    pub(crate) fn claim_sigchld() -> std::io::Result<()> {
        Ok(())
    }
    pub(crate) fn is_own_group(_pgid: u32) -> bool {
        false
    }
    #[expect(
        clippy::unnecessary_wraps,
        reason = "matches the Unix signature; priorities are a no-op outside Unix"
    )]
    pub(crate) fn set_group_nice(_pgid: u32, _nice: i32) -> Result<()> {
        // Documented no-op: priorities are not applied outside Unix.
        Ok(())
    }
}

#[cfg(all(unix, test))]
pub(crate) use imp::group_exists;
#[cfg(target_os = "linux")]
pub(crate) use imp::limit_address_space;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) use imp::peak_memory;
#[cfg(not(windows))]
pub(crate) use imp::{child_state, kill_group, kill_pid, leads_own_group};
pub(crate) use imp::{claim_sigchld, is_own_group, set_group_nice};

#[cfg(all(unix, test))]
#[test]
fn peak_memory_needs_one_valid_line() {
    let read = |line: &str| peak_from_status(&format!("Name:\tx\n{line}Threads:\t1\n")).ok();
    assert_eq!(read("VmHWM:\t    2048 kB\n"), Some(2048 * 1024));
    let large = format!("VmHWM:\t{} kB\n", u64::MAX);
    for bad in [
        "",
        "VmHWM:\t2048\n",
        "VmHWM:\tx kB\n",
        "VmHWM:\t-1 kB\n",
        &large,
    ] {
        assert_eq!(read(bad), None, "{bad:?}");
    }
}

#[cfg(test)]
mod target_tests {
    //! The signal decision, checked without sending any signal.
    use super::{ChildState, Decision, Target, decide, owned_by_handle, target};

    #[test]
    fn a_reaped_child_gets_nothing() {
        assert_eq!(target(None, true), Target::Nothing);
        assert_eq!(target(None, false), Target::Nothing);
    }

    #[test]
    fn pids_that_are_not_greater_than_one_or_not_positive_get_nothing() {
        for pid in [0, 1, 0x8000_0000, u32::MAX] {
            assert_eq!(target(Some(pid), true), Target::Nothing, "{pid}");
            assert_eq!(target(Some(pid), false), Target::Nothing, "{pid}");
        }
    }

    #[test]
    fn an_exit_seen_by_another_path_closes_the_gate_and_sends_nothing() {
        let closed = Decision {
            target: Target::Nothing,
            close: true,
        };
        assert_eq!(decide(Some(4242), ChildState::NotOurs, true), closed);
        assert_eq!(decide(Some(4242), ChildState::NotOurs, false), closed);
    }

    #[test]
    fn an_unknown_state_sends_nothing_and_keeps_the_gate() {
        let keep = Decision {
            target: Target::Nothing,
            close: false,
        };
        assert_eq!(decide(Some(4242), ChildState::Unknown, true), keep);
        for state in [
            ChildState::Running,
            ChildState::Exited,
            ChildState::NotOurs,
            ChildState::Unknown,
        ] {
            assert_eq!(decide(None, state, true), keep, "{state:?}: closed gate");
        }
    }

    #[test]
    fn a_running_or_unreaped_child_gets_the_target() {
        for state in [ChildState::Running, ChildState::Exited] {
            let d = decide(Some(4242), state, true);
            assert_eq!(d.target, Target::Group(4242), "{state:?}");
            assert!(!d.close);
            assert_eq!(
                decide(Some(4242), state, false).target,
                Target::Leader(4242)
            );
            assert_eq!(decide(Some(1), state, true).target, Target::Nothing);
        }
    }

    #[test]
    fn only_a_child_seen_as_ours_may_be_killed_through_its_handle() {
        assert!(owned_by_handle(ChildState::Running));
        assert!(owned_by_handle(ChildState::Exited));
        assert!(
            !owned_by_handle(ChildState::NotOurs),
            "reaped by another path"
        );
        assert!(!owned_by_handle(ChildState::Unknown));
    }

    #[test]
    fn an_unreaped_leader_gets_its_group_or_only_itself() {
        assert_eq!(target(Some(4242), true), Target::Group(4242));
        assert_eq!(target(Some(4242), false), Target::Leader(4242));
    }
}
