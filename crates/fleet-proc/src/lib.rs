//! Child process supervision: process groups, kill ladder, stderr capture, orphan sweep.
//!
//! - [`Supervisor::spawn`] starts every child as the leader of its **own
//!   process group**, so signals and cleanup always cover grandchildren.
//! - [`Child::shutdown`] runs the ladder: close stdin (only if the [`Child`]
//!   still holds it; a pipe taken via [`Child::take_stdin`] is the caller's
//!   to close) → grace → SIGTERM the group → grace → SIGKILL the group →
//!   reap. Signalling errors never abort the ladder; only a reap timeout is
//!   an error. [`Child::kill_tree`] skips straight to SIGKILL. Dropping a
//!   running [`Child`] SIGKILLs its group.
//! - The moment a leader is reaped (it exited or crashed on its own) the
//!   supervisor SIGKILLs whatever is left in its group, so grandchildren
//!   (MCP servers, background shells) never outlive their leader.
//! - stderr is drained continuously into a bounded ring
//!   ([`Child::stderr_tail`]); a child can never block on a full pipe.
//! - [`OrphanRegistry`] records `{pid, pgid, start_time}` of live children in
//!   a file so a restarted daemon can [`sweep`](OrphanRegistry::sweep) groups a
//!   crashed predecessor left behind, with pid-reuse protection. Unix
//!   enumerates group members; Windows marks job-owned records so exited
//!   leaders prove gone while legacy records fail closed.
//!
//! Unix (Linux, macOS) and Windows are supported. On Windows, each child is
//! spawned suspended via `CreateProcessW` with `CREATE_NO_WINDOW` and assigned
//! to an anonymous non-inheritable Job Object (`KILL_ON_JOB_CLOSE`) before
//! resume. Fleet registers for exit notification with
//! `RegisterWaitForSingleObject`. Other targets
//! compile with stubs that return [`ProcError::Unsupported`] for group
//! signalling.
//!
//! # Reaping cost
//!
//! On Linux leaders are reaped through `tokio::process` (a `pidfd` per
//! child: O(1) per exit). On macOS tokio reacts to every `SIGCHLD` by checking
//! *all* outstanding children, which is O(children) per child exit, so
//! macOS uses a dedicated kqueue `EVFILT_PROC | NOTE_EXIT` reaper instead
//! (see [`ReaperKind`] and `docs/perf/scale.md` for the numbers).
//! `FLEET_PROC_REAPER=tokio` forces tokio on Unix (ignored on Windows).
//!
//! This crate is a generic leaf: it knows nothing about agents or sessions.
//!
//! The spawn setup sets the default disposition for each of SIGHUP, SIGINT
//! and SIGQUIT that is ignored. Exec resets a signal that has a handler.
//! On macOS, `unsafe` also covers `libc::proc_pidinfo` and `sysctl`
//! (`KERN_PROC_PID`) to read a process's start time and parent, and
//! `libc::proc_listpids` to list a process group's members (see
//! [`identity`]), libproc's process listing and path queries for checkout
//! holders (see [`holders`]), `libc::proc_pid_rusage` to read a running child's
//! memory use, `libc::sysctlbyname` for the available memory ([`commands`]), and
//! the single `rustix` `kevent` call of the kqueue reaper. Linux reads `/proc` and uses `unsafe` to register a leader's
//! `pidfd` with tokio (`AsyncFd::register`). Every block has a local safety
//! comment.

#![cfg_attr(
    target_os = "macos",
    expect(
        unsafe_code,
        reason = "macOS process inspection and kqueue reaping require OS calls"
    )
)]
#![cfg_attr(
    windows,
    expect(
        unsafe_code,
        reason = "Windows process supervision and inspection require OS FFI calls"
    )
)]

mod capture;
mod child;
pub mod commands;
mod error;
mod exit;
mod gate;
pub mod holders;
pub mod identity;
pub mod orphan;
mod reaper;
mod ring;
mod spec;
mod supervisor;
mod sys;
#[cfg(windows)]
mod win_job;

pub use child::{Child, ShutdownLadder, ShutdownOutcome, ShutdownStage};

/// Installs a `SIGCHLD` handler so the kernel never reaps fleet's children
/// by itself (an inherited `SIGCHLD` = `SIG_IGN` would). Call once at daemon
/// start, inside the tokio runtime, before any child is spawned;
/// [`Supervisor::spawn`] also calls it. Children still start with the
/// default disposition.
///
/// # Errors
///
/// The handler could not be installed (no tokio runtime with signals).
pub fn claim_sigchld() -> std::io::Result<()> {
    sys::claim_sigchld()
}

#[cfg(windows)]
type WinJob = std::io::Result<std::sync::Arc<std::os::windows::io::OwnedHandle>>;
/// Creates the per-daemon named Windows Job Object configured with
/// `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` for passing to
/// [`Supervisor::with_outer_job`].
///
/// # Errors
///
/// Returns an I/O error if the Job Object cannot be created or configured.
#[cfg(windows)]
pub fn create_agents_job() -> WinJob {
    win_job::JobHandle::create_agents_job().map(|j| std::sync::Arc::new(j.into_owned_handle()))
}
/// Creates a named owner-only Windows Job Object (`KILL_ON_JOB_CLOSE`), failing if `name` exists.
#[cfg(windows)]
pub fn create_named_agents_job(name: &str) -> WinJob {
    win_job::JobHandle::create_named(name).map(|j| std::sync::Arc::new(j.into_owned_handle()))
}
/// Creates an anonymous Windows Job Object (`KILL_ON_JOB_CLOSE`).
#[cfg(windows)]
pub fn create_anonymous_job() -> WinJob {
    win_job::JobHandle::create().map(|j| std::sync::Arc::new(j.into_owned_handle()))
}

pub use error::{HolderProcess, ProcError, Result};
pub use exit::ExitKind;
#[cfg(any(target_os = "macos", windows))]
pub use identity::process_start_time_and_exit;
#[cfg(windows)]
pub use identity::{
    ParentChain, ParentChainStop, handle_is_alive, live_process_start_time,
    walk_parent_chain_current, walk_parent_chain_from_handle, walk_parent_chain_from_handle_cancel,
};
pub use identity::{
    StartTime, parent_pid, parent_pid_async, process_exists, process_is_zombie, process_start_time,
    session_id, start_time_unix_secs,
};
pub use orphan::{
    Incomplete, OrphanRecord, OrphanRegistry, ProcessLook, RunningProcess, SweepReport,
    look_at_process,
};
pub use reaper::{ReaperKind, Started};
pub use spec::{
    EnvPolicy, HARNESS_FALLBACK_DIRS, Priority, SAFE_ENV_ALLOWLIST, SpawnSpec, StdioMode,
    harness_path,
};
pub use supervisor::{
    ChildInfo, DEFAULT_STDERR_TAIL_BYTES, ShutdownAllReport, Supervisor, SupervisorConfig,
};
#[cfg(windows)]
pub use win_job::{
    AgentsJobCheck, WinEnvKey, agents_job_exists, check_process_in_any_agents_job,
    windows_env_key_cmp, windows_env_key_eq, windows_env_key_fold,
};

#[cfg(all(test, unix))]
mod tests;
#[cfg(all(test, windows))]
mod win_tests;
