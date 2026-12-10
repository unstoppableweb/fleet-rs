//! Budgeted git execution, bare mirrors, worktree lifecycle and status tracking.
//!
//! Every git invocation in fleet goes through [`GitRunner`]: a global
//! concurrency budget with priority classes, a per-mirror lock for mutating
//! operations, a fixed non-interactive environment and per-call timeouts.
//! On top of it sit pure [`parse`]rs, [`mirror`] and [`worktree`] operations,
//! a crash-resumable [`reaper`] for removed checkouts, one [`watch`]er per
//! mirror, and a single-flight [`status::StatusScheduler`].

pub mod attach;
pub mod diffstat;
pub mod error;
pub mod mirror;
pub mod parse;
pub mod reaper;
pub mod reuse;
pub mod runner;
pub mod seed;
mod sem;
pub mod source;
pub mod status;
mod untracked;
pub mod watch;
#[cfg(windows)]
mod win_job;
pub mod worktree;

pub(crate) fn canonicalize(path: &std::path::Path) -> std::io::Result<std::path::PathBuf> {
    #[cfg(windows)]
    {
        fleet_core::win_fs::canonicalize(path)
    }
    #[cfg(not(windows))]
    {
        std::fs::canonicalize(path)
    }
}

pub(crate) async fn canonicalize_async(
    path: &std::path::Path,
) -> std::io::Result<std::path::PathBuf> {
    let canon = tokio::fs::canonicalize(path).await?;
    #[cfg(windows)]
    {
        Ok(fleet_core::win_fs::strip_verbatim_prefix(&canon))
    }
    #[cfg(not(windows))]
    {
        Ok(canon)
    }
}

pub use diffstat::{
    CommittedCache, DiffBase, DiffCache, DiffInputs, DiffStats, LineDelta, UncommittedCache,
};
pub use error::GitError;
pub use parse::{Tracking, WorktreeEntry};
pub use reaper::Reaper;
pub use runner::{
    GitCall, GitOutput, GitRunner, GitStats, Priority, RepoGuard, RunnerConfig, WaitStats,
};
pub use status::{
    DiffInputsProvider, SchedulerStats, StatusScheduler, StatusUpdate, status, status_with_diff,
    tracking,
};
pub use watch::{MAIN_CHECKOUT, MirrorWatcher, ProbeStop, Roots, WatchConfig, WatchEvent};
