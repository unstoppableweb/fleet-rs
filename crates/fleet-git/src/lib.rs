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

pub(crate) fn path_key(path: &std::path::Path) -> std::path::PathBuf {
    #[cfg(windows)]
    {
        let stripped =
            fleet_core::win_fs::strip_verbatim(&path.to_string_lossy()).replace('/', r"\");
        let trimmed = stripped.trim_end_matches('\\');
        let normalized = if trimmed.len() == 2 && trimmed.as_bytes()[1] == b':' {
            format!(r"{trimmed}\")
        } else if trimmed.is_empty() && !stripped.is_empty() {
            r"\".to_owned()
        } else {
            trimmed.to_owned()
        };
        std::path::PathBuf::from(normalized.to_lowercase())
    }
    #[cfg(not(windows))]
    {
        path.to_owned()
    }
}

#[cfg(windows)]
fn strip_verbatim_path(path: std::path::PathBuf) -> std::path::PathBuf {
    if let Some(s) = path.to_str() {
        std::path::PathBuf::from(fleet_core::win_fs::strip_verbatim(s))
    } else {
        path
    }
}

pub(crate) fn canonicalize(path: &std::path::Path) -> std::io::Result<std::path::PathBuf> {
    let canon = std::fs::canonicalize(path)?;
    #[cfg(windows)]
    {
        Ok(strip_verbatim_path(canon))
    }
    #[cfg(not(windows))]
    {
        Ok(canon)
    }
}

pub(crate) async fn canonicalize_async(
    path: &std::path::Path,
) -> std::io::Result<std::path::PathBuf> {
    let canon = tokio::fs::canonicalize(path).await?;
    #[cfg(windows)]
    {
        Ok(strip_verbatim_path(canon))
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
