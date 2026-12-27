//! Error type for the crate.

use std::io;
use std::path::PathBuf;

/// A process whose working directory or executable is inside a checkout, or an
/// unverified process that prevents checkout reuse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HolderProcess {
    /// Process identifier.
    pub pid: u32,
    /// Executable image basename when available.
    pub image: Option<String>,
    /// Static refusal reason when the process could not be verified clear.
    pub reason: Option<&'static str>,
}

fn format_holders(holders: &[HolderProcess]) -> String {
    holders
        .iter()
        .map(|holder| {
            let image = match holder.image.as_deref() {
                Some(image) if !image.is_empty() => image,
                _ => "unknown",
            };
            match holder.reason {
                Some(reason) => format!("{} ({image}: {reason})", holder.pid),
                None => format!("{} ({image})", holder.pid),
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Everything that can go wrong supervising a child process.
#[derive(Debug, thiserror::Error)]
pub enum ProcError {
    #[error("could not register the child process: {0}")]
    Registration(#[source] io::Error),
    /// `exec`/`posix_spawn` failed (missing binary, bad cwd, EMFILE, ...).
    #[error("failed to spawn `{program}`: {source}")]
    Spawn {
        /// Program that was being started.
        program: String,
        /// Underlying OS error.
        #[source]
        source: io::Error,
    },
    /// Sending a signal to a process or group failed (other than "already gone").
    #[error("failed to signal pid/pgid {pid}: {source}")]
    Signal {
        /// Target pid or process-group id.
        pid: u32,
        /// Underlying OS error.
        #[source]
        source: io::Error,
    },
    /// Other I/O failure, with context.
    #[error("{context}: {source}")]
    Io {
        /// What was being attempted.
        context: &'static str,
        /// Underlying OS error.
        #[source]
        source: io::Error,
    },
    /// Orphan-registry file could not be read or written.
    #[error("orphan registry {}: {source}", path.display())]
    Registry {
        /// Registry file path.
        path: PathBuf,
        /// Underlying OS error.
        #[source]
        source: io::Error,
    },
    /// `waitpid` failed for the child (the OS error kind is preserved).
    #[error("waiting for pid {pid} failed: {kind}")]
    Wait {
        /// Child pid.
        pid: u32,
        /// Kind of the underlying error.
        kind: io::ErrorKind,
    },
    /// The supervision task for the child vanished (runtime shutting down).
    #[error("supervision task for pid {pid} was lost")]
    TaskLost {
        /// Child pid.
        pid: u32,
    },
    /// The child survived SIGKILL for the whole reap grace (uninterruptible sleep?).
    #[error("pid {pid} was not reaped after SIGKILL")]
    ReapTimeout {
        /// Child pid.
        pid: u32,
        stage: crate::ShutdownStage,
    },
    /// Processes still refer to a checkout after the holder sweep.
    #[error("worktree still has process holders: {pids:?}")]
    HoldersRemain {
        /// Pids whose cwd or executable remains inside the checkout.
        pids: Vec<u32>,
    },
    /// The checkout is not the folder that the caller proved.
    #[error("the folder was replaced. Look at it, then try the reuse again by its name")]
    FolderReplaced,
    /// Processes with a working directory, executable, or unverified state inside
    /// a checkout were detected and not terminated.
    #[error("worktree has active process holders: {}", format_holders(holders))]
    HoldersDetected {
        /// Processes whose working directory, executable, or unverified state
        /// prevents checkout reuse.
        holders: Vec<HolderProcess>,
    },
    /// The supervisor is shutting down and refuses new children.
    #[error("supervisor is shutting down")]
    ShuttingDown,
    /// Operation is not implemented on this platform.
    #[error("{0} is not supported on this platform")]
    Unsupported(&'static str),
}

/// Crate result alias.
pub type Result<T, E = ProcError> = std::result::Result<T, E>;
