//! Error type for the Codex adapter.

use std::sync::Arc;

use fleet_harness::HarnessError;

use crate::protocol::RpcError;

/// Everything that can go wrong talking to `codex app-server`.
///
/// Cheap to clone (the pool hands the same startup failure to every waiter).
#[derive(Debug, Clone, thiserror::Error)]
pub enum CodexError {
    /// The OS could not start the child because a file was missing.
    #[error("a file needed to start {0} was missing")]
    MissingStartFile(String),
    /// The binary could not be launched.
    #[error("failed to launch {program}: {message}")]
    Launch {
        /// Program that failed.
        program: String,
        /// Cause.
        message: String,
    },
    /// The connection to the app-server is gone (child exited, pipe closed,
    /// or the connection was shut down).
    #[error("connection closed: {0}")]
    Closed(Arc<str>),
    /// A request got no response in time.
    #[error("request `{method}` timed out")]
    Timeout {
        /// Method that timed out.
        method: &'static str,
    },
    /// The server answered a request with a JSON-RPC error.
    #[error("`{method}` failed: {error}")]
    Rpc {
        /// Method that failed.
        method: &'static str,
        /// The error object.
        error: RpcError,
    },
    /// The server (or we) violated the protocol.
    #[error("protocol error: {0}")]
    Protocol(String),
    /// The server returned a thread another live session already owns.
    #[error("thread `{0}` is already owned by another session")]
    Busy(String),
    /// Process termination was not confirmed.
    #[error("could not confirm codex app-server termination: {0}")]
    Shutdown(String),
    /// The pool is shutting down and refuses new work.
    #[error("pool is shutting down")]
    ShuttingDown,
    /// An earlier app-server has not confirmed that it released the thread,
    /// and the wait for it ran out. Retry later.
    #[error("The old Codex program may still run. Try again later. codex thread `{0}`")]
    Quarantined(String),
    /// The quarantine log could not be read, so which threads an earlier
    /// app-server may still hold is not known.
    #[error(
        "Fleet refuses each resume and fork of a Codex thread: its list of the threads that an earlier run may still hold is damaged ({0}). To try again does not help. An agent asks the person at this computer and changes nothing. The person runs `fleet daemon status` in a terminal (same `--home`, if used): it says what to do"
    )]
    QuarantineLog(String),
}

impl CodexError {
    /// Whether the server rejected the request because the session was
    /// archived (Codex resumes it after `thread/unarchive`).
    #[must_use]
    pub fn is_archived(&self) -> bool {
        matches!(self, Self::Rpc { error, .. } if error.message.contains("is archived"))
    }
}

impl From<CodexError> for HarnessError {
    fn from(err: CodexError) -> Self {
        match err {
            CodexError::MissingStartFile(program) => Self::MissingStartFile(program),
            CodexError::Launch { program, message } => Self::Launch { program, message },
            CodexError::Closed(_) | CodexError::ShuttingDown => Self::Closed,
            CodexError::Busy(_) => Self::Busy,
            CodexError::Timeout { method } => Self::Timeout(method),
            CodexError::Rpc { error, .. } if error.is_auth() => Self::Auth(error.message),
            CodexError::Rpc { method, error } => {
                Self::Protocol(format!("{method}: {}", error.message))
            }
            CodexError::Protocol(msg) => Self::Protocol(msg),
            err @ CodexError::Shutdown(_) => Self::Protocol(err.to_string()),
            err @ (CodexError::Quarantined(_) | CodexError::QuarantineLog(_)) => {
                Self::Unavailable(err.to_string())
            }
        }
    }
}
