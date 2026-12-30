//! Client errors.

use std::fmt;
use std::io;
use std::path::PathBuf;
use std::process::ExitStatus;
use std::time::Duration;

use fleet_protocol::{CodecError, ErrorCode, GoodbyeReason, ProtoError, ProtocolRange};

/// Result alias for client operations.
pub type Result<T, E = ClientError> = std::result::Result<T, E>;

/// Why a connection ended. Cheap to clone so that every waiter on a dying
/// connection can be told the same thing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DisconnectReason {
    /// The daemon sent `Goodbye`.
    Goodbye(GoodbyeReason),
    /// The daemon closed the socket without a `Goodbye`.
    Eof,
    /// The transport failed.
    Io(String),
    /// The daemon sent something this client cannot continue with.
    Protocol(String),
    /// This side closed the connection (all [`Client`](crate::Client) handles
    /// were dropped, or the writer finished).
    ClientClosed,
}

impl fmt::Display for DisconnectReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Goodbye(GoodbyeReason::Shutdown) => f.write_str("the daemon is shutting down"),
            Self::Goodbye(GoodbyeReason::LeaseExpired) => f.write_str("the client lease expired"),
            Self::Goodbye(GoodbyeReason::SlowConsumer) => {
                f.write_str("the daemon dropped this client for reading too slowly")
            }
            Self::Goodbye(GoodbyeReason::Reconnect) => {
                f.write_str("the daemon asks this client to connect again")
            }
            Self::Goodbye(other) => write!(f, "the daemon said goodbye ({other:?})"),
            Self::Eof => f.write_str("the daemon closed the connection"),
            Self::Io(e) => write!(f, "transport error: {e}"),
            Self::Protocol(e) => write!(f, "protocol error: {e}"),
            Self::ClientClosed => f.write_str("the client closed the connection"),
        }
    }
}

/// Failures while locating, launching or waiting for `fleetd`.
#[derive(Debug, thiserror::Error)]
pub enum SpawnError {
    /// No `fleetd` binary could be found.
    #[error(
        "could not find the `fleetd` binary (tried: {}); set FLEETD_BIN or put it next to `fleet` / on PATH",
        .tried.join(", ")
    )]
    NotFound {
        /// Places that were looked at, in order.
        tried: Vec<String>,
    },
    /// The OS refused to start the process.
    #[error("failed to launch {}", bin.display())]
    Launch {
        /// The binary.
        bin: PathBuf,
        /// Underlying error.
        #[source]
        source: io::Error,
    },
    /// The spawned daemon exited before serving.
    #[error("fleetd exited during startup ({status}){}", log_suffix(.log))]
    Exited {
        /// Exit status.
        status: ExitStatus,
        /// Tail of the daemon's stderr.
        log: String,
    },
    /// The daemon did not start serving in time.
    #[error("fleetd did not become ready within {after:?}{}", log_suffix(.log))]
    Timeout {
        /// How long we waited.
        after: Duration,
        /// Tail of the daemon's stderr.
        log: String,
    },
    /// The spawn lock could not be created or taken.
    #[error("cannot take the spawn lock {}", path.display())]
    Lock {
        /// The lock file.
        path: PathBuf,
        /// Underlying error.
        #[source]
        source: io::Error,
    },
}

fn log_suffix(log: &str) -> String {
    if log.trim().is_empty() {
        String::new()
    } else {
        format!(":\n{}", log.trim_end())
    }
}

/// Everything that can go wrong using a [`Client`](crate::Client).
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// No daemon is serving this data root.
    #[error("fleetd is not running (no daemon at {})", .0.display())]
    NotRunning(PathBuf),
    /// No daemon is running and startup is forbidden. The flag marks the session's own home.
    #[error(
        "fleetd is not running and starting it is disabled{}",
        if *.0 { "; the person must start Fleet" } else { "" }
    )]
    StartDisabled(bool),
    /// The instance lock is held, but the daemon cannot accept connections.
    #[error("fleetd is not accepting connections")]
    NotAcceptingConnections,
    /// The agent's session daemon is not running and must be started by its person.
    #[error(
        "fleetd is not running (no daemon at {}); the person must start fleet (agents must not start the person's daemon)",
        .0.display()
    )]
    NotRunningForSessionHome(PathBuf),
    /// A local I/O operation failed.
    #[error("{context}")]
    Io {
        /// What was being done.
        context: String,
        /// Underlying error.
        #[source]
        source: io::Error,
    },
    /// The peer violated the wire protocol (or a message could not be
    /// encoded).
    #[error("protocol error: {0}")]
    Protocol(String),
    /// The daemon answered with an error.
    #[error(transparent)]
    Daemon(#[from] ProtoError),
    /// The connection ended before the request completed.
    #[error("disconnected: {0}")]
    Disconnected(DisconnectReason),
    /// A request exceeded the client-side timeout. The daemon may still
    /// complete the work.
    #[error("`{method}` timed out after {after:?}")]
    Timeout {
        /// The method (or `handshake`).
        method: &'static str,
        /// The limit.
        after: Duration,
    },
    /// The daemon does not serve this method (checked locally against the
    /// `Welcome` manifest; nothing was sent).
    #[error("the daemon does not support `{method}`")]
    Unsupported {
        /// The method.
        method: &'static str,
    },
    /// A forced handoff to a daemon without
    /// `feature::SESSION_HANDOFF_NAMED_FORCE`: it could stop work nobody was
    /// shown, so nothing was sent.
    #[error(
        "this older daemon cannot limit a force to the tasks you name; it works after the person restarts Fleet"
    )]
    NamedForceUnsupported,
    #[error(
        "This older daemon cannot set an ACP select option. It works after the person restarts Fleet."
    )]
    SelectUnsupported,
    #[error(
        "The running Fleet daemon is too old to list more than one page of approvals. It works after the person restarts Fleet."
    )]
    ApprovalSnapshotUnsupported,
    /// The daemon answered with a response variant the method never returns.
    #[error("unexpected response to `{method}`: {got}")]
    UnexpectedResponse {
        /// The method.
        method: &'static str,
        /// Name of the variant received.
        got: String,
    },
    /// The daemon refused the handshake.
    #[error("the daemon rejected the connection: {}", rejection(*.0))]
    Rejected(GoodbyeReason),
    /// The daemon refused a connection that had only a session credential.
    #[error(
        "the daemon rejected the connection: {} (this connection had only a session credential)",
        rejection(*.0)
    )]
    SessionCredentialOnlyRejected(GoodbyeReason),
    /// The client and daemon share no protocol version.
    #[error("no common protocol version (client {client:?}, daemon {daemon:?})")]
    VersionMismatch {
        /// Versions this client speaks.
        client: ProtocolRange,
        /// Versions the daemon speaks.
        daemon: ProtocolRange,
    },
    /// The local IPC peer failed server identity verification.
    #[error("daemon identity verification failed: {0}")]
    ServerIdentity(String),
    /// Starting the daemon failed.
    #[error(transparent)]
    Spawn(#[from] SpawnError),
}

fn rejection(reason: GoodbyeReason) -> &'static str {
    match reason {
        GoodbyeReason::Unauthorized => "bad credentials (is the token file current?)",
        GoodbyeReason::VersionMismatch => "incompatible protocol version",
        GoodbyeReason::ProtocolViolation => "protocol violation",
        _ => "unspecified reason",
    }
}

impl ClientError {
    pub(crate) fn io(context: impl Into<String>, source: io::Error) -> Self {
        Self::Io {
            context: context.into(),
            source,
        }
    }

    pub(crate) fn unexpected(method: &'static str, got: &impl fmt::Debug) -> Self {
        /// Collects the leading identifier of a `Debug` rendering, then stops
        /// the formatter so a huge payload is never rendered.
        struct Name(String);
        impl fmt::Write for Name {
            fn write_str(&mut self, s: &str) -> fmt::Result {
                for c in s.chars() {
                    if c.is_alphanumeric() || c == '_' {
                        self.0.push(c);
                    } else {
                        return Err(fmt::Error);
                    }
                }
                Ok(())
            }
        }
        let mut name = Name(String::new());
        let _ = fmt::write(&mut name, format_args!("{got:?}"));
        Self::UnexpectedResponse {
            method,
            got: name.0,
        }
    }

    /// The daemon's error code, for [`ClientError::Daemon`].
    #[must_use]
    pub const fn code(&self) -> Option<ErrorCode> {
        match self {
            Self::Daemon(e) => Some(e.code),
            _ => None,
        }
    }

    /// Whether the daemon said the thing does not exist.
    #[must_use]
    pub fn is_not_found(&self) -> bool {
        self.code() == Some(ErrorCode::NotFound)
    }

    /// Whether no daemon is running.
    #[must_use]
    pub const fn is_not_running(&self) -> bool {
        matches!(
            self,
            Self::NotRunning(_) | Self::NotRunningForSessionHome(_)
        )
    }

    /// Whether the connection is gone (retrying needs a new connection).
    #[must_use]
    pub const fn is_disconnected(&self) -> bool {
        matches!(self, Self::Disconnected(_))
    }

    /// Whether retrying the same call later may succeed, per the daemon's
    /// error code or because the failure was a local timeout.
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Daemon(e) => e.code.is_transient(),
            Self::Timeout { .. } => true,
            _ => false,
        }
    }

    /// The daemon's retry hint, if it gave one.
    #[must_use]
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::Daemon(e) => e.retry_after_ms.map(Duration::from_millis),
            _ => None,
        }
    }

    /// Whether a Windows connect attempt encountered a superseded discovery record
    /// (the named pipe server exited or a different same-user daemon PID answered).
    #[cfg(windows)]
    #[must_use]
    pub fn is_outdated_discovery(&self) -> bool {
        matches!(
            self,
            Self::Io { source, .. } if fleet_core::win_ipc_acl::is_outdated_pipe_server(source)
        )
    }

    /// Whether a connection attempt that failed this way is worth repeating
    /// shortly while the daemon is starting or restarting.
    #[must_use]
    pub(crate) fn is_retryable_connect(&self) -> bool {
        match self {
            Self::NotRunning(_)
            | Self::NotRunningForSessionHome(_)
            | Self::Timeout { .. }
            | Self::Disconnected(_) => true,
            Self::Io { source, .. } => {
                #[cfg(windows)]
                {
                    if matches!(source.raw_os_error(), Some(32 | 233)) {
                        return true;
                    }
                    if source.kind() == io::ErrorKind::ConnectionAborted {
                        return fleet_core::win_ipc_acl::is_outdated_pipe_server(source);
                    }
                }
                matches!(
                    source.kind(),
                    io::ErrorKind::ConnectionReset
                        | io::ErrorKind::ConnectionAborted
                        | io::ErrorKind::BrokenPipe
                        | io::ErrorKind::UnexpectedEof
                        | io::ErrorKind::NotFound
                        | io::ErrorKind::ConnectionRefused
                )
            }
            _ => false,
        }
    }
}

impl From<CodecError> for ClientError {
    fn from(error: CodecError) -> Self {
        match error {
            CodecError::Io(source) => Self::io("connection", source),
            other => Self::Protocol(other.to_string()),
        }
    }
}
