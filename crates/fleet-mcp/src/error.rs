//! Errors: the crate's public [`Error`] (transport/serve failures) and the
//! internal [`ToolError`] (what a tool call can fail with, rendered as an
//! actionable message for the calling model).

use std::net::SocketAddr;

use fleet_client::ClientError;
use fleet_protocol::ErrorCode;
use fleet_protocol::error::ACP_PROMPT_DELIVERY_UNKNOWN;

/// Failures of the MCP servers themselves (not of a single tool call).
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The HTTP listener address is not a loopback address.
    #[error(
        "refusing to listen on {0}: the HTTP MCP endpoint is loopback-only (use 127.0.0.1 or ::1)"
    )]
    NotLoopback(SocketAddr),
    /// The bearer token is unusable.
    #[error("invalid bearer token: {0}")]
    BadToken(&'static str),
    /// A socket or stream failed.
    #[error("{context}: {source}")]
    Io {
        /// What was being done.
        context: &'static str,
        /// Underlying error.
        #[source]
        source: std::io::Error,
    },
    /// The MCP session could not be established or ended abnormally.
    #[error("MCP session failed: {0}")]
    Session(String),
}

/// Result alias for the serve entry points.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Why a tool call failed. Rendered into the tool result with
/// `isError: true`, so the calling model sees the message and can recover.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ToolError {
    /// The arguments are well-formed JSON but not acceptable.
    #[error("{0}")]
    Invalid(String),
    /// The daemon accepted the request but the work failed.
    #[error("{0}")]
    Failed(String),
    /// Talking to the daemon failed.
    #[error(transparent)]
    Client(#[from] ClientError),
}

impl ToolError {
    pub(crate) fn invalid(message: impl Into<String>) -> Self {
        Self::Invalid(message.into())
    }

    pub(crate) fn failed(message: impl Into<String>) -> Self {
        Self::Failed(message.into())
    }

    /// The message shown to the model: what happened and what to do next.
    pub(crate) fn message(&self) -> String {
        match self {
            Self::Invalid(m) => format!("invalid arguments: {m}"),
            Self::Failed(m) => m.clone(),
            Self::Client(e) => client_message(e),
        }
    }
}

fn client_message(error: &ClientError) -> String {
    match error {
        ClientError::NotRunning(_) | ClientError::Spawn(_) => format!(
            "{error}. The fleet daemon could not be reached or started; \
             check that `fleetd` is installed (set FLEETD_BIN) and FLEET_HOME points at the right data root, then retry."
        ),
        ClientError::Daemon(e) => {
            if matches!(e.code, ErrorCode::Unavailable | ErrorCode::Timeout)
                && e.message == ACP_PROMPT_DELIVERY_UNKNOWN
            {
                return e.to_string();
            }
            let hint = match e.code {
                ErrorCode::NotFound => {
                    "Check the id: list valid ones with fleet_projects, fleet_worktrees, fleet_worktree_groups or fleet_sessions."
                }
                ErrorCode::InvalidRequest => "Fix the arguments and retry.",
                ErrorCode::StateMismatch => {
                    "No message was sent; inspect actual_state before deciding whether to retry."
                }
                ErrorCode::Conflict if e.holder.is_some() => {
                    "The input was not sent. The reserved caller can retry without waiting for a notice."
                }
                ErrorCode::Conflict => {
                    "The target is in a state that does not allow this; inspect it with fleet_session, fleet_worktrees or fleet_worktree_groups."
                }
                ErrorCode::Unavailable | ErrorCode::ResourceExhausted => {
                    "Transient: retry shortly (reuse the same idempotency_key for mutations)."
                }
                ErrorCode::Timeout => {
                    "The daemon timed out; the operation may still have been applied. Check state before retrying, \
                     or retry with the same idempotency_key."
                }
                ErrorCode::Unsupported => {
                    "This daemon or harness does not support that; try a different option."
                }
                ErrorCode::Unauthorized => {
                    "Not allowed for this caller; the message says who can do it."
                }
                ErrorCode::Internal | ErrorCode::Unknown => {
                    "Unexpected daemon failure; retrying may not help."
                }
            };
            let retry = e
                .retry_after_ms
                .map(|ms| format!(" Retry after about {ms} ms."))
                .unwrap_or_default();
            let holder = e
                .holder
                .map(|holder| format!(" Holder: {holder}."))
                .unwrap_or_default();
            format!(
                "{:?}: {}. {hint}{holder}{retry}",
                e.code,
                e.message.trim_end_matches('.')
            )
        }
        ClientError::Disconnected(_) => format!(
            "{error}. The connection to fleetd was lost; call the tool again (it reconnects, \
             and starts the daemon if needed). A mutation may have been applied: check state first or reuse the idempotency_key."
        ),
        ClientError::Timeout { .. } => format!(
            "{error}. The operation may still complete on the daemon; check state before retrying."
        ),
        ClientError::Unsupported {
            method: "sessions.usage_limited",
        } => {
            format!(
                "{error}. The running fleetd does not support usage-limit interruption filters; \
                 update it."
            )
        }
        ClientError::Unsupported { .. } => {
            format!("{error}. The running fleetd is older than this MCP server; restart it.")
        }
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use fleet_protocol::ProtoError;

    use super::*;

    #[test]
    fn not_found_points_at_listing_tools() {
        let e = ToolError::from(ClientError::Daemon(ProtoError::not_found(
            "no such session",
        )));
        let m = e.message();
        assert!(m.contains("no such session"), "{m}");
        assert!(m.contains("fleet_sessions"), "{m}");
    }

    #[test]
    fn timeout_warns_the_operation_may_have_applied() {
        let e = ToolError::from(ClientError::Daemon(ProtoError::new(
            ErrorCode::Timeout,
            "slow",
        )));
        assert!(e.message().contains("may still have been applied"));
    }

    #[test]
    fn an_unknown_prompt_delivery_error_has_no_retry_hint() {
        let message = "The provider may have received the prompt. Wait for the turn to end or stop the session.";
        let codes = [ErrorCode::Unavailable, ErrorCode::Timeout];
        let render = |code, message| {
            ToolError::from(ClientError::Daemon(ProtoError::new(code, message))).message()
        };
        assert!(
            render(ErrorCode::Unavailable, "temporarily unavailable")
                .contains("Transient: retry shortly")
        );
        assert!(render(ErrorCode::Timeout, "slow").contains("Check state before retrying"));
        assert_eq!(
            codes.map(|code| render(code, message)),
            codes.map(|code| format!("{code:?}: {message}")),
        );
    }

    #[test]
    fn retry_hint_is_included() {
        let e = ToolError::from(ClientError::Daemon(
            ProtoError::resource_exhausted("full").retry_after_ms(250),
        ));
        assert!(e.message().contains("250 ms"));
    }
}
