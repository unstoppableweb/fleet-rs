//! Tool errors: a stable `code` the model can act on, a message, and
//! whether retrying later can work.

use fleet_harness::ToolOutput;
use fleet_protocol::error::ErrorCode;
use serde_json::json;

use crate::error::ServiceError;

pub(super) const DELEGATE_RETRY_WAIT: &str = "This delegate is waiting to retry a failed turn. \
    Fleet did not send your message. You can send it again after the wait ends.";

/// A failed tool call, rendered as `{"ok":false,"error":{code,message,retryable}}`.
///
/// Codes (also listed in the tool descriptions): `invalid_request`,
/// `not_found`, `conflict`, `capability_unavailable`, `route_unavailable`,
/// `policy_blocked`, `capacity_exceeded`, `lifetime_limit_reached`,
/// `depth_limit_reached`, `parent_unavailable`, `launch_failed`,
/// `runtime_error`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ToolError {
    pub(crate) code: &'static str,
    pub(crate) message: String,
    pub(crate) retryable: bool,
    pub(crate) unsent_cause: Option<crate::error::UnsentCause>,
}

impl ToolError {
    pub(crate) fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retryable: false,
            unsent_cause: None,
        }
    }

    pub(crate) fn retryable(mut self) -> Self {
        self.retryable = true;
        self
    }

    pub(crate) fn invalid(message: impl Into<String>) -> Self {
        Self::new("invalid_request", message)
    }

    pub(crate) fn not_found(message: impl Into<String>) -> Self {
        Self::new("not_found", message)
    }

    pub(crate) fn conflict(message: impl Into<String>) -> Self {
        Self::new("conflict", message)
    }

    pub(super) fn read_unavailable(resource: &str) -> Self {
        Self::new(
            "runtime_error",
            format!("could not read {resource}; try again"),
        )
        .retryable()
    }

    /// The caller's session cannot make this call (not live, or the target
    /// is not one of its descendants).
    pub(crate) fn unavailable(message: impl Into<String>) -> Self {
        Self::new("parent_unavailable", message)
    }

    pub(crate) fn shutting_down() -> Self {
        Self::new(
            "runtime_error",
            "the daemon is shutting down; nothing was sent: try again later",
        )
        .retryable()
    }

    pub(crate) fn render(&self) -> String {
        json!({
            "ok": false,
            "error": {
                "code": self.code,
                "message": self.message,
                "retryable": self.retryable,
            },
        })
        .to_string()
    }

    pub(crate) fn into_output(self) -> ToolOutput {
        ToolOutput::error(self.render())
    }
}

impl From<ServiceError> for ToolError {
    fn from(e: ServiceError) -> Self {
        let (code, retryable) = match e.code {
            ErrorCode::NotFound => ("not_found", false),
            ErrorCode::InvalidRequest => ("invalid_request", false),
            ErrorCode::Conflict if e.message == DELEGATE_RETRY_WAIT => {
                ("delegate_retry_wait", true)
            }
            ErrorCode::Conflict => ("conflict", false),
            ErrorCode::ResourceExhausted => ("capacity_exceeded", true),
            ErrorCode::Unavailable | ErrorCode::Timeout => ("runtime_error", true),
            ErrorCode::Unsupported => ("capability_unavailable", false),
            ErrorCode::Unauthorized => ("policy_blocked", false),
            _ => ("runtime_error", false),
        };
        Self {
            code,
            message: e.message,
            retryable,
            unsent_cause: e.unsent_cause,
        }
    }
}

impl From<fleet_store::StoreError> for ToolError {
    fn from(e: fleet_store::StoreError) -> Self {
        ServiceError::from(e).into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_a_stable_envelope() {
        let out = ToolError::new("capacity_exceeded", "8 of 8 running")
            .retryable()
            .into_output();
        assert!(out.is_error);
        let v: serde_json::Value = serde_json::from_str(&out.text).unwrap();
        assert_eq!(v["ok"], false);
        assert_eq!(v["error"]["code"], "capacity_exceeded");
        assert_eq!(v["error"]["retryable"], true);
    }

    #[test]
    fn service_errors_map_onto_tool_codes() {
        let e: ToolError = ServiceError::exhausted("full", 10).into();
        assert_eq!((e.code, e.retryable), ("capacity_exceeded", true));
        let e: ToolError = ServiceError::not_found("x").into();
        assert_eq!((e.code, e.retryable), ("not_found", false));
    }
}
