//! Typed protocol errors carried in [`Response`](crate::Response)s.

use std::fmt;

use serde::{Deserialize, Serialize};

/// Machine-readable error class.
///
/// Forward-compatible: a code this build does not know decodes as
/// [`ErrorCode::Unknown`] (treat it as a generic, non-transient failure and
/// show the message). The daemon never sends `Unknown`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    /// The referenced entity does not exist.
    NotFound,
    /// The request was malformed or failed validation.
    InvalidRequest,
    /// Authentication or authorization failed.
    Unauthorized,
    /// The request conflicts with current state (already exists, wrong state).
    Conflict,
    /// Conditional send refused without side effects; see `actual_state`.
    StateMismatch,
    StartedCleanupPending,
    /// The daemon (or a dependency) cannot serve the request right now.
    Unavailable,
    /// A capacity limit (admission control, quotas) was hit.
    ResourceExhausted,
    /// The operation did not finish in time. The daemon does not cancel work
    /// mid-flight, so the operation **may have been applied** (or may still
    /// complete): retry a mutation only with an idempotency key.
    Timeout,
    /// The method or option is not supported by this daemon or harness.
    Unsupported,
    /// Unexpected daemon failure.
    Internal,
    /// A code newer than this build; see the type docs.
    #[serde(other)]
    Unknown,
}

impl ErrorCode {
    /// Whether retrying the identical request can plausibly succeed.
    #[must_use]
    pub const fn is_transient(self) -> bool {
        matches!(
            self,
            Self::Unavailable | Self::ResourceExhausted | Self::Timeout
        )
    }
}

/// An error returned for a request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtoError {
    /// Error class.
    pub code: ErrorCode,
    /// Human-readable detail. Never contains secrets.
    pub message: String,
    /// Suggested delay before retrying, when the server has an opinion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    /// The caller class with admission priority, when a retry is reserved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<RetryHolder>,
    /// State observed at the atomic conditional-send check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual_state: Option<crate::request::SessionStateKind>,
    /// Unavailable option or capability, when that is the cause of `Unsupported`.
    /// Delivery uses `send_turn.options`, `send_turn.next_turn` or `steer_mid_turn`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unsupported_feature: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stop_accepted: bool,
    /// Why `remove_project` was refused: what only the mirror has, newest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub local_work: Vec<fleet_core::model::LocalWork>,
}

/// The holder of a retry reservation. This is not connection identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetryHolder {
    /// The person, as classified by the daemon.
    Person,
    /// A holder from a newer daemon.
    #[serde(other)]
    Unknown,
}

impl fmt::Display for RetryHolder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Person => "person",
            Self::Unknown => "unknown",
        })
    }
}

impl ProtoError {
    /// An error with no retry hint.
    #[must_use]
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retry_after_ms: None,
            holder: None,
            actual_state: None,
            unsupported_feature: None,
            stop_accepted: false,
            local_work: Vec::new(),
        }
    }

    /// Identifies the unavailable option or capability on an unsupported error.
    #[must_use]
    pub fn with_unsupported_feature(mut self, feature: impl Into<String>) -> Self {
        self.unsupported_feature = Some(feature.into());
        self
    }

    /// Adds a retry hint.
    #[must_use]
    pub const fn retry_after_ms(mut self, ms: u64) -> Self {
        self.retry_after_ms = Some(ms);
        self
    }

    /// Shorthand for [`ErrorCode::NotFound`].
    #[must_use]
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::NotFound, message)
    }

    /// Shorthand for [`ErrorCode::InvalidRequest`].
    #[must_use]
    pub fn invalid_request(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidRequest, message)
    }

    /// Shorthand for [`ErrorCode::Unauthorized`].
    #[must_use]
    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Unauthorized, message)
    }

    /// Shorthand for [`ErrorCode::Conflict`].
    #[must_use]
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Conflict, message)
    }

    /// Shorthand for [`ErrorCode::Unavailable`].
    #[must_use]
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Unavailable, message)
    }

    /// Shorthand for [`ErrorCode::ResourceExhausted`].
    #[must_use]
    pub fn resource_exhausted(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::ResourceExhausted, message)
    }

    /// Shorthand for [`ErrorCode::Unsupported`].
    #[must_use]
    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Unsupported, message)
    }

    /// Shorthand for [`ErrorCode::Internal`].
    #[must_use]
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }
}

impl fmt::Display for ProtoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: {}", self.code, self.message)
    }
}

impl std::error::Error for ProtoError {}
