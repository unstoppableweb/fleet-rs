//! Service-level errors, mapped onto wire [`ProtoError`]s at the dispatcher.

use fleet_core::session_credential::display_text;
use fleet_protocol::error::{ErrorCode, ProtoError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnsentCause {
    ClosingMailbox,
    ParkBeforeDispatch,
    Removal,
    Shutdown,
    Superseded,
    AutomaticResumeDisabled,
    AntigravityLaunchDisabled,
    WakeOpenRefused,
    OpenFailed,
    HistoryUnavailable,
    OpeningInProgress,
    StartupEffortRefused,
    WaitExpiryCheck,
    /// A stop of the session ended its reopen.
    ReopenStopped,
    HeldSenderRefused,
    SenderLevel,
    SlackLevelEnded,
    SlackLevelUnreadable,
    /// A running turn blocked a scheduled send that cannot be steered.
    Busy,
    /// A reopen found an earlier turn that is not settled.
    EarlierTurn(EarlierTurn),
}

/// What Fleet does not know about the earlier turn that blocks a reopen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EarlierTurn {
    Delivery,
    End,
    NotSubmitted,
    Settling,
}

/// An error a service returns to a request.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{code:?}: {message}")]
pub struct ServiceError {
    /// Wire error class.
    pub code: ErrorCode,
    /// Human-readable message (no secrets).
    pub message: String,
    /// Suggested retry delay for transient failures.
    pub retry_after_ms: Option<u64>,
    /// Caller class with a retry reservation.
    pub holder: Option<fleet_protocol::error::RetryHolder>,
    /// State observed by a conditional send that did not match.
    pub actual_state: Option<fleet_protocol::SessionStateKind>,
    /// Unavailable option or capability on an unsupported error.
    pub unsupported_feature: Option<Box<str>>,
    /// What only a project's mirror has, when that refused its removal.
    /// Boxed: this type stays below the size that Clippy permits for an error.
    pub local_work: Box<[fleet_core::model::LocalWork]>,
    /// Nothing was handed to a session or harness before this error, so a
    /// retry cannot deliver twice (a scheduled send cut off by shutdown this
    /// way stays pending). Never on the wire.
    pub not_sent: bool,
    pub(crate) unsent_cause: Option<UnsentCause>,
    /// The harness's own open (`driver.open`) returned this error, as
    /// opposed to the setup before it (sign-in, endpoint, admission): only
    /// then did a resume of an earlier conversation fail. Never on the wire.
    pub harness_open: bool,
    /// A fixed text. The second reference keeps this type small.
    pub(crate) resume_reply: Option<&'static &'static str>,
    pub(crate) acp_admission_deferred: bool,
    pub(crate) stale_settings: bool,
    pub(crate) stop_accepted: bool,
    /// This error for the person, when `message` is only for others.
    pub(crate) for_person: Option<Box<Self>>,
}

impl ServiceError {
    pub(crate) fn run_tool_unauthorized() -> Self {
        Self::new(
            ErrorCode::Unauthorized,
            "run tool requires a live local session with a matching credential and process tree",
        )
    }

    /// Builds an error with `code`.
    #[must_use]
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retry_after_ms: None,
            holder: None,
            actual_state: None,
            unsupported_feature: None,
            local_work: Box::default(),
            not_sent: false,
            unsent_cause: None,
            harness_open: false,
            resume_reply: None,
            acp_admission_deferred: false,
            stale_settings: false,
            stop_accepted: false,
            for_person: None,
        }
    }

    /// The error of a failed resume, with the fixed text if there is one.
    pub(crate) fn for_resume(mut self) -> Self {
        let reply = self.resume_reply.take();
        self.message = reply.map_or(self.message, |text| (*text).into());
        self
    }

    /// Marks that nothing was handed to a session or harness.
    #[must_use]
    pub const fn not_sent(mut self) -> Self {
        self.not_sent = true;
        self
    }

    pub(crate) const fn acp_admission_deferred(mut self) -> Self {
        self.acp_admission_deferred = true;
        self.not_sent()
    }

    pub(crate) const fn unsent(mut self, cause: UnsentCause) -> Self {
        self.not_sent = true;
        self.unsent_cause = Some(cause);
        self
    }

    pub(crate) fn level_refusal_reason(&self) -> Option<&str> {
        use UnsentCause::{SenderLevel, SlackLevelEnded, SlackLevelUnreadable};
        match self.unsent_cause {
            Some(SenderLevel | SlackLevelEnded | SlackLevelUnreadable) => Some(&self.message),
            _ => None,
        }
    }

    pub(crate) fn shutting_down() -> Self {
        Self::unavailable("the daemon is shutting down").unsent(UnsentCause::Shutdown)
    }

    /// The entity does not exist.
    #[must_use]
    pub fn not_found(what: impl std::fmt::Display) -> Self {
        Self::new(ErrorCode::NotFound, format!("{what} not found"))
    }

    /// The request is malformed or violates a precondition.
    #[must_use]
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidRequest, message)
    }

    /// The request conflicts with current state.
    #[must_use]
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Conflict, message)
    }

    /// Not implemented / not supported by this daemon or harness.
    #[must_use]
    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Unsupported, message)
    }

    /// Identifies the unavailable option or capability on an unsupported error.
    #[must_use]
    pub fn with_unsupported_feature(mut self, feature: impl Into<String>) -> Self {
        self.unsupported_feature = Some(feature.into().into());
        self
    }

    /// A limit was hit; retry later.
    #[must_use]
    pub fn exhausted(message: impl Into<String>, retry_after_ms: u64) -> Self {
        Self {
            retry_after_ms: Some(retry_after_ms),
            ..Self::new(ErrorCode::ResourceExhausted, message)
        }
    }

    /// Temporarily unavailable (shutting down, dependency down).
    #[must_use]
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Unavailable, message)
    }

    /// Unexpected internal failure.
    #[must_use]
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }
}

/// The reply to a resume or a message when the agent lost the conversation.
/// A failed return drops its earlier conversation only on this reply.
pub(crate) const SESSION_GONE: &str = "The agent does not list this conversation, so Fleet did not open it. Start a new session to go on.";
/// The reply to a resume when it is not known who wrote the error.
pub(crate) const OPEN_UNKNOWN: &str =
    "Fleet could not open this session; the cause is unknown. Resume again or start a new one.";

impl From<ServiceError> for ProtoError {
    fn from(e: ServiceError) -> Self {
        let gone = e.resume_reply.filter(|reply| **reply == SESSION_GONE);
        ProtoError {
            code: e.code,
            message: gone.map_or(e.message, |text| (*text).to_owned()),
            retry_after_ms: e.retry_after_ms,
            holder: e.holder,
            actual_state: e.actual_state,
            unsupported_feature: e.unsupported_feature.map(Into::into),
            local_work: e.local_work.into(),
            stop_accepted: e.stop_accepted,
        }
    }
}

impl From<fleet_store::StoreError> for ServiceError {
    fn from(e: fleet_store::StoreError) -> Self {
        match e {
            fleet_store::StoreError::NotFound(_) => Self::new(ErrorCode::NotFound, e.to_string()),
            fleet_store::StoreError::Full => Self::exhausted(e.to_string(), 50),
            // The disk, not the daemon, is out of room: transient for the
            // caller (it works again once space is freed), never `Internal`.
            fleet_store::StoreError::DiskFull(_) => Self::exhausted(
                format!("{e}; free disk space under the data root and retry"),
                5_000,
            ),
            fleet_store::StoreError::Closed => Self::unavailable(e.to_string()),
            fleet_store::StoreError::Constraint(_) | fleet_store::StoreError::SelectionMissing => {
                Self::conflict(e.to_string())
            }
            other => Self::internal(other.to_string()),
        }
    }
}

impl From<fleet_git::GitError> for ServiceError {
    fn from(e: fleet_git::GitError) -> Self {
        Self::internal(format!("git: {e}"))
    }
}

/// Harness texts reach rows, events and replies: no private path and no
/// session credential.
fn shown(text: &str) -> String {
    fleet_core::private_paths::hide(&display_text(text))
}

impl From<fleet_harness::HarnessError> for ServiceError {
    fn from(e: fleet_harness::HarnessError) -> Self {
        use fleet_harness::HarnessError as H;
        match e {
            H::Unsupported(what) => Self::unsupported(what),
            H::InvalidSetting(reason) => Self::invalid(shown(&reason)),
            H::StartupEffortRefused(error) => {
                Self::from(*error).unsent(UnsentCause::StartupEffortRefused)
            }
            H::RestoreRefused(source) => Self::from(*source).not_sent(),
            H::HistoryUnavailable(message) => {
                Self::unavailable(shown(&message)).unsent(UnsentCause::HistoryUnavailable)
            }
            H::Busy => Self::conflict("session busy"),
            H::UnknownRequest(id) => Self::not_found(id),
            H::Closed => Self::unavailable("session closed"),
            H::Auth(m) => Self::new(ErrorCode::Unauthorized, shown(&m)),
            H::Timeout(what) => Self::new(ErrorCode::Timeout, what),
            H::Unavailable(why) => Self::unavailable(display_text(&why)),
            H::LaunchCancelled => Self::conflict(e.to_string()).not_sent(),
            H::NotDispatched(error) => Self::from(*error).not_sent(),
            H::AuthorityChanged => crate::credentials::authority_unsettled().not_sent(),
            other => Self::internal(shown(&other.to_string())),
        }
    }
}

/// Result alias for services.
pub type ServiceResult<T> = Result<T, ServiceError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn harness_errors_hide_session_credentials() {
        use fleet_harness::HarnessError as H;
        let id = fleet_core::SessionId::new();
        let text = format!("quoted {id}.{}", "ab".repeat(32));
        let launch = |message| H::Launch {
            program: "agent".into(),
            message,
        };
        for error in [
            launch(text.clone()),
            H::NotDispatched(Box::new(launch(text.clone()))),
            H::Protocol(text.clone()),
            H::Auth(text.clone()),
            H::Auth(format!("agent: exit code 1; stderr: {text}")),
            H::InvalidSetting(text.clone()),
            H::Unavailable(text.clone()),
            H::HistoryUnavailable(text),
        ] {
            let message = ServiceError::from(error).message;
            assert!(message.ends_with(&format!("quoted {id}.[redacted]")));
        }
    }

    /// Gate re-check item 6: harness texts carry no private absolute path.
    #[test]
    fn harness_errors_hide_private_paths() {
        let Some(home) = std::env::var("HOME").ok().filter(|h| h.len() > 1) else {
            return;
        };
        let text = format!("reading {home}/repo/x failed");
        let e = ServiceError::from(fleet_harness::HarnessError::Protocol(text.clone()));
        assert!(!e.message.contains(&home), "{}", e.message);
        let e = ServiceError::from(fleet_harness::HarnessError::Auth(text));
        assert!(!e.message.contains(&home), "{}", e.message);
    }
}
