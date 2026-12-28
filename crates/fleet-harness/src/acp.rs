//! Store boundary for the ACP lifecycle owner.

use fleet_core::acp_lifecycle::{Namespace, NativeBinding, NativeKey};
use fleet_core::model::NativeRef;
use fleet_core::{EndpointId, OperationId, SessionId, Timestamp};
use std::sync::Arc;
use tokio::sync::oneshot;

use crate::HarnessError;

pub use fleet_core::acp_lifecycle::ForkCommitCheck;

/// Starts Fleet's own error for a saved session that the agent does not list.
pub const SESSION_UNLISTED: &str = "the agent does not know this session";

/// Whether Fleet wrote this `Protocol` error of an open, with no text of the agent.
pub fn is_fleet_reason(text: &str) -> bool {
    let own = ["plugins_failed: ", "ACP ", "agent speaks ACP version "];
    own.iter().any(|start| text.starts_with(start))
        || text.ends_with(": ACP route closed during restore")
}

/// Work that must have a durable intent before dispatch.
#[derive(Debug, Clone, Copy)]
pub enum AcpWork {
    /// Local route retirement.
    Detach,
    /// Native close, with its exclusive durable reply deadline.
    Close(Timestamp),
    /// Restore of a saved conversation.
    Restore,
    /// Fork of a saved conversation.
    Fork,
}

/// A failure and whether a definitive reply or other settlement proof exists.
#[derive(Debug, Clone)]
pub struct AcpFailure {
    /// User-visible reason.
    pub reason: String,
    /// The earlier work cannot still be in flight.
    pub settled: bool,
}

/// Native completion the daemon commits with the attachment's final row.
#[derive(Debug)]
pub struct AcpExit {
    /// Identity of the original attachment.
    pub key: NativeKey,
    /// Matching durable attempt.
    pub attempt: OperationId,
    /// Whether teardown succeeded.
    pub outcome: Result<(), AcpFailure>,
    /// Monotonic cutoff for publishing this live success.
    pub commit_before: std::time::Instant,
    /// Whether final row publication committed.
    pub committed: oneshot::Sender<bool>,
}

/// Request-scoped proof for the Close of an unpublished, checked Fork child.
#[derive(Debug, Clone, Copy)]
pub enum ForkDiscardProof {
    NotDispatched,
    Confirmed,
    Unsupported,
}

/// The durable dispatch guard for an exact checked Fork receipt.
#[derive(Clone, Copy)]
pub struct ForkDiscard<'a> {
    pub journal: &'a dyn AcpJournal,
    pub target: &'a NativeKey,
    pub attempt: OperationId,
    pub dispatch: OperationId,
}

impl std::fmt::Debug for ForkDiscard<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ForkDiscard")
            .field("attempt", &self.attempt)
            .field("dispatch", &self.dispatch)
            .finish_non_exhaustive()
    }
}

impl ForkDiscard<'_> {
    /// Refuses dispatch if the receipt already has an unresolved Close.
    pub async fn begin(self) -> Result<(), HarnessError> {
        self.journal
            .begin_fork_discard(self.target, self.attempt, self.dispatch)
            .await
    }

    /// Retains exact proof even when its settlement cannot be written yet.
    pub fn remember(self, proof: ForkDiscardProof) {
        self.journal
            .remember_fork_discard(self.target, self.attempt, self.dispatch, proof);
    }
}

/// Durable work used by the ACP driver, implemented by the daemon's store.
#[async_trait::async_trait]
pub trait AcpJournal: Send + Sync {
    /// Keeps recovery from settling a live exact attempt.
    fn pin_attempt(&self, _attempt: OperationId) -> Option<Arc<()>> {
        None
    }

    /// Preserve a confirmed native restore if local publication fails.
    fn remember_restored(&self, _key: &NativeKey, _attempt: OperationId) {}

    /// Preserve proof that native Close settled without certifying row publication.
    fn remember_closed(&self, _key: &NativeKey, _attempt: OperationId) {}

    /// Discard in-memory evidence after an acknowledged durable outcome.
    fn forget_outcome(&self, _attempt: OperationId) {}

    /// Returns the unique binding of the saved attachment, if any.
    async fn binding(&self, session: SessionId) -> Result<Option<NativeBinding>, HarnessError>;

    /// Reserves an unknown target before dispatching `session/new`.
    async fn reserve_new(
        &self,
        _attempt: OperationId,
        _namespace: &Namespace,
        _endpoint: Option<EndpointId>,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported("ACP native open reservation"))
    }

    /// Checks a newly issued native identity before it becomes available.
    /// An unpublished row can commit here; an existing row commits at actor startup.
    async fn publish_new(
        &self,
        attempt: OperationId,
        key: &NativeKey,
        native: NativeRef,
    ) -> Result<NativeBinding, HarnessError>;

    /// The saved Fleet row the fork reads.
    fn fork_source(&self) -> Option<SessionId> {
        None
    }

    /// Claims the checked fork target before attaching the private actor.
    async fn check_fork_target(
        &self,
        _source: &NativeKey,
        _attempt: OperationId,
        _target: &NativeKey,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported("ACP fork target ownership"))
    }

    /// Keeps the source claim for the daemon's independent copy and registration.
    fn stage_fork(
        &self,
        _source: &NativeKey,
        _attempt: OperationId,
        _check: ForkCommitCheck,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported("ACP fork publication"))
    }

    /// Proves a late fork reply belongs to this reservation, for cleanup only.
    async fn claim_late_fork(
        &self,
        _source: &NativeKey,
        _attempt: OperationId,
        _target: &NativeKey,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported("ACP late fork ownership"))
    }

    /// Marks an exact checked child as possibly dispatched, before Close can leave.
    async fn begin_fork_discard(
        &self,
        _target: &NativeKey,
        _attempt: OperationId,
        _dispatch: OperationId,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported("ACP fork discard intent"))
    }

    /// Records a proof for the exact discard, not merely native ownership.
    fn remember_fork_discard(
        &self,
        _target: &NativeKey,
        _attempt: OperationId,
        _dispatch: OperationId,
        _proof: ForkDiscardProof,
    ) {
    }

    /// Commits a first intent and checks the current saved owner.
    async fn begin(
        &self,
        key: &NativeKey,
        session: SessionId,
        generation: Option<[u8; 16]>,
        attempt: OperationId,
        work: AcpWork,
    ) -> Result<(), HarnessError>;

    /// Reconciles a possibly queued intent write when no work was dispatched.
    async fn not_dispatched(
        &self,
        key: &NativeKey,
        attempt: OperationId,
    ) -> Result<(), HarnessError>;

    /// Preserves proof that a cancelled intent writer never dispatched work.
    fn remember_not_dispatched(&self, _key: &NativeKey, _attempt: OperationId) {}

    /// Commits restore completion or records a failed restore or fork.
    async fn finish_open(
        &self,
        key: &NativeKey,
        attempt: OperationId,
        result: Result<(), AcpFailure>,
    ) -> Result<(), HarnessError>;

    /// Records a failed exit when the actor's normal row publication was not confirmed.
    async fn fail_exit(
        &self,
        _key: &NativeKey,
        _attempt: OperationId,
        _failure: AcpFailure,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported("ACP exit settlement"))
    }

    /// Replaces a settled close failure with its matching retry attempt.
    async fn begin_retry(
        &self,
        _key: &NativeKey,
        _previous: OperationId,
        _attempt: OperationId,
        _reply_deadline: Timestamp,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported("ACP native close recovery"))
    }

    /// Settles a close retry with its final row, or as an orphan.
    async fn finish_retry(
        &self,
        _key: &NativeKey,
        _attempt: OperationId,
        _result: Result<(), AcpFailure>,
        _commit_before: std::time::Instant,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported("ACP native close recovery"))
    }
}
