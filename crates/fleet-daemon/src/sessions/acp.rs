use fleet_core::acp_lifecycle::{Namespace, NativeBinding, NativeKey};
use fleet_core::model::{HarnessKind, NativeRef, Session, SessionState};
use fleet_core::session_credential::display_text;
use fleet_core::{EndpointId, ItemId, OperationId, SessionId, Timestamp};
use fleet_harness::acp::{AcpFailure, AcpJournal, AcpWork, ForkCommitCheck, ForkDiscardProof};
use fleet_harness::{HarnessError, SessionSpec};
use fleet_protocol::error::ErrorCode;
use fleet_store::acp_lifecycle::{
    self, IdentityLookup, NewReservation, OperationChange, OperationFailure, OperationKind,
    OperationRecord, OperationState, Reconciliation,
};
use fleet_store::{Store, StoreError, WriteCmd, forks};
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroU32;
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::time::Instant;

use super::env::Env;
use super::index::ProcessBindings;
use crate::error::{ServiceError, ServiceResult};

#[cfg(test)]
mod recovery_tests;

#[cfg(feature = "test-support")]
pub(super) static ACP_RETRY_INTENT_COMMITTED: std::sync::LazyLock<super::env::TestPause> =
    std::sync::LazyLock::new(super::env::TestPause::default);

/// Holds the start-up recovery before it clears a session's settled failure.
#[cfg(feature = "test-support")]
pub(super) static ACP_RECOVERY_PAUSE: std::sync::LazyLock<super::env::TestPause> =
    std::sync::LazyLock::new(super::env::TestPause::default);

pub(super) struct Journal {
    store: Store,
    unsent: Arc<Mutex<HashMap<NativeKey, OperationId>>>,
    recovery: Arc<RecoveryAttempts>,
    draft: Option<Session>,
    direct: Option<DirectOpen>,
    existing: Option<Arc<ExistingOpen>>,
    launch: Option<Arc<DelegatedOpen>>,
    fork: Option<Weak<super::fork::ForkAttempt>>,
    fork_child: Option<SessionId>,
    #[cfg(feature = "test-support")]
    retry_session: Option<SessionId>,
}

#[derive(Clone, Copy)]
enum NativeProof {
    Unsent,
    Restored,
    Closed,
    ForkDiscard(OperationId, ForkDiscardProof),
    ForkUnsupportedBeforeDispatch,
}

#[derive(Default)]
pub(super) struct RecoveryAttempts {
    live: Mutex<HashMap<OperationId, Weak<()>>>,
    proof: Mutex<BTreeMap<OperationId, (NativeKey, NativeProof)>>,
    /// What an earlier run left open, until its processes are proven gone.
    earlier: Mutex<Vec<(NativeKey, OperationId, OperationKind)>>,
}

impl RecoveryAttempts {
    pub(super) fn remember_fork_unsupported(&self, target: &NativeKey, attempt: OperationId) {
        self.proof.lock().insert(
            attempt,
            (target.clone(), NativeProof::ForkUnsupportedBeforeDispatch),
        );
    }

    pub(super) fn fork_unsupported(&self, target: &NativeKey, attempt: OperationId) -> bool {
        matches!(
            self.proof.lock().get(&attempt),
            Some((saved, NativeProof::ForkUnsupportedBeforeDispatch)) if saved == target
        )
    }

    pub(super) fn fork_discard_proof(
        &self,
        target: &NativeKey,
        attempt: OperationId,
        dispatch: OperationId,
    ) -> Option<ForkDiscardProof> {
        self.proof
            .lock()
            .get(&dispatch)
            .and_then(|(saved, proof)| match proof {
                NativeProof::ForkDiscard(owner, result) if *owner == attempt && saved == target => {
                    Some(*result)
                }
                _ => None,
            })
    }

    fn claim_abandoned(&self, attempt: OperationId) -> Option<Arc<()>> {
        let mut live = self.live.lock();
        if live.get(&attempt).is_some_and(|pin| pin.strong_count() > 0) {
            return None;
        }
        let pin = Arc::new(());
        live.insert(attempt, Arc::downgrade(&pin));
        Some(pin)
    }

    fn pin(&self, attempt: OperationId) -> Arc<()> {
        let mut live = self.live.lock();
        if let Some(pin) = live.get(&attempt).and_then(Weak::upgrade) {
            return pin;
        }
        let pin = Arc::new(());
        live.insert(attempt, Arc::downgrade(&pin));
        pin
    }

    fn live(&self, attempt: OperationId) -> bool {
        self.live
            .lock()
            .get(&attempt)
            .is_some_and(|pin| pin.strong_count() > 0)
    }
}

#[derive(Default)]
pub(super) struct SweepCursor {
    new: Option<SessionId>,
    native: Option<NativeKey>,
    starting: Option<fleet_store::page::Cursor>,
    reports: Option<SessionId>,
    proof: Option<OperationId>,
    fork: Option<SessionId>,
}

const RECOVERY_PAGE: NonZeroU32 = NonZeroU32::new(64).unwrap();
const SWEEP_PERIOD: Duration = Duration::from_secs(10);
const SWEEP_SLICE: Duration = Duration::from_secs(5);

pub(super) struct NewAttempt {
    pub(super) id: OperationId,
    _pin: Arc<()>,
}

pub(super) type DirectOpen = Arc<Mutex<Option<NewAttempt>>>;

pub(super) struct DelegatedOpen {
    admission: Box<fleet_store::broker_delivery::LaunchAdmission>,
    attempt: Mutex<Option<NewAttempt>>,
}

impl DelegatedOpen {
    pub(super) fn new(admission: Box<fleet_store::broker_delivery::LaunchAdmission>) -> Self {
        Self {
            admission,
            attempt: Mutex::default(),
        }
    }

    pub(super) async fn release(&self, store: &Store) -> Result<(), StoreError> {
        let attempt = self.attempt.lock().take();
        if let Some(attempt) = attempt {
            store
                .write(WriteCmd::ReleaseAcpNew(
                    self.admission.record.child,
                    attempt.id,
                ))
                .await?;
        }
        Ok(())
    }
}

pub(super) struct ExistingOpen {
    pub(super) row: Session,
    pub(super) generation: [u8; 16],
    endpoint: Option<EndpointId>,
    archived: Option<(ItemId, NativeBinding)>,
    attempt: Mutex<Option<NewAttempt>>,
    staged: Mutex<Option<(OperationId, NativeKey)>>,
}

impl ExistingOpen {
    pub(super) fn new(row: Session, generation: [u8; 16], endpoint: Option<EndpointId>) -> Self {
        Self {
            row,
            generation,
            endpoint,
            archived: None,
            attempt: Mutex::default(),
            staged: Mutex::default(),
        }
    }

    pub(super) fn with_archive(mut self, archive: Option<(ItemId, NativeBinding)>) -> Self {
        self.archived = archive;
        self
    }

    pub(super) fn commit(&self, row: Session) -> Result<WriteCmd, StoreError> {
        if let Some((left_at, binding)) = &self.archived {
            return Ok(WriteCmd::CommitAcpReturn {
                row,
                row_generation: self.generation,
                left_at: *left_at,
                binding: binding.clone(),
            });
        }
        let (attempt, key) = self.staged.lock().clone().ok_or_else(|| {
            StoreError::Refused("ACP reopen has no checked native identity".into())
        })?;
        Ok(WriteCmd::CommitAcpOpen { attempt, key, row })
    }

    pub(super) async fn release(&self, store: &Store) -> Result<(), StoreError> {
        let attempt = self.attempt.lock().take();
        if let Some(attempt) = attempt {
            store
                .write(WriteCmd::ReleaseAcpNew(self.row.id, attempt.id))
                .await?;
        }
        Ok(())
    }

    pub(super) fn committed(&self) {
        *self.attempt.lock() = None;
    }
}

impl Journal {
    pub(super) fn new(env: &Env, draft: Option<Session>) -> Self {
        Self {
            store: env.store().clone(),
            unsent: Arc::clone(&env.acp_unsent),
            recovery: Arc::clone(&env.acp_attempts),
            draft,
            direct: None,
            existing: None,
            launch: None,
            fork: None,
            fork_child: None,
            #[cfg(feature = "test-support")]
            retry_session: None,
        }
    }

    pub(super) fn opening(
        env: &Arc<Env>,
        draft: Option<Session>,
        direct: Option<DirectOpen>,
        existing: Option<Arc<ExistingOpen>>,
        launch: Option<Arc<DelegatedOpen>>,
        fork: Option<Weak<super::fork::ForkAttempt>>,
    ) -> Self {
        let mut journal = Self::new(env, draft);
        journal.direct = direct;
        journal.existing = existing;
        journal.launch = launch;
        journal.fork_child = fork.as_ref().and_then(Weak::upgrade).map(|fork| fork.child);
        journal.fork = fork;
        journal
    }

    pub(super) fn fork_cleanup(env: &Env, child: SessionId) -> Self {
        let mut journal = Self::new(env, None);
        journal.fork_child = Some(child);
        journal
    }

    pub(super) async fn check_clear(&self, session: SessionId) -> Result<(), HarnessError> {
        self.store.flush().await.map_err(unavailable)?;
        if let Some(binding) = self.binding(session).await? {
            self.reconcile_unsent(&binding.key).await?;
        }
        self.store
            .read(move |conn| {
                let snapshot = conn.unchecked_transaction()?;
                if let Some(binding) = acp_lifecycle::binding(&snapshot, session)?
                    && let Some(operation) = acp_lifecycle::operation(&snapshot, &binding.key)?
                {
                    if clears_on_restore(&operation) {
                        return Ok(());
                    }
                    let message = match operation.state {
                        OperationState::Pending => {
                            "ACP native session has an unconfirmed lifecycle operation".into()
                        }
                        // Only a Close gets here settled. Its retry is the way out.
                        OperationState::Failed {
                            reason,
                            settled: true,
                        } => format!("{reason}. Stop this session, then send the message again."),
                        OperationState::Failed { reason, .. } => reason,
                    };
                    return Err(StoreError::Refused(message));
                }
                Ok(())
            })
            .await
            .map_err(unavailable)
    }

    async fn change(&self, key: &NativeKey, change: OperationChange) -> Result<(), HarnessError> {
        self.store
            .write(WriteCmd::ChangeAcpOperation {
                key: key.clone(),
                change,
            })
            .await
            .map_err(unavailable)?;
        Ok(())
    }

    async fn clear_settled(&self, key: &NativeKey) -> Result<(), HarnessError> {
        let read_key = key.clone();
        let current = self
            .store
            .read(move |conn| acp_lifecycle::operation(conn, &read_key))
            .await
            .map_err(unavailable)?;
        if let Some(operation) = current.filter(clears_on_restore) {
            // The start-up recovery can clear it first. If it is still there,
            // the next Begin is refused.
            let _ = self
                .change(
                    key,
                    OperationChange::Reconcile {
                        attempt: operation.attempt,
                        proof: Reconciliation::Settled,
                    },
                )
                .await;
        }
        Ok(())
    }

    async fn reconcile_unsent(&self, key: &NativeKey) -> Result<(), HarnessError> {
        let attempt = self.unsent.lock().get(key).copied();
        let Some(attempt) = attempt else {
            return Ok(());
        };
        self.store.flush().await.map_err(unavailable)?;
        let read_key = key.clone();
        let current = self
            .store
            .read(move |conn| acp_lifecycle::operation(conn, &read_key))
            .await
            .map_err(unavailable)?;
        if current
            .is_some_and(|entry| entry.attempt == attempt && entry.state == OperationState::Pending)
        {
            self.change(
                key,
                OperationChange::Reconcile {
                    attempt,
                    proof: Reconciliation::NotDispatched,
                },
            )
            .await?;
        }
        let mut unsent = self.unsent.lock();
        if unsent.get(key) == Some(&attempt) {
            unsent.remove(key);
        }
        self.forget_outcome(attempt);
        Ok(())
    }

    pub(super) async fn close_retry_candidate(
        &self,
        session: SessionId,
    ) -> Result<Option<(NativeKey, OperationRecord)>, HarnessError> {
        self.store.flush().await.map_err(unavailable)?;
        if let Some(binding) = self.binding(session).await? {
            self.reconcile_unsent(&binding.key).await?;
        }
        self.store
            .read(move |conn| {
                let snapshot = conn.unchecked_transaction()?;
                let Some(binding) = acp_lifecycle::binding(&snapshot, session)? else {
                    return Ok(None);
                };
                let Some(record) = acp_lifecycle::operation_record(&snapshot, &binding.key)? else {
                    return Ok(None);
                };
                if record.operation.kind != OperationKind::Close {
                    return Ok(None);
                }
                if !matches!(
                    record.operation.state,
                    OperationState::Failed { settled: true, .. }
                ) {
                    return Err(StoreError::Refused(
                        "ACP native close has no settlement proof".into(),
                    ));
                }
                if record.operation.session != session
                    || record.generation.as_bytes() != &binding.generation
                {
                    return Err(StoreError::Refused(
                        fleet_core::acp_lifecycle::BINDING_CONFLICT.into(),
                    ));
                }
                Ok(Some((binding.key, record)))
            })
            .await
            .map_err(unavailable)
    }
}

/// A settled failure left no native work, so the next Restore replaces it, as
/// the start-up recovery does. A failed Close stays for its own retry. A
/// detach asks nothing of the agent, so its failure needs no proof.
fn clears_on_restore(operation: &acp_lifecycle::Operation) -> bool {
    let OperationState::Failed { settled, .. } = operation.state else {
        return false;
    };
    match operation.kind {
        OperationKind::Close => false,
        OperationKind::Detach => true,
        OperationKind::Restore | OperationKind::Fork => settled,
    }
}

fn unavailable(error: StoreError) -> HarnessError {
    match error {
        StoreError::Refused(reason) => HarnessError::Unavailable(reason),
        _ => HarnessError::Unavailable("ACP lifecycle store is unavailable".into()),
    }
}

fn fence_store_error(
    error: &StoreError,
    operation: &'static str,
    reply: &'static str,
) -> ServiceError {
    let diagnostic = match error {
        StoreError::Refused(_) | StoreError::GuardRefused => "precondition",
        StoreError::Sqlite(_) | StoreError::Constraint(_) => "database",
        StoreError::Serde(_) | StoreError::Corrupt(_) => "stored data",
        StoreError::DiskFull(_) | StoreError::Full => "capacity",
        _ => "storage unavailable",
    };
    tracing::warn!(operation, diagnostic, "ACP fence store operation failed");
    match error {
        StoreError::Refused(_) | StoreError::GuardRefused => ServiceError::conflict(reply),
        _ => ServiceError::unavailable(reply),
    }
}

pub(super) fn failure(AcpFailure { reason, settled }: AcpFailure) -> OperationFailure {
    OperationFailure {
        reason: display_text(&reason).into(),
        settled,
    }
}

pub(super) fn live_close_cutoff(
    close: WriteCmd,
    success: bool,
    deadline: std::time::Instant,
) -> WriteCmd {
    if success {
        WriteCmd::AcpCloseCommitBefore {
            close: Box::new(close),
            deadline,
        }
    } else {
        close
    }
}

#[async_trait::async_trait]
impl AcpJournal for Journal {
    fn pin_attempt(&self, attempt: OperationId) -> Option<Arc<()>> {
        Some(self.recovery.pin(attempt))
    }

    fn remember_restored(&self, key: &NativeKey, attempt: OperationId) {
        self.recovery
            .proof
            .lock()
            .insert(attempt, (key.clone(), NativeProof::Restored));
    }

    fn remember_closed(&self, key: &NativeKey, attempt: OperationId) {
        self.recovery
            .proof
            .lock()
            .insert(attempt, (key.clone(), NativeProof::Closed));
    }

    fn forget_outcome(&self, attempt: OperationId) {
        self.recovery.proof.lock().remove(&attempt);
    }

    fn fork_source(&self) -> Option<SessionId> {
        self.fork.as_ref()?.upgrade().map(|fork| fork.source)
    }

    fn stage_fork(
        &self,
        source: &NativeKey,
        attempt: OperationId,
        eligible: ForkCommitCheck,
    ) -> Result<(), HarnessError> {
        self.fork
            .as_ref()
            .and_then(Weak::upgrade)
            .ok_or(HarnessError::Closed)?
            .stage_acp(super::fork::AcpForkStage {
                source: source.clone(),
                attempt,
                eligible,
            })
    }

    async fn check_fork_target(
        &self,
        source: &NativeKey,
        attempt: OperationId,
        target: &NativeKey,
    ) -> Result<(), HarnessError> {
        self.store
            .write(WriteCmd::CheckAcpForkTarget {
                child: self.fork_child.ok_or(HarnessError::Closed)?,
                source: source.clone(),
                attempt,
                target: target.clone(),
            })
            .await
            .map_err(unavailable)?;
        Ok(())
    }

    async fn claim_late_fork(
        &self,
        source: &NativeKey,
        attempt: OperationId,
        target: &NativeKey,
    ) -> Result<(), HarnessError> {
        self.store
            .write(WriteCmd::ClaimLateAcpFork {
                child: self.fork_child.ok_or(HarnessError::Closed)?,
                source: source.clone(),
                attempt,
                target: target.clone(),
            })
            .await
            .map_err(unavailable)?;
        Ok(())
    }

    async fn begin_fork_discard(
        &self,
        target: &NativeKey,
        attempt: OperationId,
        dispatch: OperationId,
    ) -> Result<(), HarnessError> {
        self.store
            .write(WriteCmd::ChangeAcpForkDiscard {
                child: self.fork_child.ok_or(HarnessError::Closed)?,
                attempt,
                target: target.clone(),
                change: forks::AcpDiscardChange::Begin(dispatch),
            })
            .await
            .map_err(unavailable)?;
        Ok(())
    }

    fn remember_fork_discard(
        &self,
        target: &NativeKey,
        attempt: OperationId,
        dispatch: OperationId,
        proof: ForkDiscardProof,
    ) {
        self.recovery.proof.lock().insert(
            dispatch,
            (target.clone(), NativeProof::ForkDiscard(attempt, proof)),
        );
    }

    async fn binding(&self, session: SessionId) -> Result<Option<NativeBinding>, HarnessError> {
        if let Some((left_at, binding)) = self
            .existing
            .as_ref()
            .filter(|open| open.row.id == session)
            .and_then(|open| open.archived.as_ref())
        {
            let left_at = *left_at;
            let key = binding.key.clone();
            return self
                .store
                .read(move |conn| {
                    acp_lifecycle::archived_handoff_binding(conn, session, left_at, &key)
                })
                .await
                .map_err(unavailable);
        }
        self.store
            .read(move |conn| acp_lifecycle::binding(conn, session))
            .await
            .map_err(unavailable)
    }

    async fn reserve_new(
        &self,
        attempt: OperationId,
        namespace: &Namespace,
        endpoint: Option<EndpointId>,
    ) -> Result<(), HarnessError> {
        let slot = self
            .direct
            .as_deref()
            .or_else(|| self.launch.as_ref().map(|launch| &launch.attempt))
            .or_else(|| self.existing.as_ref().map(|existing| &existing.attempt))
            .ok_or_else(|| HarnessError::Protocol("ACP open has no reservation owner".into()))?;
        *slot.lock() = Some(NewAttempt {
            id: attempt,
            _pin: self.recovery.pin(attempt),
        });
        let (session, row_generation) = if let Some(existing) = &self.existing {
            (existing.row.id, Some(existing.generation))
        } else {
            let row = self.draft.as_ref().ok_or_else(|| {
                HarnessError::Protocol("ACP open has no publication draft".into())
            })?;
            (row.id, None)
        };
        self.store
            .write(WriteCmd::ReserveAcpNew(NewReservation {
                session,
                attempt,
                namespace: namespace.clone(),
                endpoint,
                row_generation,
            }))
            .await
            .map_err(unavailable)?;
        Ok(())
    }

    async fn publish_new(
        &self,
        attempt: OperationId,
        key: &NativeKey,
        native: NativeRef,
    ) -> Result<NativeBinding, HarnessError> {
        if let Some(existing) = &self.existing {
            self.store
                .write(WriteCmd::StageAcpReopen(
                    existing.row.id,
                    attempt,
                    key.clone(),
                ))
                .await
                .map_err(unavailable)?;
            *existing.staged.lock() = Some((attempt, key.clone()));
            return Ok(NativeBinding {
                key: key.clone(),
                endpoint: existing.endpoint,
                generation: *attempt.as_bytes(),
            });
        }
        let mut row = self
            .draft
            .clone()
            .ok_or_else(|| HarnessError::Protocol("ACP open has no publication draft".into()))?;
        row.native = native;
        let session = row.id;
        let write = if let Some(launch) = &self.launch {
            WriteCmd::CommitAcpLaunch {
                attempt,
                key: key.clone(),
                row,
                admission: launch.admission.clone(),
            }
        } else {
            WriteCmd::CommitAcpOpen {
                attempt,
                key: key.clone(),
                row,
            }
        };
        self.store.write(write).await.map_err(unavailable)?;
        if let Some(direct) = &self.direct {
            *direct.lock() = None;
        }
        if let Some(launch) = &self.launch {
            *launch.attempt.lock() = None;
        }
        self.binding(session)
            .await?
            .ok_or_else(|| HarnessError::Unavailable("ACP open binding was not published".into()))
    }

    async fn begin(
        &self,
        key: &NativeKey,
        session: SessionId,
        generation: Option<[u8; 16]>,
        attempt: OperationId,
        work: AcpWork,
    ) -> Result<(), HarnessError> {
        self.reconcile_unsent(key).await?;
        if matches!(work, AcpWork::Restore) {
            self.clear_settled(key).await?;
        }
        let (kind, reply_deadline) = match work {
            AcpWork::Detach => (OperationKind::Detach, None),
            AcpWork::Close(deadline) => (OperationKind::Close, Some(deadline)),
            AcpWork::Restore => (OperationKind::Restore, None),
            AcpWork::Fork => (OperationKind::Fork, None),
        };
        let change = WriteCmd::ChangeAcpOperation {
            key: key.clone(),
            change: OperationChange::Begin {
                session,
                generation,
                attempt,
                kind,
                reply_deadline,
            },
        };
        let write = if kind == OperationKind::Fork {
            let fork = self
                .fork
                .as_ref()
                .and_then(Weak::upgrade)
                .ok_or(HarnessError::Closed)?;
            fork.pin_acp(attempt, self.recovery.pin(attempt));
            WriteCmd::Batch(vec![
                change,
                WriteCmd::ReserveAcpForkOpen {
                    child: self.fork_child.ok_or(HarnessError::Closed)?,
                    source: key.clone(),
                    attempt,
                },
            ])
        } else {
            change
        };
        let begun = self.store.write(write).await.map_err(unavailable);
        if begun.is_err() && kind == OperationKind::Restore {
            // It says what stands in the way, and the way out.
            self.check_clear(session).await?;
        }
        begun.map(drop)
    }

    async fn not_dispatched(
        &self,
        key: &NativeKey,
        attempt: OperationId,
    ) -> Result<(), HarnessError> {
        self.remember_not_dispatched(key, attempt);
        self.reconcile_unsent(key).await
    }

    fn remember_not_dispatched(&self, key: &NativeKey, attempt: OperationId) {
        self.unsent.lock().entry(key.clone()).or_insert(attempt);
        self.recovery
            .proof
            .lock()
            .insert(attempt, (key.clone(), NativeProof::Unsent));
        if let Some(fork) = self.fork.as_ref().and_then(Weak::upgrade) {
            fork.unpin_acp(attempt);
        }
    }

    async fn finish_open(
        &self,
        key: &NativeKey,
        attempt: OperationId,
        result: Result<(), AcpFailure>,
    ) -> Result<(), HarnessError> {
        self.change(
            key,
            match result {
                Ok(()) => OperationChange::CompleteRestore { attempt },
                Err(error) => OperationChange::FailOpen {
                    attempt,
                    failure: failure(error),
                },
            },
        )
        .await
    }

    async fn fail_exit(
        &self,
        key: &NativeKey,
        attempt: OperationId,
        error: AcpFailure,
    ) -> Result<(), HarnessError> {
        self.change(
            key,
            OperationChange::FailExit {
                attempt,
                failure: failure(error),
            },
        )
        .await?;
        self.forget_outcome(attempt);
        Ok(())
    }

    async fn begin_retry(
        &self,
        key: &NativeKey,
        previous: OperationId,
        attempt: OperationId,
        reply_deadline: Timestamp,
    ) -> Result<(), HarnessError> {
        self.reconcile_unsent(key).await?;
        self.change(
            key,
            OperationChange::RetryClose {
                previous,
                attempt,
                reply_deadline,
            },
        )
        .await?;
        #[cfg(feature = "test-support")]
        if let Some(session) = self.retry_session {
            ACP_RETRY_INTENT_COMMITTED.pause(session).await;
        }
        Ok(())
    }

    async fn finish_retry(
        &self,
        key: &NativeKey,
        attempt: OperationId,
        result: Result<(), AcpFailure>,
        commit_before: std::time::Instant,
    ) -> Result<(), HarnessError> {
        let outcome = result.map_err(failure);
        let success = outcome.is_ok();
        let command = if let Some(mut row) = self.draft.clone() {
            // A second Stop keeps the first failure and its reason.
            if !matches!(row.state, SessionState::Failed { .. }) {
                row.state = match &outcome {
                    Ok(()) => SessionState::Stopped,
                    Err(error) => SessionState::Failed {
                        reason: error.reason.clone(),
                    },
                };
            }
            row.last_active_at = Timestamp::now();
            WriteCmd::FinishAcpClose {
                key: key.clone(),
                attempt,
                row,
                outcome,
            }
        } else {
            WriteCmd::ChangeAcpOperation {
                key: key.clone(),
                change: OperationChange::FinishOrphanClose { attempt, outcome },
            }
        };
        self.store
            .write(live_close_cutoff(command, success, commit_before))
            .await
            .map_err(unavailable)?;
        Ok(())
    }
}

impl Env {
    pub(super) async fn acp_fences(
        &self,
        after: Option<OperationId>,
    ) -> ServiceResult<fleet_protocol::response::AcpFencePage> {
        const PAGE: usize = 100;
        const READ: NonZeroU32 = NonZeroU32::new(101).unwrap();
        let mut entries = tokio::time::timeout(
            Duration::from_secs(5),
            self.store()
                .read(move |conn| acp_lifecycle::list_fences(conn, after, READ)),
        )
        .await
        .map_err(|_| ServiceError::unavailable("read ACP fences timed out"))?
        .map_err(|error| fence_store_error(&error, "list", "could not read ACP fences; retry"))?;
        let next = if entries.len() > PAGE {
            entries.truncate(PAGE);
            entries.last().map(|record| record.attempt)
        } else {
            None
        };
        Ok(fleet_protocol::response::AcpFencePage { entries, next })
    }

    pub(super) async fn retry_acp_fence(
        self: &Arc<Self>,
        attempt: OperationId,
    ) -> ServiceResult<()> {
        let work = async {
            self.check_open()?;
            let fork = tokio::time::timeout(
                Duration::from_secs(5),
                self.store()
                    .read(move |conn| forks::retryable_acp_discard(conn, attempt)),
            )
            .await
            .map_err(|_| ServiceError::unavailable("read ACP attempt timed out"))?
            .map_err(|error| {
                fence_store_error(
                    &error,
                    "read retry",
                    "could not verify this ACP fence for retry",
                )
            })?;
            if let Some((child, target)) = fork {
                return self.retry_acp_fork_discard(child, attempt, target).await;
            }
            let (key, record) = tokio::time::timeout(
                Duration::from_secs(5),
                self.store().read(move |conn| {
                    let (key, record) = acp_lifecycle::operation_by_attempt(conn, attempt)?
                        .ok_or_else(|| {
                            StoreError::Refused(
                                "ACP attempt does not identify a retryable native close".into(),
                            )
                        })?;
                    if record.operation.kind != OperationKind::Close
                        || !matches!(
                            record.operation.state,
                            OperationState::Failed { settled: true, .. }
                        )
                    {
                        return Err(StoreError::Refused(
                            "ACP operation remains fenced until settlement is proved".into(),
                        ));
                    }
                    if acp_lifecycle::identity(conn, &key)? != IdentityLookup::Missing {
                        return Err(StoreError::Refused(
                            "ACP key still has a saved owner or an ambiguous binding".into(),
                        ));
                    }
                    Ok((key, record))
                }),
            )
            .await
            .map_err(|_| ServiceError::unavailable("read ACP attempt timed out"))?
            .map_err(|error| {
                fence_store_error(
                    &error,
                    "read retry",
                    "could not verify this ACP fence for retry",
                )
            })?;
            self.retry_acp_close(None, key, record).await.map_err(|error| {
                tracing::warn!(diagnostic = ?error.code, "ACP fence retry setup or close failed");
                ServiceError::new(error.code, "could not retry the ACP close; check the ACP fence before retrying")
            })
        };
        tokio::time::timeout(Duration::from_secs(40), work)
            .await
            .map_err(|_| ServiceError::unavailable("ACP fence recheck timed out"))?
    }

    async fn retry_acp_fork_discard(
        self: &Arc<Self>,
        child: SessionId,
        attempt: OperationId,
        target: NativeKey,
    ) -> ServiceResult<()> {
        let _pin = self.acp_attempts.claim_abandoned(attempt).ok_or_else(|| {
            ServiceError::conflict(
                "ACP fork recovery is in progress; check the fence before retrying",
            )
        })?;
        let retry = async {
            self.change_fork_discard(
                child,
                attempt,
                target,
                forks::AcpDiscardChange::RearmUnavailable,
            )
            .await?;
            self.recover_acp_fork(child, attempt).await?;
            if self
                .store()
                .read(move |conn| {
                    Ok(forks::reservation(conn, child)?
                        .is_some_and(|receipt| receipt.acp_fork_attempt == Some(attempt)))
                })
                .await?
            {
                return Err(ServiceError::unavailable("ACP fork discard is not settled"));
            }
            Ok(())
        };
        retry.await.map_err(|error| {
            tracing::warn!(diagnostic = ?error.code, "ACP fork discard retry did not settle");
            ServiceError::new(
                error.code,
                "could not complete the ACP fork discard; check the fence before retrying",
            )
        })
    }

    pub(super) async fn repair_acp_binding(
        self: &Arc<Self>,
        id: SessionId,
    ) -> ServiceResult<Session> {
        self.check_open()?;
        let _claim = self.claim(id).map_err(|_| {
            ServiceError::conflict("park the ACP session before repairing its binding")
        })?;
        tokio::time::timeout(Duration::from_secs(5), async {
            let row = self
                .store()
                .read(move |conn| fleet_store::sessions::get(conn, id))
                .await
                .map_err(|error| {
                    fence_store_error(
                        &error,
                        "read binding",
                        "could not read the ACP session for binding repair; retry",
                    )
                })?
                .ok_or_else(|| {
                    ServiceError::new(ErrorCode::NotFound, "the ACP session no longer exists")
                })?;
            if row.harness.kind != HarnessKind::Acp || row.native.id.is_none() {
                return Err(ServiceError::invalid(
                    "session does not have an ACP native reference",
                ));
            }
            self.store()
                .write(WriteCmd::RepairAcpBinding(id))
                .await
                .map_err(|error| {
                    fence_store_error(
                        &error,
                        "repair binding",
                        "could not repair the ACP binding; check the ACP fences",
                    )
                })?;
            self.acp_recovery.notify_one();
            Ok(row)
        })
        .await
        .map_err(|_| ServiceError::unavailable("ACP binding repair timed out"))?
    }

    pub(super) async fn retry_cold_acp_close(
        &self,
        session: Session,
        key: NativeKey,
        record: OperationRecord,
    ) -> ServiceResult<()> {
        self.retry_acp_close(Some(session), key, record).await
    }

    async fn retry_acp_close(
        &self,
        mut row: Option<Session>,
        key: NativeKey,
        record: OperationRecord,
    ) -> ServiceResult<()> {
        self.check_open()?;
        let session = record.operation.session;
        let parent = row.as_ref().and_then(|row| row.parent);
        let driver = self.driver_for(HarnessKind::Acp)?;
        let cwd = row
            .as_ref()
            .map_or_else(|| self.deps.paths.home.clone(), |row| row.cwd.clone());
        let mut spec = SessionSpec::new(session, HarnessKind::Acp, cwd);
        spec.harness.agent = Some(key.namespace.agent.as_str().into());
        if let Some(row) = &mut row {
            spec.permission_mode = row.authorized_mode.unwrap_or(row.permission_mode);
            row.interrupted = None;
        }
        spec.endpoint_id = record.endpoint;
        spec.env = super::open::agent_launch_env(self);
        spec.env_inherit = self.deps.config.agent_build.env_inherit();
        spec.check_open = self.deps.config.agent_build.open_check();
        let model = row.as_ref().and_then(|row| row.model.clone());
        let journal = Journal::new(self, row);
        #[cfg(feature = "test-support")]
        let journal = Journal {
            retry_session: Some(session),
            ..journal
        };
        spec.acp_journal = Some(Arc::new(journal));
        let route = async {
            let Some(prepared) = super::endpoint::prepare(
                self,
                record.endpoint,
                true,
                &spec.harness,
                model.as_deref(),
            )
            .await?
            else {
                return Ok(None);
            };
            spec.check_open =
                super::open::recovery_open_check(&self.deps.config.agent_build, Some(&prepared));
            let activated = self
                .deps
                .endpoints
                .activate(prepared, session, parent)
                .await?;
            spec.endpoint = Some(activated.endpoint);
            Ok::<_, ServiceError>(activated.route)
        };
        let _route = tokio::time::timeout(Duration::from_secs(5), route)
            .await
            .map_err(|_| ServiceError::unavailable("ACP retry route timed out"))??;
        let processes = ProcessBindings::new(
            Arc::clone(&self.deps.credentials),
            session,
            spec.permission_mode,
            true,
        );
        let _registration = processes.admission_guard();
        spec.on_process = Some(Arc::new(move |pid| processes.bind(pid)));
        driver
            .retry_acp_close(spec, key, record.operation.attempt)
            .await?;
        Ok(())
    }

    pub(super) fn start_acp_recovery(self: &Arc<Self>) {
        let env = Arc::downgrade(self);
        let sweep_env = env.clone();
        let sweep_shutdown = self.deps.shutdown.clone();
        tokio::spawn(async move {
            let mut timer = tokio::time::interval(SWEEP_PERIOD);
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut cursor = SweepCursor::default();
            loop {
                tokio::select! {
                    biased;
                    () = sweep_shutdown.cancelled() => break,
                    _ = timer.tick() => {}
                }
                let Some(env) = sweep_env.upgrade() else {
                    break;
                };
                env.sweep_abandoned_acp(&mut cursor).await;
            }
        });
        if !self
            .driver_for(HarnessKind::Acp)
            .is_ok_and(|driver| driver.uses_acp_journal())
        {
            return;
        }
        let ready = Arc::clone(&self.acp_recovery);
        let shutdown = self.deps.shutdown.clone();
        ready.notify_one();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    () = shutdown.cancelled() => break,
                    () = ready.notified() => {}
                }
                let Some(env) = env.upgrade() else { break };
                if let Err(error) = env.recover_acp_operations().await {
                    tracing::warn!(code = ?error.code, "ACP lifecycle recovery did not complete");
                }
            }
        });
    }

    pub(super) async fn sweep_abandoned_acp(self: &Arc<Self>, cursor: &mut SweepCursor) {
        self.acp_attempts
            .live
            .lock()
            .retain(|_, pin| pin.strong_count() > 0);
        macro_rules! slice {
            ($work:expr) => {
                tokio::select! {
                    () = self.deps.shutdown.cancelled() => return,
                    result = tokio::time::timeout(SWEEP_SLICE, $work) => {
                        if let Ok(Err(error)) = result {
                            tracing::warn!(code = ?error.code, "ACP abandoned settlement will retry");
                        }
                    }
                }
            };
        }
        if !matches!(
            tokio::time::timeout(SWEEP_SLICE, self.store().flush()).await,
            Ok(Ok(()))
        ) {
            return;
        }
        slice!(self.sweep_new_reservations(&mut cursor.new));
        slice!(self.sweep_native_attempts(&mut cursor.native));
        slice!(self.sweep_starting(&mut cursor.starting));
        slice!(self.prune_acp_proof(&mut cursor.proof));
        if let Some(hooks) = self.hooks() {
            slice!(hooks.sweep_fresh_actor_reports(&mut cursor.reports));
        }
        tokio::select! {
            () = self.deps.shutdown.cancelled() => (),
            result = self.sweep_checked_forks(&mut cursor.fork, Timestamp::now()) => {
                if let Err(error) = result {
                    tracing::warn!(code = ?error.code, "ACP fork cleanup did not complete");
                }
            }
        }
    }

    async fn sweep_checked_forks(
        self: &Arc<Self>,
        cursor: &mut Option<SessionId>,
        now: Timestamp,
    ) -> ServiceResult<()> {
        let after = *cursor;
        let page = tokio::time::timeout(
            SWEEP_SLICE,
            self.store()
                .read(move |conn| forks::checked_acp_receipts(conn, after, RECOVERY_PAGE, now)),
        )
        .await
        .map_err(|_| ServiceError::unavailable("ACP fork scan timed out"))??;
        for (child, attempt) in &page {
            *cursor = Some(*child);
            if let Some(_pin) = self.acp_attempts.claim_abandoned(*attempt) {
                return self.recover_acp_fork(*child, *attempt).await;
            }
        }
        if page.len() < RECOVERY_PAGE.get() as usize {
            *cursor = None;
        }
        Ok(())
    }

    async fn sweep_new_reservations(
        self: &Arc<Self>,
        cursor: &mut Option<SessionId>,
    ) -> ServiceResult<()> {
        let after = *cursor;
        let page = self
            .store()
            .read(move |conn| acp_lifecycle::list_reserved_news(conn, after, RECOVERY_PAGE))
            .await?;
        let exhausted = page.len() < RECOVERY_PAGE.get() as usize;
        for (session, attempt) in page {
            *cursor = Some(session);
            if !self.acp_attempts.live(attempt) {
                self.store()
                    .write(WriteCmd::AbandonAcpNew(session, attempt))
                    .await?;
            }
        }
        if exhausted {
            *cursor = None;
        }
        Ok(())
    }

    async fn sweep_native_attempts(&self, cursor: &mut Option<NativeKey>) -> ServiceResult<()> {
        let after = cursor.clone();
        let page = self
            .store()
            .read(move |conn| acp_lifecycle::list_operations(conn, after.as_ref(), RECOVERY_PAGE))
            .await?;
        let exhausted = page.len() < RECOVERY_PAGE.get() as usize;
        let journal = Journal::new(self, None);
        for (key, record) in page {
            *cursor = Some(key.clone());
            let attempt = record.operation.attempt;
            if record.operation.state != OperationState::Pending || self.acp_attempts.live(attempt)
            {
                continue;
            }
            if journal.unsent.lock().get(&key) == Some(&attempt) {
                journal.reconcile_unsent(&key).await?;
                continue;
            }
            let proof = self
                .acp_attempts
                .proof
                .lock()
                .get(&attempt)
                .and_then(|(saved, proof)| (saved == &key).then_some(*proof));
            journal
                .change(
                    &key,
                    OperationChange::RecoverAbandoned {
                        attempt,
                        restored: matches!(proof, Some(NativeProof::Restored)),
                        closed: matches!(proof, Some(NativeProof::Closed)),
                    },
                )
                .await?;
        }
        if exhausted {
            *cursor = None;
        }
        Ok(())
    }

    async fn sweep_starting(
        self: &Arc<Self>,
        cursor: &mut Option<fleet_store::page::Cursor>,
    ) -> ServiceResult<()> {
        use fleet_store::sessions::{self, SessionFilter};
        let after = cursor.clone();
        let filter = SessionFilter {
            states: vec![fleet_store::types::SessionStateTag::Starting],
            include_hidden: true,
            ..SessionFilter::default()
        };
        let read_filter = filter.clone();
        let page = self
            .store()
            .read(move |conn| {
                sessions::list(
                    conn,
                    &read_filter,
                    &fleet_store::page::Page {
                        after,
                        limit: RECOVERY_PAGE.get(),
                    },
                )
            })
            .await?;
        for row in page.rows {
            *cursor = Some(sessions::cursor_of(&filter, &row));
            if row.harness.kind == HarnessKind::Acp
                && let Ok(_claim) = self.claim(row.id)
            {
                super::open::recover_abandoned_start(self, row.id, false).await?;
            }
        }
        *cursor = page.next;
        Ok(())
    }

    async fn prune_acp_proof(&self, cursor: &mut Option<OperationId>) -> ServiceResult<()> {
        let start = cursor.map_or(Unbounded, Excluded);
        let page: Vec<_> = self
            .acp_attempts
            .proof
            .lock()
            .range((start, Unbounded))
            .take(RECOVERY_PAGE.get() as usize)
            .map(|(attempt, (key, proof))| (*attempt, key.clone(), *proof))
            .collect();
        if !page.is_empty() {
            tokio::time::timeout(SWEEP_SLICE, self.store().flush())
                .await
                .map_err(|_| ServiceError::unavailable("ACP proof writer barrier timed out"))??;
        }
        let exhausted = page.len() < RECOVERY_PAGE.get() as usize;
        let journal = Journal::new(self, None);
        for (attempt, key, proof) in page {
            *cursor = Some(attempt);
            let owner = match proof {
                NativeProof::ForkDiscard(fork, _) => fork,
                _ => attempt,
            };
            if self.acp_attempts.live(owner) {
                continue;
            }
            let read_key = key.clone();
            let pending = self
                .store()
                .read(move |conn| match proof {
                    NativeProof::ForkDiscard(fork, _) => {
                        forks::acp_discard_pending(conn, fork, attempt)
                    }
                    NativeProof::ForkUnsupportedBeforeDispatch => {
                        forks::acp_discard_active(conn, attempt)
                    }
                    _ => Ok(
                        acp_lifecycle::operation(conn, &read_key)?.is_some_and(|op| {
                            op.attempt == attempt && op.state == OperationState::Pending
                        }),
                    ),
                })
                .await?;
            if !pending {
                if matches!(proof, NativeProof::Unsent) {
                    let mut unsent = journal.unsent.lock();
                    if unsent.get(&key) == Some(&attempt) {
                        unsent.remove(&key);
                    }
                }
                journal.forget_outcome(attempt);
            }
        }
        if exhausted {
            *cursor = None;
        }
        Ok(())
    }

    /// Notes what an earlier run left open, before this run begins an attempt.
    /// A fork keeps its own receipt rules.
    pub(super) async fn note_earlier_acp(&self) -> ServiceResult<()> {
        let open = self
            .store()
            .read(|conn| acp_lifecycle::list_operations(conn, None, NonZeroU32::MAX))
            .await?;
        *self.acp_attempts.earlier.lock() = open
            .into_iter()
            .map(|(key, record)| (key, record.operation))
            .filter(|(_, operation)| {
                operation.kind != OperationKind::Fork
                    && !matches!(
                        operation.state,
                        OperationState::Failed { settled: true, .. }
                    )
            })
            .map(|(key, operation)| (key, operation.attempt, operation.kind))
            .collect();
        Ok(())
    }

    /// Settles what [`Self::note_earlier_acp`] noted. Only for a caller with
    /// proof that every process of the earlier run is gone: then none of this
    /// work can be in flight. A refusal means that the attempt is no longer the
    /// recorded one, so nothing is left to settle.
    pub(super) async fn settle_earlier_acp(&self) -> ServiceResult<()> {
        let earlier = self.acp_attempts.earlier.lock().clone();
        for (key, attempt, kind) in earlier {
            // Still Pending unless the sweep came first. The second change takes both.
            let closed =
                (kind == OperationKind::Close).then_some(OperationChange::RecoverAbandoned {
                    attempt,
                    restored: false,
                    closed: true,
                });
            let settled = OperationChange::Reconcile {
                attempt,
                proof: Reconciliation::Settled,
            };
            for change in closed.into_iter().chain([settled]) {
                let key = key.clone();
                match self
                    .store()
                    .write(WriteCmd::ChangeAcpOperation { key, change })
                    .await
                {
                    Ok(_) | Err(StoreError::Refused(_)) => {}
                    Err(error) => return Err(error.into()),
                }
            }
            self.acp_attempts
                .earlier
                .lock()
                .retain(|(_, noted, _)| *noted != attempt);
        }
        Ok(())
    }

    async fn recover_acp_operations(&self) -> ServiceResult<()> {
        const PAGE: NonZeroU32 = NonZeroU32::new(64).unwrap();
        let deadline = Instant::now() + Duration::from_secs(40);
        let mut after = None;
        loop {
            self.check_open()?;
            let page = tokio::time::timeout_at(
                deadline.min(Instant::now() + Duration::from_secs(5)),
                self.store()
                    .read(move |conn| acp_lifecycle::list_operations(conn, after.as_ref(), PAGE)),
            )
            .await
            .map_err(|_| ServiceError::unavailable("ACP recovery scan timed out"))??;
            if page.is_empty() {
                return Ok(());
            }
            after = page.last().map(|(key, _)| key.clone());
            for (key, record) in page {
                let result =
                    tokio::time::timeout_at(deadline, self.recover_acp_operation(key, record))
                        .await
                        .map_err(|_| ServiceError::unavailable("ACP recovery timed out"))?;
                if let Err(error) = result {
                    tracing::warn!(code = ?error.code, "ACP lifecycle operation remains fenced");
                }
            }
        }
    }

    async fn recover_acp_operation(
        &self,
        key: NativeKey,
        record: OperationRecord,
    ) -> ServiceResult<()> {
        self.check_open()?;
        if !matches!(&record.operation.state, OperationState::Failed { settled: true, reason }
            if reason != acp_lifecycle::RECOVERED_CLOSE_FAILURE)
        {
            return Ok(());
        }
        #[cfg(feature = "test-support")]
        ACP_RECOVERY_PAUSE.pause(record.operation.session).await;
        let lookup = key.clone();
        let identity = self
            .store()
            .read(move |conn| acp_lifecycle::identity(conn, &lookup))
            .await?;
        if record.operation.kind == OperationKind::Close {
            if identity == IdentityLookup::Missing {
                self.retry_acp_close(None, key, record).await?;
            }
        } else if identity != IdentityLookup::Ambiguous {
            Journal::new(self, None)
                .change(
                    &key,
                    OperationChange::Reconcile {
                        attempt: record.operation.attempt,
                        proof: Reconciliation::Settled,
                    },
                )
                .await?;
        }
        Ok(())
    }
}
