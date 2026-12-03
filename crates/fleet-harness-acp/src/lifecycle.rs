use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use fleet_core::acp_lifecycle::NativeKey;
use fleet_core::{OperationId, SessionId};
use fleet_harness::HarnessError;
use fleet_harness::acp::{AcpFailure, AcpJournal, AcpWork, ForkCommitCheck};
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;

pub(crate) const ADMISSION_TIMEOUT: Duration = Duration::from_secs(40);
pub(crate) const STORE_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Default)]
pub(crate) struct Lifecycle(Mutex<HashMap<NativeKey, State>>);

#[derive(Debug)]
enum State {
    Opening(Arc<Notify>),
    Open,
    Forking {
        attached: bool,
        settled: Arc<Notify>,
        detached_failure: Option<String>,
    },
    Closing(Arc<Notify>),
    Failed(String),
}

impl Lifecycle {
    pub(crate) async fn restore(
        self: &Arc<Self>,
        key: NativeKey,
        deadline: Instant,
    ) -> Result<Claim, HarnessError> {
        loop {
            let retired = {
                let mut states = self.0.lock();
                if Instant::now() >= deadline {
                    return Err(HarnessError::Timeout("ACP native session admission"));
                }
                match states.get(&key) {
                    Some(
                        State::Opening(retired)
                        | State::Closing(retired)
                        | State::Forking {
                            settled: retired, ..
                        },
                    ) => Arc::clone(retired).notified_owned(),
                    Some(State::Failed(reason)) => {
                        return Err(HarnessError::Unavailable(reason.clone()));
                    }
                    Some(State::Open) => return Err(HarnessError::Busy),
                    None => {
                        states.insert(key.clone(), State::Opening(Arc::new(Notify::new())));
                        return Ok(Claim::new(self, key));
                    }
                }
            };
            tokio::time::timeout_at(deadline, retired)
                .await
                .map_err(|_| HarnessError::Timeout("ACP native session admission"))?;
        }
    }

    pub(crate) fn created(self: &Arc<Self>, key: NativeKey) -> Result<Claim, HarnessError> {
        let mut states = self.0.lock();
        if states.contains_key(&key) {
            return Err(HarnessError::Protocol(
                "ACP returned an identity that is already in use".into(),
            ));
        }
        states.insert(key.clone(), State::Opening(Arc::new(Notify::new())));
        Ok(Claim::new(self, key))
    }

    pub(crate) async fn fork(
        self: &Arc<Self>,
        key: NativeKey,
        deadline: Instant,
    ) -> Result<ForkClaim, HarnessError> {
        loop {
            let wait = {
                let mut states = self.0.lock();
                if Instant::now() >= deadline {
                    return Err(HarnessError::Timeout("claim ACP fork source"));
                }
                match states.get(&key) {
                    Some(State::Opening(retired) | State::Closing(retired)) => {
                        Arc::clone(retired).notified_owned()
                    }
                    Some(State::Forking { .. }) => return Err(HarnessError::Busy),
                    Some(State::Failed(reason)) => {
                        return Err(HarnessError::Unavailable(reason.clone()));
                    }
                    open => {
                        let attached = open.is_some();
                        let settled = Arc::new(Notify::new());
                        states.insert(
                            key.clone(),
                            State::Forking {
                                attached,
                                settled: Arc::clone(&settled),
                                detached_failure: None,
                            },
                        );
                        return Ok(ForkClaim {
                            key,
                            lifecycle: Arc::clone(self),
                            settled,
                        });
                    }
                }
            };
            tokio::time::timeout_at(deadline, wait)
                .await
                .map_err(|_| HarnessError::Timeout("claim ACP fork source"))?;
        }
    }
}

pub(crate) struct ForkClaim {
    pub(crate) key: NativeKey,
    lifecycle: Arc<Lifecycle>,
    settled: Arc<Notify>,
}

impl ForkClaim {
    pub(crate) fn publication_check(&self, deadline: Instant) -> ForkCommitCheck {
        let lifecycle = Arc::clone(&self.lifecycle);
        let key = self.key.clone();
        let settled = Arc::clone(&self.settled);
        Box::new(move |claim| {
            let states = lifecycle.0.lock();
            Instant::now() < deadline
                && matches!(states.get(&key),
                    Some(State::Forking { settled: running, .. }) if Arc::ptr_eq(running, &settled))
                && claim()
        })
    }
}

impl Drop for ForkClaim {
    fn drop(&mut self) {
        let mut states = self.lifecycle.0.lock();
        if !matches!(
            states.get(&self.key),
            Some(State::Forking { settled, .. }) if Arc::ptr_eq(settled, &self.settled)
        ) {
            return;
        }
        if let Some(State::Forking {
            attached,
            settled,
            detached_failure,
        }) = states.remove(&self.key)
        {
            if attached {
                states.insert(self.key.clone(), State::Open);
            } else if let Some(reason) = detached_failure {
                states.insert(self.key.clone(), State::Failed(reason));
            }
            settled.notify_waiters();
        }
    }
}

pub(crate) struct Claim {
    lifecycle: Arc<Lifecycle>,
    key: NativeKey,
    failure: Option<String>,
}

impl Claim {
    fn new(lifecycle: &Arc<Lifecycle>, key: NativeKey) -> Self {
        Self {
            lifecycle: Arc::clone(lifecycle),
            key,
            failure: None,
        }
    }

    pub(crate) fn closing(&self) {
        let mut states = self.lifecycle.0.lock();
        let Some(state) = states.get_mut(&self.key) else {
            return;
        };
        let retired = match state {
            State::Opening(retired)
            | State::Forking {
                settled: retired, ..
            } => Arc::clone(retired),
            State::Open => Arc::new(Notify::new()),
            State::Closing(_) | State::Failed(_) => return,
        };
        *state = State::Closing(retired);
    }

    pub(crate) fn opened(&self) -> bool {
        let mut states = self.lifecycle.0.lock();
        let Some(state @ State::Opening(_)) = states.get_mut(&self.key) else {
            return false;
        };
        let previous = std::mem::replace(state, State::Open);
        if let State::Opening(ready) = previous {
            ready.notify_waiters();
        }
        true
    }

    pub(crate) fn key(&self) -> &NativeKey {
        &self.key
    }

    pub(crate) fn failed(&mut self, reason: String) {
        self.failure = Some(reason);
    }
}

#[derive(Clone)]
pub(crate) struct BoundJournal {
    pub(crate) journal: Arc<dyn AcpJournal>,
    pub(crate) session: SessionId,
    pub(crate) key: NativeKey,
    pub(crate) generation: Option<[u8; 16]>,
}

pub(crate) struct Settlement {
    journal: Arc<dyn AcpJournal>,
    key: NativeKey,
    attempt: OperationId,
    owner: Option<Arc<()>>,
    outcome: Option<SettlementOutcome>,
    dispatch: Option<Arc<DispatchProof>>,
}

#[derive(Default)]
pub(crate) struct DispatchProof(AtomicU8);

impl DispatchProof {
    const PENDING: u8 = 0;
    const STARTED: u8 = 1;
    const SUPPRESSED: u8 = 2;

    pub(crate) fn start(&self) -> bool {
        self.0
            .compare_exchange(
                Self::PENDING,
                Self::STARTED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    pub(crate) fn suppress(&self) -> bool {
        self.0.compare_exchange(
            Self::PENDING,
            Self::SUPPRESSED,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) != Err(Self::STARTED)
    }
}

pub(crate) enum SettlementOutcome {
    Unsent,
    Open(Result<(), AcpFailure>),
    Close(Result<(), AcpFailure>, std::time::Instant),
}

impl Settlement {
    pub(crate) fn new(journal: Arc<dyn AcpJournal>, key: NativeKey, attempt: OperationId) -> Self {
        Self {
            owner: journal.pin_attempt(attempt),
            journal,
            key,
            attempt,
            outcome: Some(SettlementOutcome::Unsent),
            dispatch: None,
        }
    }

    pub(crate) fn track_dispatch(&mut self, proof: Arc<DispatchProof>) {
        self.dispatch = Some(proof);
    }

    pub(crate) fn attempt(&self) -> OperationId {
        self.attempt
    }

    pub(crate) fn disarm(&mut self) {
        self.outcome = None;
        self.dispatch = None;
    }

    pub(crate) fn outcome(&mut self, outcome: SettlementOutcome) {
        match &outcome {
            SettlementOutcome::Open(Ok(())) => {
                self.journal.remember_restored(&self.key, self.attempt);
            }
            SettlementOutcome::Close(result, _)
                if result.is_ok() || result.as_ref().is_err_and(|failure| failure.settled) =>
            {
                self.journal.remember_closed(&self.key, self.attempt);
            }
            _ => {}
        }
        self.outcome = Some(outcome);
    }

    pub(crate) fn is_unsent(&self) -> bool {
        self.dispatch.as_ref().map_or_else(
            || matches!(self.outcome, Some(SettlementOutcome::Unsent)),
            |proof| proof.suppress(),
        )
    }

    pub(crate) async fn commit(&mut self, deadline: Instant) -> Result<(), HarnessError> {
        if let Some(outcome) = &self.outcome {
            let outcome = if self.is_unsent() {
                &SettlementOutcome::Unsent
            } else {
                outcome
            };
            tokio::time::timeout_at(
                deadline,
                write_settlement(self.journal.as_ref(), &self.key, self.attempt, outcome),
            )
            .await
            .map_err(|_| HarnessError::Timeout("commit ACP lifecycle outcome"))??;
            self.journal.forget_outcome(self.attempt);
            self.disarm();
        }
        Ok(())
    }
}

impl Drop for Settlement {
    fn drop(&mut self) {
        let Some(mut outcome) = self.outcome.take() else {
            return;
        };
        if self.dispatch.as_ref().is_some_and(|proof| proof.suppress()) {
            outcome = SettlementOutcome::Unsent;
        }
        let journal = Arc::clone(&self.journal);
        let key = self.key.clone();
        let attempt = self.attempt;
        let owner = self.owner.take();
        if matches!(outcome, SettlementOutcome::Unsent) {
            journal.remember_not_dispatched(&key, attempt);
        }
        tokio::spawn(async move {
            if let SettlementOutcome::Close(result, cutoff) = &mut outcome
                && result.is_ok()
                && std::time::Instant::now() >= *cutoff
            {
                *result = Err(AcpFailure {
                    reason: "ACP native close was confirmed but its publication timed out".into(),
                    settled: true,
                });
            }
            let _ = tokio::time::timeout(STORE_TIMEOUT, async {
                if write_settlement(journal.as_ref(), &key, attempt, &outcome)
                    .await
                    .is_ok()
                {
                    journal.forget_outcome(attempt);
                    return;
                }
                match outcome {
                    SettlementOutcome::Close(result, _) => {
                        let failure = result.err().unwrap_or_else(|| AcpFailure {
                            reason: "ACP native close was confirmed but its publication failed"
                                .into(),
                            settled: true,
                        });
                        let _ = journal.fail_exit(&key, attempt, failure).await;
                    }
                    SettlementOutcome::Open(Ok(())) => {
                        let _ = journal
                            .finish_open(
                                &key,
                                attempt,
                                Err(AcpFailure {
                                    reason: "ACP restore was confirmed but its publication failed"
                                        .into(),
                                    settled: true,
                                }),
                            )
                            .await;
                    }
                    _ => {}
                }
            })
            .await;
            drop(owner);
        });
    }
}

async fn write_settlement(
    journal: &dyn AcpJournal,
    key: &NativeKey,
    attempt: OperationId,
    outcome: &SettlementOutcome,
) -> Result<(), HarnessError> {
    match outcome {
        SettlementOutcome::Unsent => journal.not_dispatched(key, attempt).await,
        SettlementOutcome::Open(result) => journal.finish_open(key, attempt, result.clone()).await,
        SettlementOutcome::Close(result, deadline) => {
            journal
                .finish_retry(key, attempt, result.clone(), *deadline)
                .await
        }
    }
}

impl BoundJournal {
    pub(crate) async fn begin_restore(&self) -> Result<Settlement, HarnessError> {
        self.begin_attempt(AcpWork::Restore).await
    }

    async fn begin_attempt(&self, work: AcpWork) -> Result<Settlement, HarnessError> {
        let attempt = OperationId::new();
        let settlement = Settlement::new(Arc::clone(&self.journal), self.key.clone(), attempt);
        tokio::time::timeout(
            STORE_TIMEOUT,
            self.journal
                .begin(&self.key, self.session, self.generation, attempt, work),
        )
        .await
        .map_err(|_| HarnessError::Timeout("commit ACP lifecycle intent"))??;
        Ok(settlement)
    }

    pub(crate) async fn begin_fork(&self) -> Result<Settlement, HarnessError> {
        self.begin_attempt(AcpWork::Fork).await
    }

    pub(crate) async fn begin_exit(&self, work: AcpWork) -> Result<Box<Settlement>, HarnessError> {
        let mut settlement = self.begin_attempt(work).await?;
        if matches!(work, AcpWork::Detach) {
            settlement.disarm();
        }
        Ok(Box::new(settlement))
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        let mut states = self.lifecycle.0.lock();
        if let Some(State::Forking {
            attached,
            detached_failure,
            ..
        }) = states.get_mut(&self.key)
        {
            *attached = false;
            *detached_failure = self.failure.take();
            return;
        }
        let previous = states.remove(&self.key);
        if let Some(reason) = self.failure.take() {
            states.insert(self.key.clone(), State::Failed(reason));
        }
        if let Some(State::Closing(retired) | State::Opening(retired)) = previous {
            retired.notify_waiters();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_core::acp_lifecycle::{Namespace, NativeStore};

    #[tokio::test(start_paused = true)]
    async fn a_second_restore_waits_for_the_first_open_to_retire() {
        let lifecycle = Arc::new(Lifecycle::default());
        let key = NativeKey {
            namespace: Namespace {
                agent: "synthetic".into(),
                store: NativeStore::Primary,
            },
            native_id: "synthetic-opening".into(),
        };
        let deadline = Instant::now() + Duration::from_secs(1);
        let first = lifecycle.restore(key.clone(), deadline).await.unwrap();
        let second = lifecycle.restore(key, deadline);
        tokio::pin!(second);
        assert!(futures::poll!(second.as_mut()).is_pending());
        drop(first);
        assert!(second.await.unwrap().opened());
    }

    #[tokio::test(start_paused = true)]
    async fn closing_an_opening_claim_revokes_readiness() {
        let lifecycle = Arc::new(Lifecycle::default());
        let key = NativeKey {
            namespace: Namespace {
                agent: "synthetic".into(),
                store: NativeStore::Primary,
            },
            native_id: "synthetic-closing-open".into(),
        };
        let deadline = Instant::now() + Duration::from_secs(1);
        let opening = lifecycle.restore(key.clone(), deadline).await.unwrap();
        opening.closing();
        assert!(!opening.opened());

        let resume = lifecycle.restore(key, deadline);
        tokio::pin!(resume);
        assert!(futures::poll!(resume.as_mut()).is_pending());
        drop(opening);
        assert!(resume.await.unwrap().opened());
    }

    #[tokio::test(start_paused = true)]
    async fn fork_during_close_rechecks_the_outcome() {
        let lifecycle = Arc::new(Lifecycle::default());
        let key = NativeKey {
            namespace: Namespace {
                agent: "synthetic".into(),
                store: NativeStore::Primary,
            },
            native_id: "synthetic-fork-during-close".into(),
        };
        let deadline = Instant::now() + Duration::from_secs(1);
        let mut attachment = lifecycle.restore(key.clone(), deadline).await.unwrap();
        assert!(attachment.opened());
        attachment.closing();

        let fork = lifecycle.fork(key, deadline);
        tokio::pin!(fork);
        assert!(futures::poll!(fork.as_mut()).is_pending());
        attachment.failed("synthetic close failure".into());
        drop(attachment);
        assert!(matches!(
            fork.await,
            Err(HarnessError::Unavailable(reason)) if reason == "synthetic close failure"
        ));
    }

    #[tokio::test]
    async fn a_fork_rejects_an_opening_target_without_waiting() {
        let lifecycle = Arc::new(Lifecycle::default());
        let source = NativeKey {
            namespace: Namespace {
                agent: "synthetic".into(),
                store: NativeStore::Primary,
            },
            native_id: "synthetic-fork-source".into(),
        };
        let target = NativeKey {
            native_id: "synthetic-fork-target".into(),
            namespace: source.namespace.clone(),
        };
        let deadline = Instant::now() + Duration::from_secs(2);
        let _source = lifecycle.fork(source, deadline).await.unwrap();
        let opening = lifecycle.restore(target.clone(), deadline).await.unwrap();
        assert!(matches!(
            lifecycle.created(target),
            Err(HarnessError::Protocol(_))
        ));
        assert!(
            opening.opened(),
            "the prior target claim still owns publication"
        );
    }

    #[tokio::test]
    async fn a_duplicate_fork_is_refused_without_waiting_for_its_source() {
        let lifecycle = Arc::new(Lifecycle::default());
        let key = NativeKey {
            namespace: Namespace {
                agent: "synthetic".into(),
                store: NativeStore::Primary,
            },
            native_id: "synthetic-duplicate-fork".into(),
        };
        let deadline = Instant::now() + Duration::from_secs(2);
        let first = lifecycle.fork(key.clone(), deadline).await.unwrap();
        let second = lifecycle.fork(key, deadline);
        tokio::pin!(second);
        assert!(matches!(
            futures::poll!(second.as_mut()),
            std::task::Poll::Ready(Err(HarnessError::Busy))
        ));
        drop(first);
    }

    #[tokio::test]
    async fn close_retires_the_source_without_waiting_for_its_fork() {
        let lifecycle = Arc::new(Lifecycle::default());
        let key = NativeKey {
            namespace: Namespace {
                agent: "synthetic".into(),
                store: NativeStore::Primary,
            },
            native_id: "synthetic-fork-retirement".into(),
        };
        let deadline = Instant::now() + Duration::from_secs(2);
        let attachment = lifecycle.restore(key.clone(), deadline).await.unwrap();
        assert!(attachment.opened());
        let fork = lifecycle.fork(key.clone(), deadline).await.unwrap();
        let commit = fork.publication_check(deadline);
        assert!(commit(&|| true));
        attachment.closing();
        assert!(!commit(&|| true));
        drop(attachment);
        let restored = lifecycle.restore(key.clone(), deadline).await.unwrap();
        assert!(restored.opened());
        let next_fork = lifecycle.fork(key.clone(), deadline).await.unwrap();
        assert!(!commit(&|| true));
        drop(fork);
        assert!(next_fork.publication_check(deadline)(&|| true));
        drop(next_fork);
        assert!(matches!(
            lifecycle.restore(key, deadline).await,
            Err(HarnessError::Busy)
        ));
    }
}
