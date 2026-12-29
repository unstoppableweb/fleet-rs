//! The delegation record writer.
//!
//! Every change to a delegation record goes through one task, in the order
//! the broker decided it. That gives two properties the broker relies on
//! without holding a lock across a store write:
//!
//! - **Order.** Senders enqueue while holding the broker's state lock (a
//!   non-blocking channel send), so the store sees changes in the order the
//!   state changed; a stale snapshot can never overwrite a newer one.
//! - **Read-modify-write is race-free.** [`Persister::mark_notified`] flips
//!   one flag on the *stored* record; being the only writer, the task reads
//!   it after all earlier changes committed.
//!
//! Consecutive upserts of the same record coalesce into one row write, and a
//! batch is one store command. After a batch commits, each distinct record is
//! announced as [`EventBody::DelegationUpserted`], so a subscriber that sees
//! it can read the same state from the store.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use fleet_core::model::{Delegation, DelegationStatus};
use fleet_core::{ReservationId, SessionId, Timestamp};
use fleet_protocol::event::EventBody;
use fleet_store::broker_delivery::cutover::{SettlementCommit, commit_broker_settlement};
use fleet_store::broker_delivery::{
    Activation, EndDisposition, EndEvidence, EndOwner, GenerationId, InputOwner, Write, activation,
    owned_quarantine_receipt, owner_snapshot, settlement_receipt,
};
use fleet_store::{Store, StoreError, WriteCmd, delegations};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use uuid::Uuid;

use crate::bus::EventBus;
use crate::sessions::OwnedEnd;

/// Messages handled per store command at most.
const MAX_BATCH: usize = 256;
const WRITE_BUDGET: Duration = Duration::from_secs(5);
const RECEIPT_RETRY_MIN: Duration = Duration::from_millis(100);
const RECEIPT_RETRY_MAX: Duration = Duration::from_secs(2);
pub(super) const SETTLEMENT_ACK_BUDGET: Duration = Duration::from_secs(45);

enum Msg {
    Upsert(Box<Delegation>),
    Settle(Box<Settlement>, SettlementReply),
    Notified(Vec<SessionId>),
    Accepted(Vec<GenerationId>),
    Barrier(oneshot::Sender<()>),
}

enum SettlementReply {
    Legacy(oneshot::Sender<bool>),
    Tracked {
        ack: oneshot::Sender<SettlementCommit>,
        activation_checked: Arc<AtomicBool>,
    },
}

impl SettlementReply {
    fn mark_activation_checked(&self) {
        if let Self::Tracked {
            activation_checked, ..
        } = self
        {
            activation_checked.store(true, Ordering::Release);
        }
    }

    fn send(self, verdict: SettlementCommit) {
        match (self, verdict) {
            (Self::Legacy(ack), SettlementCommit::Committed { report }) => {
                let _ = ack.send(report);
            }
            (Self::Legacy(ack), SettlementCommit::ClosedBeforeAdmission) => {
                let _ = ack.send(false);
            }
            (Self::Tracked { ack, .. }, verdict) => {
                let _ = ack.send(verdict);
            }
            _ => {}
        }
    }
}

struct Settlement {
    operation: Uuid,
    record: Delegation,
    next: Option<Delegation>,
    proof: Option<SettlementProof>,
}

#[derive(Clone, Copy)]
pub(super) enum SettlementProof {
    Turn(OwnedEnd),
    Unused(InputOwner),
    UnusedCandidate(ReservationId),
}

pub(super) type SettlementTicket = (Uuid, oneshot::Receiver<SettlementCommit>, Arc<AtomicBool>);

impl SettlementProof {
    pub(super) fn waiting(self) -> Option<OwnedEnd> {
        match self {
            Self::Turn(end) if matches!(end.evidence, EndEvidence::Waiting(_)) => Some(end),
            _ => None,
        }
    }
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct ReceiptGates {
    pub(crate) fail_activation: crate::test_gate::FailOnce,
    pub(crate) fail_second_activation: crate::test_gate::FailOnce,
    pub(crate) activation_read_retry: crate::test_gate::Gate,
    pub(crate) defer_verdict: crate::test_gate::FailOnce,
    pub(crate) read: crate::test_gate::Gate,
    pub(crate) fail_read: crate::test_gate::FailOnce,
    pub(crate) owned_recovery: crate::test_gate::Gate<Uuid>,
    pub(crate) before_projection: crate::test_gate::Gate,
}

/// Handle to the writer task. Cheap to clone.
#[derive(Clone)]
pub(crate) struct Persister {
    // Unbounded on purpose: a message exists per delegation state change
    // (a handful per delegate lifetime), the writer drains them
    // continuously and coalesces, and senders must never block while they
    // hold the broker's state lock.
    tx: mpsc::UnboundedSender<Msg>,
    #[cfg(test)]
    pub(crate) before_notified: std::sync::Arc<crate::test_gate::Gate>,
    #[cfg(test)]
    pub(crate) before_settle: std::sync::Arc<crate::test_gate::Gate>,
    #[cfg(test)]
    pub(crate) receipt: std::sync::Arc<ReceiptGates>,
}

impl Persister {
    /// Starts the writer task; it ends when the last handle is dropped.
    pub(crate) fn spawn(
        tasks: &TaskTracker,
        store: Store,
        bus: EventBus,
        shutdown: CancellationToken,
    ) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        #[cfg(test)]
        let before_notified = std::sync::Arc::new(crate::test_gate::Gate::default());
        #[cfg(test)]
        let before_settle = std::sync::Arc::new(crate::test_gate::Gate::default());
        #[cfg(test)]
        let receipt = std::sync::Arc::new(ReceiptGates::default());
        tasks.spawn(run(
            store,
            bus,
            rx,
            shutdown,
            #[cfg(test)]
            std::sync::Arc::clone(&before_notified),
            #[cfg(test)]
            std::sync::Arc::clone(&before_settle),
            #[cfg(test)]
            std::sync::Arc::clone(&receipt),
        ));
        Self {
            tx,
            #[cfg(test)]
            before_notified,
            #[cfg(test)]
            before_settle,
            #[cfg(test)]
            receipt,
        }
    }

    /// Records `rec` (fire and forget).
    pub(crate) fn upsert(&self, rec: Delegation) {
        let _ = self.tx.send(Msg::Upsert(Box::new(rec)));
    }

    /// Acknowledges this settlement after it commits, with whether it owes a report.
    pub(super) fn settle(
        &self,
        record: Delegation,
        next: Option<Delegation>,
    ) -> oneshot::Receiver<bool> {
        let (ack, done) = oneshot::channel();
        self.submit_settlement(None, record, next, None, SettlementReply::Legacy(ack));
        done
    }

    pub(super) fn settle_tracked(
        &self,
        record: Delegation,
        proof: Option<SettlementProof>,
        operation: Option<Uuid>,
    ) -> SettlementTicket {
        let (ack, done) = oneshot::channel();
        let activation_checked = Arc::new(AtomicBool::new(false));
        let operation = self.submit_settlement(
            operation,
            record,
            None,
            proof,
            SettlementReply::Tracked {
                ack,
                activation_checked: Arc::clone(&activation_checked),
            },
        );
        (operation, done, activation_checked)
    }

    fn submit_settlement(
        &self,
        operation: Option<Uuid>,
        record: Delegation,
        next: Option<Delegation>,
        proof: Option<SettlementProof>,
        ack: SettlementReply,
    ) -> Uuid {
        let operation = operation.unwrap_or_else(Uuid::now_v7);
        let settlement = Settlement {
            operation,
            record,
            next,
            proof,
        };
        let _ = self.tx.send(Msg::Settle(Box::new(settlement), ack));
        operation
    }

    /// Marks the stored records of `children` as notified.
    pub(crate) fn mark_notified(&self, children: Vec<SessionId>) {
        let _ = self.tx.send(Msg::Notified(children));
    }

    pub(super) fn reports_accepted(&self, reports: Vec<GenerationId>) {
        let _ = self.tx.send(Msg::Accepted(reports));
    }

    /// Resolves once everything sent before is committed and announced.
    pub(crate) async fn flush(&self) {
        let (ack, done) = oneshot::channel();
        if self.tx.send(Msg::Barrier(ack)).is_ok() {
            let _ = done.await;
        }
    }
}

async fn run(
    store: Store,
    bus: EventBus,
    mut rx: mpsc::UnboundedReceiver<Msg>,
    shutdown: CancellationToken,
    #[cfg(test)] before_notified: std::sync::Arc<crate::test_gate::Gate>,
    #[cfg(test)] before_settle: std::sync::Arc<crate::test_gate::Gate>,
    #[cfg(test)] receipt: std::sync::Arc<ReceiptGates>,
) {
    let mut batch = Vec::with_capacity(MAX_BATCH);
    while rx.recv_many(&mut batch, MAX_BATCH).await > 0 {
        let mut pending: HashMap<SessionId, Delegation> = HashMap::new();
        let mut order: Vec<SessionId> = Vec::new();
        for msg in batch.drain(..) {
            match msg {
                Msg::Upsert(rec) => {
                    let child = rec.child;
                    if pending.insert(child, *rec).is_none() {
                        order.push(child);
                    }
                }
                Msg::Settle(settlement, ack) => {
                    flush(&store, &bus, &mut pending, &mut order).await;
                    #[cfg(test)]
                    before_settle.pause(settlement.record.child).await;
                    settle(
                        &store,
                        &bus,
                        *settlement,
                        ack,
                        &shutdown,
                        #[cfg(test)]
                        std::sync::Arc::clone(&receipt),
                    )
                    .await;
                }
                Msg::Notified(children) => {
                    // The read below must see everything sent before.
                    flush(&store, &bus, &mut pending, &mut order).await;
                    #[cfg(test)]
                    for &child in &children {
                        before_notified.pause(child).await;
                    }
                    mark_notified(&store, &bus, children).await;
                }
                Msg::Accepted(reports) => {
                    flush(&store, &bus, &mut pending, &mut order).await;
                    publish_accepted(&store, &bus, reports).await;
                }
                Msg::Barrier(ack) => {
                    flush(&store, &bus, &mut pending, &mut order).await;
                    let _ = ack.send(());
                }
            }
        }
        flush(&store, &bus, &mut pending, &mut order).await;
    }
}

/// Writes and announces the pending records as one command.
async fn flush(
    store: &Store,
    bus: &EventBus,
    pending: &mut HashMap<SessionId, Delegation>,
    order: &mut Vec<SessionId>,
) {
    if !pending.is_empty() {
        let recs: Vec<Delegation> = order
            .drain(..)
            .filter_map(|child| pending.remove(&child))
            .collect();
        pending.clear();
        let cmd = WriteCmd::Batch(
            recs.iter()
                .cloned()
                .map(WriteCmd::UpsertDelegation)
                .collect(),
        );
        match store.write(cmd).await {
            Ok(_) => {
                for rec in recs {
                    bus.publish(EventBody::DelegationUpserted(rec));
                }
            }
            Err(e) => tracing::error!(error = %e, "persisting delegation records failed"),
        }
    }
}

async fn settle(
    store: &Store,
    bus: &EventBus,
    settlement: Settlement,
    ack: SettlementReply,
    shutdown: &CancellationToken,
    #[cfg(test)] receipt_gates: std::sync::Arc<ReceiptGates>,
) {
    let child = settlement.record.child;
    let marker = read_activation(
        store,
        #[cfg(test)]
        child,
        #[cfg(test)]
        &receipt_gates,
    )
    .await;
    match marker {
        Ok(marker) => {
            settle_after_activation(
                store,
                bus,
                settlement,
                ack,
                shutdown,
                marker,
                #[cfg(test)]
                receipt_gates,
            )
            .await;
        }
        Err(error) => {
            tracing::warn!(session = %child, %error, "retaining unsubmitted settlement");
            let (store, bus, shutdown) = (store.clone(), bus.clone(), shutdown.clone());
            tokio::spawn(async move {
                let mut delay = RECEIPT_RETRY_MIN;
                loop {
                    tokio::select! {
                        () = shutdown.cancelled() => return,
                        () = tokio::time::sleep(delay) => {}
                    }
                    let marker = tokio::select! {
                        () = shutdown.cancelled() => return,
                        marker = read_activation(
                            &store,
                            #[cfg(test)] child,
                            #[cfg(test)] &receipt_gates,
                        ) => marker,
                    };
                    if let Ok(marker) = marker {
                        settle_after_activation(
                            &store,
                            &bus,
                            settlement,
                            ack,
                            &shutdown,
                            marker,
                            #[cfg(test)]
                            receipt_gates,
                        )
                        .await;
                        return;
                    }
                    delay = (delay * 2).min(RECEIPT_RETRY_MAX);
                }
            });
        }
    }
}

enum SettlementMode {
    Legacy,
    Owned,
}

async fn read_activation(
    store: &Store,
    #[cfg(test)] child: SessionId,
    #[cfg(test)] receipt_gates: &ReceiptGates,
) -> Result<SettlementMode, StoreError> {
    #[cfg(test)]
    if receipt_gates.fail_activation.take(child) || receipt_gates.fail_second_activation.take(child)
    {
        return Err(StoreError::ReadTask("test activation read failure".into()));
    }
    #[cfg(test)]
    receipt_gates.activation_read_retry.pause(child).await;
    let marker = tokio::time::timeout(WRITE_BUDGET, store.read(activation))
        .await
        .map_err(|_| StoreError::ReadTask("delivery activation read timed out".into()))??;
    match marker {
        Activation::Inactive => Ok(SettlementMode::Legacy),
        Activation::Active(_) => Ok(SettlementMode::Owned),
        Activation::Importing(_) => Err(StoreError::ReadTask("delivery activation pending".into())),
    }
}

async fn settle_after_activation(
    store: &Store,
    bus: &EventBus,
    settlement: Settlement,
    ack: SettlementReply,
    shutdown: &CancellationToken,
    mode: SettlementMode,
    #[cfg(test)] receipt_gates: std::sync::Arc<ReceiptGates>,
) {
    let Settlement {
        operation,
        record,
        next,
        proof,
    } = settlement;
    let generation = GenerationId::from(&record);
    let report = !record.notified;
    match mode {
        SettlementMode::Legacy => {
            if write_projection(store, bus, next.unwrap_or(record)).await {
                ack.send(SettlementCommit::Committed { report });
            }
        }
        SettlementMode::Owned => {
            ack.mark_activation_checked();
            let verdict = match proof {
                Some(SettlementProof::Turn(proof)) => {
                    commit_owned(store, operation, &record, proof, report).await
                }
                Some(SettlementProof::Unused(owner)) => {
                    commit_unused(store, operation, &record, owner, report).await
                }
                Some(SettlementProof::UnusedCandidate(reservation)) => {
                    commit_candidate(store, operation, &record, reservation, report).await
                }
                None => commit_broker_settlement(store, operation, record.clone(), report).await,
            };
            #[cfg(test)]
            let verdict = if receipt_gates.defer_verdict.take(generation.child) {
                assert!(matches!(verdict, SettlementCommit::Committed { .. }));
                SettlementCommit::Unresolved
            } else {
                verdict
            };
            if verdict == SettlementCommit::ClosedBeforeAdmission {
                bus.publish(EventBody::DelegationUpserted(record));
                ack.send(verdict);
            } else if matches!(verdict, SettlementCommit::Committed { .. }) {
                ack.send(verdict);
                #[cfg(test)]
                receipt_gates
                    .before_projection
                    .pause(generation.child)
                    .await;
                project_settlement(store, bus, shutdown, operation, generation).await;
                if let Some(next) = next {
                    write_projection(store, bus, next).await;
                }
            } else if matches!(
                verdict,
                SettlementCommit::Refused | SettlementCommit::OwnTurn
            ) && proof.and_then(SettlementProof::waiting).is_some()
            {
                ack.send(verdict);
            } else {
                tracing::error!(
                    ?generation,
                    ?verdict,
                    "delegation settlement did not commit"
                );
                if verdict == SettlementCommit::Unresolved {
                    tokio::spawn(recover_receipt(
                        store.clone(),
                        bus.clone(),
                        shutdown.clone(),
                        Settlement {
                            operation,
                            record,
                            next,
                            proof,
                        },
                        ack,
                        #[cfg(test)]
                        receipt_gates,
                    ));
                } else {
                    ack.send(verdict);
                }
            }
        }
    }
}

fn owned_settlement(
    operation: Uuid,
    record: &Delegation,
    proof: OwnedEnd,
    report: bool,
) -> EndOwner {
    EndOwner {
        operation,
        session: record.child,
        owner: proof.key,
        turn: proof.turn,
        evidence: proof.evidence,
        disposition: EndDisposition::Settle {
            record: Box::new(record.clone()),
            report,
        },
    }
}

async fn write_owned_end(
    store: &Store,
    end: &EndOwner,
) -> Result<Result<(), StoreError>, tokio::time::error::Elapsed> {
    let write = WriteCmd::BrokerDelivery(Box::new(Write::EndOwner(Box::new(end.clone()))));
    tokio::time::timeout(WRITE_BUDGET, store.write(write))
        .await
        .map(|result| result.map(|_| ()))
}

#[cfg(test)]
pub(super) static BEFORE_UNUSED_END: std::sync::LazyLock<crate::test_gate::Gate> =
    std::sync::LazyLock::new(crate::test_gate::Gate::default);

async fn write_unused_end(
    store: &Store,
    operation: Uuid,
    record: &Delegation,
    owner: InputOwner,
    report: bool,
) -> Result<Result<(), StoreError>, tokio::time::error::Elapsed> {
    #[cfg(test)]
    BEFORE_UNUSED_END.pause(record.child).await;
    let write = WriteCmd::BrokerDelivery(Box::new(Write::SettleUnused {
        operation,
        record: record.clone(),
        owner,
        report,
        restart: false,
    }));
    tokio::time::timeout(WRITE_BUDGET, store.write(write))
        .await
        .map(|result| result.map(|_| ()))
}

async fn commit_unused(
    store: &Store,
    operation: Uuid,
    record: &Delegation,
    mut owner: InputOwner,
    report: bool,
) -> SettlementCommit {
    let child = record.child;
    for _ in 0..8 {
        let write = write_unused_end(store, operation, record, owner, report).await;
        if !matches!(write, Ok(Err(StoreError::Refused(_)))) {
            return committed_receipt(store, operation, record).await;
        }
        // A reopen can change the owner after it was read. Without a change the refusal is final.
        let read = store.read(move |conn| owner_snapshot(conn, child));
        let Ok(Ok(current)) = tokio::time::timeout(WRITE_BUDGET, read).await else {
            return SettlementCommit::Unresolved;
        };
        match current.map(|current| current.key) {
            Some(key) if key != owner && key.reservation == owner.reservation => owner = key,
            _ => return SettlementCommit::Refused,
        }
    }
    tracing::error!(session = %child, "the owner changed before each try to write its end");
    SettlementCommit::Refused
}

async fn commit_candidate(
    store: &Store,
    operation: Uuid,
    record: &Delegation,
    reservation: ReservationId,
    report: bool,
) -> SettlementCommit {
    let child = record.child;
    let read = store.read(move |conn| owner_snapshot(conn, child));
    let Ok(Ok(current)) = tokio::time::timeout(WRITE_BUDGET, read).await else {
        return SettlementCommit::Unresolved;
    };
    let Some(owner) = current
        .map(|current| current.key)
        .filter(|key| key.reservation.is_some())
    else {
        return commit_broker_settlement(store, operation, record.clone(), report).await;
    };
    if owner.reservation != Some(reservation)
        || owner.parent != Some(record.parent)
        || owner.generation != Some(record.generation)
    {
        return SettlementCommit::Refused;
    }
    commit_unused(store, operation, record, owner, report).await
}

fn refusal(record: &Delegation, reason: &str) -> SettlementCommit {
    if record.status == DelegationStatus::Completed && reason == "provider_turn_busy" {
        SettlementCommit::OwnTurn
    } else {
        SettlementCommit::Refused
    }
}

async fn commit_owned(
    store: &Store,
    operation: Uuid,
    record: &Delegation,
    proof: OwnedEnd,
    report: bool,
) -> SettlementCommit {
    let end = owned_settlement(operation, record, proof, report);
    let mut rolled_back = true;
    for _ in 0..2 {
        match write_owned_end(store, &end).await {
            Ok(Ok(())) => {
                rolled_back = false;
                break;
            }
            Ok(Err(StoreError::Refused(reason))) => {
                if !matches!(proof.evidence, EndEvidence::Waiting(_)) {
                    tracing::warn!(session = %record.child, %reason, "exact end refused");
                }
                return refusal(record, &reason);
            }
            Ok(Err(
                StoreError::Constraint(_) | StoreError::CommitFailed(_) | StoreError::DiskFull(_),
            )) => {}
            _ => {
                rolled_back = false;
            }
        }
    }
    if rolled_back {
        let quarantine = EndOwner {
            disposition: EndDisposition::Quarantine,
            ..end
        };
        for _ in 0..2 {
            if matches!(write_owned_end(store, &quarantine).await, Ok(Ok(()))) {
                return SettlementCommit::Quarantined;
            }
        }
    }
    committed_receipt(store, operation, record).await
}

async fn committed_receipt(
    store: &Store,
    operation: Uuid,
    record: &Delegation,
) -> SettlementCommit {
    let read = store.read(move |conn| settlement_receipt(conn, operation));
    if let Ok(Ok(Some(receipt))) = tokio::time::timeout(WRITE_BUDGET, read).await {
        if receipt.record == *record {
            return SettlementCommit::Committed {
                report: receipt.report,
            };
        }
        return SettlementCommit::Refused;
    }
    SettlementCommit::Unresolved
}

async fn recover_receipt(
    store: Store,
    bus: EventBus,
    shutdown: CancellationToken,
    settlement: Settlement,
    ack: SettlementReply,
    #[cfg(test)] gates: std::sync::Arc<ReceiptGates>,
) {
    let Settlement {
        operation,
        record,
        proof,
        ..
    } = settlement;
    let generation = GenerationId::from(&record);
    let end = match proof {
        Some(SettlementProof::Turn(proof)) => Some(owned_settlement(
            operation,
            &record,
            proof,
            !record.notified,
        )),
        _ => None,
    };
    let mut delay = RECEIPT_RETRY_MIN;
    let mut barrier = false;
    let mut recorded_error = false;
    let recover = async {
        loop {
            if !barrier {
                barrier = matches!(
                    tokio::time::timeout(WRITE_BUDGET, store.flush()).await,
                    Ok(Ok(()))
                );
            }
            if barrier {
                let read = async {
                    #[cfg(test)]
                    {
                        gates.read.pause(generation.child).await;
                        if gates.fail_read.take(generation.child) {
                            return Err(fleet_store::StoreError::ReadTask(
                                "test receipt read failure".into(),
                            ));
                        }
                    }
                    store
                        .read(move |conn| {
                            let receipt = settlement_receipt(conn, operation)?;
                            let quarantined = proof.is_some()
                                && receipt.is_none()
                                && owned_quarantine_receipt(conn, operation, generation)?;
                            Ok((receipt, quarantined))
                        })
                        .await
                };
                if let Ok(Ok((receipt, quarantined))) =
                    tokio::time::timeout(WRITE_BUDGET, read).await
                {
                    if quarantined {
                        return Some(SettlementCommit::Quarantined);
                    }
                    if let Some(receipt) = receipt {
                        return Some(if receipt.record == record {
                            SettlementCommit::Committed {
                                report: receipt.report,
                            }
                        } else {
                            tracing::error!(
                                ?generation,
                                "receipt_mismatch: settlement receipt payload differs"
                            );
                            SettlementCommit::Refused
                        });
                    }
                    if let Some(end) = &end {
                        if !recorded_error {
                            let error = Write::RecordOwnedSettlementError {
                                generation,
                                owner: end.owner,
                                turn: end.turn,
                            };
                            let write = store.write(WriteCmd::BrokerDelivery(Box::new(error)));
                            recorded_error = matches!(
                                tokio::time::timeout(WRITE_BUDGET, write).await,
                                Ok(Ok(_))
                            );
                            #[cfg(test)]
                            gates
                                .owned_recovery
                                .pause_with(generation.child, operation)
                                .await;
                        }
                        if let Ok(Err(StoreError::Refused(reason))) =
                            write_owned_end(&store, end).await
                        {
                            if !matches!(end.evidence, EndEvidence::Waiting(_)) {
                                tracing::warn!(?generation, %reason, "exact end retry refused");
                            }
                            return Some(refusal(&record, &reason));
                        }
                    } else {
                        let report = !record.notified;
                        let verdict = match proof {
                            Some(SettlementProof::Unused(owner)) => {
                                commit_unused(&store, operation, &record, owner, report).await
                            }
                            Some(SettlementProof::UnusedCandidate(reservation)) => {
                                commit_candidate(&store, operation, &record, reservation, report)
                                    .await
                            }
                            _ => return None,
                        };
                        if verdict != SettlementCommit::Unresolved {
                            return Some(verdict);
                        }
                    }
                    barrier = false;
                }
            }
            if delay == RECEIPT_RETRY_MIN {
                tracing::warn!(?generation, "retrying the settlement operation receipt");
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(RECEIPT_RETRY_MAX);
        }
    };
    let verdict = tokio::select! {
        () = shutdown.cancelled() => return,
        verdict = recover => verdict,
    };
    if let Some(verdict) = verdict {
        ack.send(verdict);
        if matches!(verdict, SettlementCommit::Committed { .. }) {
            project_settlement(&store, &bus, &shutdown, operation, generation).await;
        }
    } else {
        tracing::debug!(?generation, "no_committed_receipt after the writer barrier");
    }
}

pub(super) fn project_owner_release(
    deps: &crate::kernel::Deps,
    operation: Uuid,
    generation: GenerationId,
    stop: Option<(
        Arc<super::Inner>,
        fleet_store::broker_delivery::OwnerSnapshot,
    )>,
) {
    let (store, bus, shutdown) = (deps.store.clone(), deps.bus.clone(), deps.shutdown.clone());
    tokio::spawn(async move {
        let receipt = async {
            let mut delay = RECEIPT_RETRY_MIN;
            loop {
                let read = store.read(move |conn| settlement_receipt(conn, operation));
                if let Ok(Ok(receipt)) = tokio::time::timeout(WRITE_BUDGET, read).await {
                    break receipt.filter(|entry| GenerationId::from(&entry.record) == generation);
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(RECEIPT_RETRY_MAX);
            }
        };
        let receipt = tokio::select! {
            () = shutdown.cancelled() => return,
            receipt = receipt => receipt,
        };
        if let Some(receipt) = receipt {
            if let Some((inner, owner)) = stop {
                tokio::spawn(inner.finish_wait_stop(owner, receipt));
            }
            project_settlement(&store, &bus, &shutdown, operation, generation).await;
        }
    });
}

async fn project_settlement(
    store: &Store,
    bus: &EventBus,
    shutdown: &CancellationToken,
    operation: Uuid,
    generation: GenerationId,
) {
    let project = move || {
        WriteCmd::BrokerDelivery(Box::new(Write::ProjectSettlement {
            operation,
            generation,
        }))
    };
    let writer = store.clone();
    let mut first = Box::pin(async move { writer.write(project()).await });
    let (projected, pending) = match tokio::time::timeout(WRITE_BUDGET, &mut first).await {
        Ok(Ok(outcome)) => {
            if outcome.rows == 0
                || matches!(
                    tokio::time::timeout(WRITE_BUDGET, publish_projection(store, bus, generation))
                        .await,
                    Ok(Ok(()))
                )
            {
                return;
            }
            (true, None)
        }
        Ok(Err(StoreError::Refused(reason))) => {
            tracing::debug!(?generation, %reason, "settlement projection retired");
            return;
        }
        Ok(Err(_)) => (false, None),
        Err(_) => (false, Some(first)),
    };
    tracing::warn!(?generation, %operation, "retrying the committed settlement projection");
    let (store, bus, shutdown) = (store.clone(), bus.clone(), shutdown.clone());
    tokio::spawn(async move {
        let reconcile = async {
            let mut delay = RECEIPT_RETRY_MIN;
            if !projected {
                let mut result = if let Some(pending) = pending {
                    pending.await
                } else {
                    tokio::time::sleep(delay).await;
                    store.write(project()).await
                };
                loop {
                    match result {
                        Ok(outcome) if outcome.rows == 1 => break,
                        Ok(_) | Err(StoreError::Refused(_)) => return,
                        Err(_) => {
                            tokio::time::sleep(delay).await;
                            delay = (delay * 2).min(RECEIPT_RETRY_MAX);
                            result = store.write(project()).await;
                        }
                    }
                }
            }
            while publish_projection(&store, &bus, generation).await.is_err() {
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(RECEIPT_RETRY_MAX);
            }
        };
        tokio::select! {
            () = shutdown.cancelled() => {},
            () = reconcile => {},
        }
    });
}

async fn publish_projection(
    store: &Store,
    bus: &EventBus,
    generation: GenerationId,
) -> Result<(), StoreError> {
    if let Some(current) = store
        .read(move |conn| delegations::get(conn, generation.child))
        .await?
        && GenerationId::from(&current) == generation
    {
        bus.publish(EventBody::DelegationUpserted(current));
    }
    Ok(())
}

async fn write_projection(store: &Store, bus: &EventBus, record: Delegation) -> bool {
    let child = record.child;
    match tokio::time::timeout(
        WRITE_BUDGET,
        store.write(WriteCmd::UpsertDelegation(record.clone())),
    )
    .await
    {
        Ok(Ok(_)) => {
            bus.publish(EventBody::DelegationUpserted(record));
            true
        }
        Ok(Err(error)) => {
            tracing::error!(%child, %error, "persisting delegation record failed");
            false
        }
        Err(_) => {
            tracing::error!(%child, "delegation record write deadline expired");
            false
        }
    }
}

async fn mark_notified(store: &Store, bus: &EventBus, children: Vec<SessionId>) {
    let loaded = store
        .read(move |conn| {
            children
                .into_iter()
                .map(|child| delegations::get(conn, child))
                .collect::<Result<Vec<_>, _>>()
        })
        .await;
    let recs = match loaded {
        Ok(recs) => recs,
        Err(e) => {
            tracing::error!(error = %e, "reading delegation records to mark them notified failed");
            return;
        }
    };
    let changed: Vec<Delegation> = recs
        .into_iter()
        .flatten()
        .filter(|d| !d.notified && d.status.is_terminal())
        .map(|d| Delegation {
            notified: true,
            waiting_on: None,
            updated_at: Timestamp::now(),
            ..d
        })
        .collect();
    if changed.is_empty() {
        return;
    }
    let cmd = WriteCmd::Batch(
        changed
            .iter()
            .cloned()
            .map(WriteCmd::UpsertDelegation)
            .collect(),
    );
    match store.write(cmd).await {
        Ok(_) => {
            for rec in changed {
                bus.publish(EventBody::DelegationUpserted(rec));
            }
        }
        Err(e) => tracing::error!(error = %e, "marking delegations notified failed"),
    }
}

async fn publish_accepted(store: &Store, bus: &EventBus, reports: Vec<GenerationId>) {
    let read = store.read(move |conn| {
        let mut records = Vec::new();
        for id in reports {
            if let Some(record) = delegations::get(conn, id.child)?
                && GenerationId::from(&record) == id
                && record.notified
            {
                records.push(record);
            }
        }
        Ok(records)
    });
    match tokio::time::timeout(WRITE_BUDGET, read).await {
        Ok(Ok(records)) => {
            for record in records {
                bus.publish(EventBody::DelegationUpserted(record));
            }
        }
        Ok(Err(error)) => tracing::error!(%error, "reading accepted delegation projections failed"),
        Err(_) => tracing::error!("reading accepted delegation projections expired"),
    }
}
