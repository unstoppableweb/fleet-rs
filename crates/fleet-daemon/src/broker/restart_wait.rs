use std::sync::Arc;
use std::time::Duration;

use fleet_core::model::{
    Delegation, DelegationPhase, DelegationResult, DelegationStatus, SessionState,
};
use fleet_core::{SessionId, Timestamp};
use fleet_protocol::event::EventBody;
use fleet_store::broker_delivery::{
    EndDisposition, EndEvidence, EndOwner, GenerationId, GenerationState, OwnerPhase,
    OwnerSnapshot, Write, active, cutover, generation, owner_snapshot,
};
use fleet_store::{StoreError, WriteCmd};
use uuid::Uuid;

use super::Inner;
use super::state::{Run, TurnStamp};
use crate::error::{ServiceError, ServiceResult};
use crate::sessions::OwnedEnd;

impl Inner {
    pub(super) async fn reconcile_cleared_wait(
        self: &Arc<Self>,
        child: SessionId,
        owner: OwnerSnapshot,
    ) -> ServiceResult<()> {
        let (Some(parent), Some(number)) = (owner.key.parent, owner.key.generation) else {
            return Ok(());
        };
        let id = GenerationId {
            parent,
            child,
            generation: number,
        };
        let record = self
            .deps
            .store
            .read(move |conn| {
                if cutover::disposition(conn, id)? == Some(cutover::Disposition::StorageError) {
                    return Ok(None);
                }
                Ok(generation(conn, id)?
                    .filter(|row| row.state == GenerationState::Active)
                    .map(|row| row.record))
            })
            .await?;
        if let Some(record) = record {
            self.reconcile_restart_wait(record, owner).await?;
        }
        Ok(())
    }

    pub(super) async fn reconcile_restart_waits(self: &Arc<Self>) -> ServiceResult<()> {
        tokio::time::timeout(Duration::from_secs(30), async {
            let mut after = None;
            loop {
                let (last, waits) = self
                    .deps
                    .store
                    .read(move |conn| {
                        let page = active(conn, None, after, 128)?;
                        let last = page.last().map(|row| GenerationId::from(&row.record));
                        let mut waits = Vec::new();
                        for row in page {
                            let id = GenerationId::from(&row.record);
                            if let Some(owner) = owner_snapshot(conn, id.child)?
                                && owner.phase == OwnerPhase::Waiting
                                && owner.key.parent == Some(id.parent)
                                && owner.key.generation == Some(id.generation)
                            {
                                waits.push((row.record, owner));
                            }
                        }
                        Ok((last, waits))
                    })
                    .await?;
                let Some(last) = last else { return Ok(()) };
                after = Some(last);
                for (record, owner) in waits {
                    self.reconcile_restart_wait(record, owner).await?;
                }
            }
        })
        .await
        .map_err(|_| {
            ServiceError::unavailable("recovering delegation waits reached its deadline")
        })?
    }

    async fn reconcile_restart_wait(
        self: &Arc<Self>,
        mut record: Delegation,
        owner: OwnerSnapshot,
    ) -> ServiceResult<()> {
        let id = GenerationId::from(&record);
        let (Some(turn), Some(wait)) = (owner.turn, owner.wait) else {
            return Ok(());
        };
        if owner.phase != OwnerPhase::Waiting
            || owner.slot_held
            || owner.reopening
            || owner.dispatch_attempt.is_some()
            || owner.provider_fence.is_some()
        {
            return Ok(());
        }
        {
            let state = self.state.lock();
            if state.runs.contains_key(&id.child) || state.recovered_charges.contains_key(&id.child)
            {
                return Ok(());
            }
        }
        self.ensure_tree(record.root)
            .await
            .map_err(|error| ServiceError::unavailable(error.message))?;
        let row = self
            .deps
            .store
            .read(move |conn| {
                if owner_snapshot(conn, id.child)? == Some(owner)
                    && owner_snapshot(conn, id.parent)?.is_some_and(|parent| {
                        Some(parent.key.incarnation) == owner.key.parent_incarnation
                    })
                {
                    fleet_store::sessions::get(conn, id.child)
                } else {
                    Ok(None)
                }
            })
            .await?;
        let Some(row) = row
            .filter(|row| !row.hidden && row.parent == Some(id.parent) && row.root == record.root)
        else {
            return Ok(());
        };
        let proof = OwnedEnd {
            key: owner.key,
            turn,
            evidence: EndEvidence::Waiting(wait),
        };
        // Settles the exact wait of a terminal receiver that cannot resume.
        let live = self.sessions.is_live(id.child);
        let resumable = self.sessions.restart_resumable(&row);
        if !live
            && matches!(
                row.state,
                SessionState::Stopped | SessionState::Failed { .. }
            )
            && resumable == Some(false)
            && row.interrupted.is_none()
            && row.handoff.is_none()
        {
            return self.settle_restart_wait(record, proof).await;
        }
        let can_open = row.state == SessionState::Parked
            && (resumable == Some(true)
                || row
                    .handoff
                    .as_ref()
                    .is_some_and(|handoff| handoff.due.is_some() || handoff.applying.is_some()));
        if !(live || can_open) {
            return Ok(());
        }
        {
            let mut state = self.state.lock();
            if state.runs.contains_key(&id.child) {
                return Ok(());
            }
            record.phase = DelegationPhase::Idle;
            record.status = DelegationStatus::Running;
            record.waiting_on = None;
            let mut run = Run::new(record.clone());
            let stamp = TurnStamp {
                life: run.turn_life,
                generation: id.generation,
                turn: turn.turn,
                reservation: owner.key.reservation,
            };
            run.turn = Some(stamp);
            run.wait_completion = Some((stamp, None));
            run.owned_wait = Some(proof);
            state.runs.insert(id.child, run);
            state.hold_startup_wake(id.child);
            state.add_kid(id.parent);
            state.settlement_epoch += 1;
            self.deps.bus.publish(EventBody::DelegationUpserted(record));
        }
        self.repin(id.parent);
        self.repin(id.child);
        self.seed_cutover_parent(id.child).await?;
        Ok(())
    }

    async fn settle_restart_wait(
        self: &Arc<Self>,
        mut record: Delegation,
        proof: OwnedEnd,
    ) -> ServiceResult<()> {
        let id = GenerationId::from(&record);
        record.status = DelegationStatus::Stopped;
        record.phase = DelegationPhase::Idle;
        record.waiting_on = None;
        record.updated_at = Timestamp::now();
        record.notified = false;
        record.reason = Some("daemon_restarted".into());
        record.push_result(DelegationResult {
            generation: id.generation,
            status: record.status,
            item: None,
            excerpt: String::new(),
            reason: record.reason.clone(),
            finished_at: record.updated_at,
        });
        let operation = Uuid::now_v7();
        let end = EndOwner {
            operation,
            session: id.child,
            owner: proof.key,
            turn: proof.turn,
            evidence: proof.evidence,
            disposition: EndDisposition::Settle {
                record: Box::new(record),
                report: true,
            },
        };
        let result = self
            .deps
            .store
            .write(WriteCmd::BrokerDelivery(Box::new(Write::EndOwner(
                Box::new(end),
            ))))
            .await;
        match result {
            Err(StoreError::Refused(reason))
                if matches!(
                    reason.as_str(),
                    "turn_owner_mismatch"
                        | "reservation_stale"
                        | "reopen_revision_changed"
                        | "end_unconfirmed"
                        | "receiver_deleted"
                ) =>
            {
                return Ok(());
            }
            other => {
                other?;
            }
        }
        self.deps
            .store
            .write(WriteCmd::BrokerDelivery(Box::new(
                Write::ProjectSettlement {
                    operation,
                    generation: id,
                },
            )))
            .await?;
        super::persist::publish_projection(&self.deps.store, &self.deps.bus, id).await?;
        self.state.lock().hold_startup_wake(id.parent);
        self.reconcile_settlement_report(id, true).await;
        Ok(())
    }
}
