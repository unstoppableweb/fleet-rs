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
        #[cfg(test)]
        let fail_read = self.gates.restored_generation_read.take(child);
        let record = self
            .deps
            .store
            .read(move |conn| {
                #[cfg(test)]
                if fail_read {
                    return Err(StoreError::ReadTask("test generation read".into()));
                }
                let snapshot = conn.unchecked_transaction()?;
                if owner_snapshot(&snapshot, child)? != Some(owner)
                    || cutover::disposition(&snapshot, id)?
                        == Some(cutover::Disposition::StorageError)
                {
                    return Ok(None);
                }
                Ok(generation(&snapshot, id)?
                    .filter(|row| row.state == GenerationState::Active)
                    .map(|row| row.record))
            })
            .await?;
        if let Some(record) = record {
            let installed = self
                .state
                .lock()
                .runs
                .get(&child)
                .and_then(|run| run.owned_wait)
                .is_some_and(|proof| {
                    proof.key == owner.key
                        && Some(proof.turn) == owner.turn
                        && owner
                            .wait
                            .is_some_and(|wait| proof.evidence == EndEvidence::Waiting(wait))
                });
            if installed {
                self.seed_cutover_parent(child).await?;
            } else {
                self.reconcile_restart_wait(record, owner).await?;
            }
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
        #[cfg(test)]
        self.gates.restart_wait_read.pause(id.child).await;
        let cold = self.sessions.claim_cold_wait(id.child)?;
        let writer = self.sessions.writer_life(id.child);
        let row = self
            .deps
            .store
            .read(move |conn| {
                let snapshot = conn.unchecked_transaction()?;
                if owner_snapshot(&snapshot, id.child)? == Some(owner)
                    && owner_snapshot(&snapshot, id.parent)?.is_some_and(|parent| {
                        Some(parent.key.incarnation) == owner.key.parent_incarnation
                    })
                {
                    fleet_store::sessions::get(&snapshot, id.child)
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
        let live = cold.is_none();
        let resumable = self.sessions.restart_resumable(&row);
        if !live
            && (row.state == SessionState::Stopped
                || (matches!(row.state, SessionState::Failed { .. })
                    && !resumable
                    && row.interrupted.is_none()
                    && row.handoff.is_none()))
        {
            let stopped = {
                let state = self.state.lock();
                if state.runs.contains_key(&id.child)
                    || state.recovered_charges.contains_key(&id.child)
                {
                    return Ok(());
                }
                state
                    .ends
                    .get(&id.child)
                    .filter(|end| end.proof.is_none_or(|owned| owned == proof))
                    .cloned()
            };
            return self.settle_restart_wait(record, proof, stopped, cold).await;
        }
        let can_open = row.state == SessionState::Parked
            && (resumable
                || row
                    .handoff
                    .as_ref()
                    .is_some_and(|handoff| handoff.due.is_some() || handoff.applying.is_some()));
        if !(live || can_open) {
            return Ok(());
        }
        {
            let mut state = self.state.lock();
            if live
                && (writer.is_none()
                    || self.sessions.writer_life(id.child) != writer
                    || self.sessions.activity(id.child) == crate::sessions::Activity::Settling
                    || state.ends.contains_key(&id.child))
            {
                return Err(ServiceError::unavailable("the receiver is changing"));
            }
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
        drop(cold);
        self.repin(id.parent);
        self.repin(id.child);
        self.seed_cutover_parent(id.child).await?;
        Ok(())
    }

    async fn settle_restart_wait(
        self: &Arc<Self>,
        mut record: Delegation,
        proof: OwnedEnd,
        stopped: Option<super::state::Ended>,
        claim: impl Send,
    ) -> ServiceResult<()> {
        let id = GenerationId::from(&record);
        record.status = stopped
            .as_ref()
            .map_or(DelegationStatus::Stopped, |end| end.status);
        record.phase = DelegationPhase::Idle;
        record.waiting_on = None;
        record.updated_at = Timestamp::now();
        let report = stopped.as_ref().is_none_or(|end| {
            !end.silent || {
                let state = self.state.lock();
                end.reason != "ancestor_stopped"
                    && state.kids_of(id.parent) == 0
                    && state
                        .runs
                        .get(&id.parent)
                        .is_some_and(|run| run.rec.phase == DelegationPhase::Idle && !run.settling)
            }
        });
        record.notified = !report;
        record.reason = Some(stopped.map_or_else(|| "daemon_restarted".into(), |end| end.reason));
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
                report,
            },
        };
        let result = self
            .deps
            .store
            .write(WriteCmd::BrokerDelivery(Box::new(Write::EndOwner(
                Box::new(end),
            ))))
            .await;
        drop(claim);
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
        self.state.lock().hold_startup_wake(id.parent);
        super::persist::project_owner_release(&self.deps, operation, id);
        self.reconcile_settlement_report(id, report).await;
        Ok(())
    }
}
