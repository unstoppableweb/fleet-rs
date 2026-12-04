use std::collections::HashSet;
use std::sync::Arc;

use fleet_core::model::{DelegationPhase, DelegationResult, DelegationStatus};
use fleet_core::{SessionId, Timestamp, TurnId};
use fleet_protocol::error::ErrorCode;
use fleet_protocol::request::StopScope;
use fleet_store::broker_delivery::{
    DispatchAttempt, EndDisposition, EndEvidence, EndOwner, GenerationId, GenerationState,
    LegacyReleaseEvidence, OwnerPhase, OwnerSnapshot, ProviderFence, ProviderFenceUpdate,
    ReleaseLegacyOwner, TransportProcess, Write, cutover, generation, owner_snapshot,
    recovery_charges,
};
use fleet_store::{StoreError, WriteCmd};
use uuid::Uuid;

use super::{Broker, Inner};
use crate::ctx::{Caller, RequestCtx};
use crate::error::{ServiceError, ServiceResult};

impl Inner {
    fn reconcile_recovery_release(
        self: &Arc<Self>,
        session: SessionId,
        owner: fleet_store::broker_delivery::InputOwner,
        operation: Uuid,
        report: bool,
    ) {
        let jobs = {
            let mut state = self.state.lock();
            let cap = self.limits().tree_concurrency_cap();
            if state
                .recovered_charges
                .get(&session)
                .is_some_and(|charge| charge.matches(owner))
                && let Some(charge) = state.recovered_charges.remove(&session)
            {
                if let Some(tree) = state.trees.get_mut(&charge.root) {
                    tree.running = tree.running.saturating_sub(1);
                }
                let jobs = self.pump(&mut state, charge.root, cap);
                self.publish_waits(&mut state);
                jobs
            } else {
                Vec::new()
            }
        };
        self.launch(jobs);
        if let (Some(parent), Some(generation)) = (owner.parent, owner.generation) {
            let id = GenerationId {
                parent,
                child: session,
                generation,
            };
            super::persist::project_owner_release(&self.deps, operation, id);
            if report {
                let inner = Arc::clone(self);
                tokio::spawn(async move { inner.reconcile_settlement_report(id, true).await });
            }
        }
    }

    pub(super) async fn restore_recovery_charges(&self) -> ServiceResult<()> {
        let mut after = None;
        loop {
            let page = self
                .deps
                .store
                .read(move |conn| recovery_charges(conn, after))
                .await?;
            let Some(last) = page.last() else {
                return Ok(());
            };
            after = Some(last.session);
            for charge in page {
                self.ensure_tree(charge.root)
                    .await
                    .map_err(|error| ServiceError::unavailable(error.message))?;
                let mut state = self.state.lock();
                if state
                    .recovered_charges
                    .insert(charge.session, charge)
                    .is_none()
                {
                    let tree = state.trees.entry(charge.root).or_default();
                    tree.running = tree.running.saturating_add(1);
                }
            }
        }
    }
    async fn release_recovery_owner(
        self: Arc<Self>,
        session: SessionId,
        snapshot: OwnerSnapshot,
        connection: u64,
    ) -> ServiceResult<()> {
        let store = &self.deps.store;
        let owner = snapshot.key;
        let operation = Uuid::now_v7();
        let now = Timestamp::now();
        let mut commands = Vec::with_capacity(2);
        if let Some(fence) = snapshot.provider_fence {
            commands.push(WriteCmd::BrokerDelivery(Box::new(Write::ProviderFence(
                Box::new(ProviderFence {
                    operation: Uuid::now_v7(),
                    session,
                    owner,
                    turn: TurnId::from_uuid(fence),
                    update: ProviderFenceUpdate::PersonStop { connection },
                }),
            ))));
        }
        let release = if snapshot.phase == OwnerPhase::RecoveryOnly {
            Some(Write::ReleaseLegacyOwner(Box::new(ReleaseLegacyOwner {
                operation,
                session,
                owner,
                evidence: LegacyReleaseEvidence::PersonStop { connection },
                at: now,
            })))
        } else if snapshot.has_dispatch_fence() || snapshot.phase == OwnerPhase::WaitExpiring {
            let end = person_stop_end(store, operation, session, snapshot, connection, now).await?;
            Some(Write::EndOwner(Box::new(end)))
        } else if snapshot.provider_fence.is_some() {
            None
        } else {
            return Err(ServiceError::conflict("stale_owner_unproven"));
        };
        let released = release.is_some();
        if let Some(release) = release {
            commands.push(WriteCmd::BrokerDelivery(Box::new(release)));
        }
        store
            .write(WriteCmd::Batch(commands))
            .await
            .map_err(|error| match error {
                StoreError::Refused(reason) => ServiceError::conflict(reason),
                other => other.into(),
            })?;
        if released {
            self.reconcile_recovery_release(
                session,
                owner,
                operation,
                snapshot.phase != OwnerPhase::RecoveryOnly,
            );
            if owner.generation.is_none()
                && let Some(turn) = snapshot.turn
            {
                let _ = self.events.send(super::HookEvent::UnchargedReleased {
                    session,
                    turn: turn.turn,
                    wake: false,
                });
            }
        }
        if snapshot.provider_fence.is_some() {
            self.arm_notice(session);
        }
        Ok(())
    }
}

async fn person_stop_end(
    store: &fleet_store::Store,
    operation: Uuid,
    session: SessionId,
    snapshot: OwnerSnapshot,
    connection: u64,
    now: Timestamp,
) -> ServiceResult<EndOwner> {
    let owner = snapshot.key;
    let Some(turn) = snapshot.turn else {
        return Err(ServiceError::conflict("stale_owner_unproven"));
    };
    let evidence = match (snapshot.phase, snapshot.wait, snapshot.dispatch_attempt) {
        (OwnerPhase::WaitExpiring, Some(wait), None) => {
            EndEvidence::PersonStopWaiting { connection, wait }
        }
        (_, _, Some(1)) => EndEvidence::PersonStop {
            connection,
            attempt: DispatchAttempt::First,
        },
        (_, _, Some(2)) => EndEvidence::PersonStop {
            connection,
            attempt: DispatchAttempt::Retry,
        },
        _ => return Err(ServiceError::conflict("stale_owner_unproven")),
    };
    if !snapshot.slot_held && owner.generation.is_none() {
        return Ok(EndOwner {
            operation,
            session,
            owner,
            turn,
            evidence,
            disposition: EndDisposition::Idle,
        });
    }
    let (Some(parent), Some(number)) = (owner.parent, owner.generation) else {
        return Err(ServiceError::conflict("stale_owner_unproven"));
    };
    let id = GenerationId {
        parent,
        child: session,
        generation: number,
    };
    let mut record = store
        .read(move |conn| generation(conn, id))
        .await?
        .filter(|item| item.state == GenerationState::Active)
        .ok_or_else(|| ServiceError::conflict("reservation_stale"))?
        .record;
    record.status = DelegationStatus::Stopped;
    record.phase = DelegationPhase::Idle;
    record.reason = Some("stale_owner_released".into());
    record.waiting_on = None;
    record.notified = false;
    record.updated_at = now;
    record.push_result(DelegationResult {
        generation: number,
        status: record.status,
        item: None,
        excerpt: String::new(),
        reason: record.reason.clone(),
        finished_at: now,
    });
    Ok(EndOwner {
        operation,
        session,
        owner,
        turn,
        evidence,
        disposition: EndDisposition::Settle {
            record: Box::new(record),
            report: true,
        },
    })
}

impl Broker {
    async fn apply_fence_wait(
        &self,
        clear: ProviderFence,
        owner: OwnerSnapshot,
    ) -> ServiceResult<()> {
        match self
            .inner
            .deps
            .store
            .write(WriteCmd::BrokerDelivery(Box::new(Write::ProviderFence(
                Box::new(clear),
            ))))
            .await
        {
            Ok(_) => {
                self.inner
                    .reconcile_cleared_wait(clear.session, owner)
                    .await?;
                let mut state = self.inner.state.lock();
                state.hold_startup_wake(clear.session);
                self.inner.arm_notice_locked(&mut state, clear.session);
            }
            Err(StoreError::Refused(reason))
                if matches!(
                    reason.as_str(),
                    "provider_cessation_mismatch"
                        | "turn_owner_mismatch"
                        | "reservation_stale"
                        | "reopen_revision_changed"
                        | "receiver_deleted"
                ) => {}
            Err(error) => return Err(error.into()),
        }
        self.inner
            .state
            .lock()
            .pending_fence_waits
            .remove(&clear.operation);
        Ok(())
    }

    pub(crate) async fn reconcile_process_recovery(
        &self,
        gone: HashSet<TransportProcess>,
    ) -> ServiceResult<()> {
        if self.inner.delivery.get().is_none() {
            return Ok(());
        }
        let pending: Vec<_> = self
            .inner
            .state
            .lock()
            .pending_fence_waits
            .values()
            .copied()
            .collect();
        for (clear, owner) in pending {
            self.apply_fence_wait(clear, owner).await?;
        }
        if gone.is_empty() {
            return Ok(());
        }
        let gone = Arc::new(gone);
        let store = &self.inner.deps.store;
        let mut after = None;
        loop {
            let page = store
                .read(move |conn| cutover::process_recovery_page(conn, after))
                .await?;
            let Some(last) = page.last() else {
                return Ok(());
            };
            after = Some(*last);
            for session in page {
                loop {
                    let gone = Arc::clone(&gone);
                    let candidate = store
                        .read(move |conn| {
                            let snapshot = conn.unchecked_transaction()?;
                            let write = cutover::process_recovery_write(
                                &snapshot,
                                session,
                                &gone,
                                Timestamp::now(),
                            )?;
                            let cleared_wait = if matches!(write, Some(Write::ProviderFence(_))) {
                                owner_snapshot(&snapshot, session)?
                                    .filter(|owner| owner.phase == OwnerPhase::Waiting)
                                    .map(|owner| OwnerSnapshot {
                                        provider_fence: None,
                                        ..owner
                                    })
                            } else {
                                None
                            };
                            Ok(write.map(|write| (write, cleared_wait)))
                        })
                        .await?;
                    let Some((write, cleared_wait)) = candidate else {
                        break;
                    };
                    if let (Write::ProviderFence(clear), Some(owner)) = (&write, cleared_wait) {
                        self.inner
                            .state
                            .lock()
                            .pending_fence_waits
                            .insert(clear.operation, (**clear, owner));
                        self.apply_fence_wait(**clear, owner).await?;
                        continue;
                    }
                    store
                        .write(WriteCmd::BrokerDelivery(Box::new(write.clone())))
                        .await?;
                    match write {
                        Write::EndOwner(end) => match end.disposition {
                            EndDisposition::Settle { report, .. } => {
                                if report && let Some(parent) = end.owner.parent {
                                    self.inner.state.lock().hold_startup_wake(parent);
                                }
                                self.inner.reconcile_recovery_release(
                                    session,
                                    end.owner,
                                    end.operation,
                                    report,
                                );
                            }
                            EndDisposition::Idle => {
                                let _ =
                                    self.inner.events.send(super::HookEvent::UnchargedReleased {
                                        session,
                                        turn: end.turn.turn,
                                        wake: true,
                                    });
                            }
                            _ => {}
                        },
                        Write::ProviderFence(_) => {
                            let mut state = self.inner.state.lock();
                            state.hold_startup_wake(session);
                            self.inner.arm_notice_locked(&mut state, session);
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    pub(crate) async fn stop_session_request(
        &self,
        ctx: &RequestCtx,
        session: SessionId,
        scope: StopScope,
    ) -> ServiceResult<()> {
        let recovered = self
            .inner
            .state
            .lock()
            .recovered_charges
            .get(&session)
            .copied();
        let stale = if self.inner.delivery.get().is_some() {
            self.inner
                .deps
                .store
                .read(move |conn| owner_snapshot(conn, session))
                .await?
                .filter(|snapshot| {
                    snapshot.phase == OwnerPhase::RecoveryOnly
                        || (!self.inner.sessions.is_live(session)
                            && (snapshot.has_execution_fence()
                                || recovered.is_some_and(|charge| {
                                    charge.matches(snapshot.key) && snapshot.slot_held
                                })))
                })
        } else {
            None
        };
        if stale.is_some() && !matches!(ctx.caller, Caller::Person) {
            return Err(ServiceError::new(
                ErrorCode::Unauthorized,
                "only a person can release a stale turn owner",
            ));
        }
        self.inner
            .sessions
            .close_from_request(ctx, session, scope, fleet_harness::CloseMode::Stop)
            .await?;
        let Some(owner) = stale else { return Ok(()) };
        self.tasks
            .spawn(Arc::clone(&self.inner).release_recovery_owner(session, owner, ctx.conn))
            .await
            .map_err(|_| ServiceError::unavailable("legacy release task did not finish"))?
    }
}
