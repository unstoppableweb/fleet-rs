//! Subscription forwarding: one task per subscription moves bus deliveries
//! into the connection's bounded outbound queue.
//!
//! # Backpressure
//!
//! The forwarder `await`s on a full queue instead of buffering. While it
//! waits it does not poll the bus subscription, so the subscriber's bus lane
//! fills up and the bus marks it lagged (`Delivery::Lagged`), which ends the
//! subscription with `SnapshotRequired` instead of growing memory.
//!
//! # Delta rate limit
//!
//! After sending a delta batch the forwarder sleeps for
//! `ServerOptions::delta_interval` (~16 ms, ≤ 60 batches/s). Deltas keep
//! coalescing inside the bus meanwhile; the cost is that a durable event
//! queued behind a delta batch can wait up to one interval.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fleet_core::event::ApprovalShapes;
use fleet_protocol::{
    Cursor, DeltaBatch, DeltaEntry, EventBody, ServerMessage, SnapshotReason, SubscriptionId,
};
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::Metrics;
use super::writer::Outbound;
use crate::bus::{Delivery, Subscription};

/// The live subscriptions of one connection (for `Unsubscribe` and cleanup).
#[derive(Debug, Default)]
pub(super) struct SubTable {
    live: Mutex<HashMap<SubscriptionId, CancellationToken>>,
}

impl SubTable {
    pub(super) fn len(&self) -> usize {
        self.live.lock().len()
    }

    /// Cancels `id`; returns whether it was still live.
    pub(super) fn cancel(&self, id: SubscriptionId) -> bool {
        match self.live.lock().remove(&id) {
            Some(token) => {
                token.cancel();
                true
            }
            None => false,
        }
    }
}

/// Registration of a live subscription; removes itself and updates the
/// daemon-wide count when dropped (when the forwarder ends, for any reason).
#[derive(Debug)]
pub(super) struct SubSlot {
    id: SubscriptionId,
    table: Arc<SubTable>,
    metrics: Arc<Metrics>,
}

impl SubSlot {
    pub(super) fn register(
        id: SubscriptionId,
        cancel: CancellationToken,
        table: &Arc<SubTable>,
        metrics: &Arc<Metrics>,
    ) -> Self {
        table.live.lock().insert(id, cancel);
        metrics.subscriptions.fetch_add(1, Ordering::Relaxed);
        Self {
            id,
            table: Arc::clone(table),
            metrics: Arc::clone(metrics),
        }
    }
}

impl Drop for SubSlot {
    fn drop(&mut self) {
        self.table.live.lock().remove(&self.id);
        self.metrics.subscriptions.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Everything a forwarder task needs.
#[derive(Debug)]
pub(super) struct Forwarder {
    pub(super) id: SubscriptionId,
    pub(super) sub: Subscription,
    pub(super) out: mpsc::Sender<Outbound>,
    pub(super) cancel: CancellationToken,
    pub(super) _slot: SubSlot,
    pub(super) delta_interval: Duration,
    /// The newer shapes the client understands; what it does not is
    /// downgraded here (`EventBody::downgraded_for`,
    /// `EventBody::downgraded_for_turn_outcomes`).
    pub(super) understands: Understands,
}

/// The optional shapes a client listed in `Hello::features`; each one it did
/// not list is downgraded on the way out (events, snapshots, responses).
#[derive(Debug, Clone, Copy)]
pub(super) struct Understands {
    pub(super) panel_changes: bool,
    /// The approval shapes it decodes (`feature::APPROVAL_QUESTIONS`,
    /// `feature::APPROVAL_PLAN`).
    pub(super) shapes: ApprovalShapes,
    pub(super) queued_turn_replies: bool,
    pub(super) replayed_turn_replies: bool,
    pub(super) held_turn_replies: bool,
    pub(super) compact_thread_reply: bool,
    /// Turn-end and notice transcript rows (`feature::TURN_OUTCOMES`).
    pub(super) turn_outcomes: bool,
    /// Timestamped lifecycle transcript entries.
    pub(super) lifecycle: bool,
    /// The `worktree_pull_request` event (`feature::WORKTREE_PULL_REQUEST`);
    /// a connection without it is not sent the event at all.
    pub(super) pull_requests: bool,
    /// The `scheduled_send_upserted` event (`feature::SCHEDULED_SENDS`); a
    /// connection without it is not sent the event at all.
    pub(super) scheduled_sends: bool,
    /// Group event variants require explicit client support.
    pub(super) worktree_groups: bool,
    /// Endpoint listings can contain APIs newer than the original client enum.
    pub(super) endpoint_api_extensions: bool,
}

async fn send(out: &mpsc::Sender<Outbound>, cancel: &CancellationToken, msg: Outbound) -> bool {
    tokio::select! {
        biased;
        () = cancel.cancelled() => false,
        sent = out.send(msg) => sent.is_ok(),
    }
}

impl Forwarder {
    /// Runs until cancelled, the connection's queue closes, the bus closes
    /// the subscription, or the subscriber lags.
    pub(super) async fn run(mut self) {
        let mut last = self.sub.head();
        loop {
            let delivery = tokio::select! {
                biased;
                () = self.cancel.cancelled() => break,
                delivery = self.sub.next() => delivery,
            };
            let Some(delivery) = delivery else { break };
            match delivery {
                Delivery::Event(journaled) => {
                    last = journaled.cursor;
                    if (!self.understands.panel_changes
                        && matches!(*journaled.body, EventBody::SessionPanelChanged { .. }))
                        || (!self.understands.pull_requests
                            && matches!(*journaled.body, EventBody::WorktreePullRequest { .. }))
                        || (!self.understands.scheduled_sends
                            && matches!(*journaled.body, EventBody::ScheduledSendUpserted(_)))
                        || (!self.understands.worktree_groups
                            && matches!(
                                *journaled.body,
                                EventBody::WorktreeGroupUpserted(_)
                                    | EventBody::WorktreeGroupRemoved { .. }
                            ))
                    {
                        continue;
                    }
                    let older = (!self.understands.shapes.all())
                        .then(|| journaled.body.downgraded_for(self.understands.shapes))
                        .flatten();
                    let body = older.map_or(journaled.body, Arc::new);
                    let older = (!self.understands.turn_outcomes)
                        .then(|| body.downgraded_for_turn_outcomes())
                        .flatten();
                    let body = older.map_or(body, Arc::new);
                    let older = (!self.understands.lifecycle)
                        .then(|| body.downgraded_for_lifecycle())
                        .flatten();
                    let body = older.map_or(body, Arc::new);
                    let msg = Outbound::Event {
                        sub: self.id,
                        cursor: journaled.cursor,
                        body,
                    };
                    if !send(&self.out, &self.cancel, msg).await {
                        break;
                    }
                }
                Delivery::Deltas { after, items } => {
                    let batch = DeltaBatch {
                        sub: self.id,
                        after,
                        items: items
                            .into_iter()
                            .map(|p| DeltaEntry {
                                session: p.session,
                                project: p.project,
                                item: p.item,
                                delta: p.delta,
                            })
                            .collect(),
                    };
                    let msg = Outbound::Message(Box::new(ServerMessage::Deltas(batch)));
                    if !send(&self.out, &self.cancel, msg).await {
                        break;
                    }
                    tokio::select! {
                        biased;
                        () = self.cancel.cancelled() => break,
                        () = tokio::time::sleep(self.delta_interval) => {}
                    }
                }
                Delivery::Lagged => {
                    tracing::warn!(sub = self.id.0, "subscriber lagged; requiring snapshot");
                    snapshot_required(
                        &self.out,
                        &self.cancel,
                        self.id,
                        last,
                        SnapshotReason::Lagged,
                    )
                    .await;
                    break;
                }
            }
        }
        // `self.slot` drops here: deregisters and decrements the gauge.
    }
}

/// Queues a `SnapshotRequired` event for `sub` at `cursor`.
pub(super) async fn snapshot_required(
    out: &mpsc::Sender<Outbound>,
    cancel: &CancellationToken,
    sub: SubscriptionId,
    cursor: Cursor,
    reason: SnapshotReason,
) -> bool {
    let msg = Outbound::Event {
        sub,
        cursor,
        body: Arc::new(EventBody::SnapshotRequired { reason }),
    };
    send(out, cancel, msg).await
}
