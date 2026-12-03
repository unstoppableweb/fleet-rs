//! Event subscriptions.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll};

use fleet_protocol::{
    Cursor, DeltaBatch, EventEnvelope, RequestBody, SnapshotReason, SubscriptionFilter,
    SubscriptionId,
};
use futures::Stream;
use tokio::sync::mpsc;

use crate::client::Client;
use crate::conn::{Raw, SubState};
use crate::error::{ClientError, Result};

/// One thing a subscription delivers.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(tag = "item", content = "data", rename_all = "snake_case")]
#[allow(
    clippy::large_enum_variant,
    reason = "events are the common case; boxing would cost an allocation per event"
)]
pub enum SubscriptionItem {
    /// A durable event, with its journal cursor.
    Event(EventEnvelope),
    /// A batch of lossy streaming deltas (not journaled; `after` ties it to
    /// the journal). Only delivered when the filter has `include_deltas`.
    Deltas(DeltaBatch),
    /// The consumer's view may be missing events and it must re-list
    /// (sessions, worktrees, ...) to recover.
    ///
    /// Reasons: the resume cursor expired or the daemon restarted
    /// (`CursorExpired`, `EpochChanged`; the subscription continues live from
    /// the journal head), or events were lost (`Lagged`: the consumer fell
    /// behind, the daemon dropped the subscription, or an event could not be
    /// decoded). After `Lagged` a plain [`Subscription`] ends; a
    /// [`ResumableSubscription`](crate::ResumableSubscription) resubscribes
    /// *before* delivering the notice, so re-listing cannot miss changes.
    SnapshotRequired(SnapshotReason),
}

/// A live subscription: a [`Stream`] of [`SubscriptionItem`]s.
///
/// Items arrive in order. The stream ends when the connection does (ask
/// [`Client::disconnect_reason`]) or after a `Lagged` notice. Dropping the
/// subscription unsubscribes (fire and forget). The subscription keeps its
/// connection alive.
///
/// Delivery is bounded: a consumer that stops polling is cut off with
/// `SnapshotRequired(Lagged)` rather than buffering without limit.
#[derive(Debug)]
pub struct Subscription {
    client: Client,
    id: SubscriptionId,
    rx: mpsc::Receiver<Raw>,
    state: Arc<SubState>,
    head: Cursor,
    last: Cursor,
    finished: bool,
}

impl Subscription {
    pub(crate) fn new(
        client: Client,
        id: SubscriptionId,
        rx: mpsc::Receiver<Raw>,
        state: Arc<SubState>,
        head: Cursor,
        last: Cursor,
    ) -> Self {
        Self {
            client,
            id,
            rx,
            state,
            head,
            last,
            finished: false,
        }
    }

    /// The daemon's handle for this subscription.
    #[must_use]
    pub const fn id(&self) -> SubscriptionId {
        self.id
    }

    /// The last durable cursor this subscription has delivered (or, before
    /// the first event, the position it started from). Pass it as `after` to
    /// resume.
    #[must_use]
    pub const fn last_cursor(&self) -> Cursor {
        self.last
    }

    /// The journal position when the daemon established the subscription.
    /// With a resume cursor, every retained event between it and `head` is
    /// replayed first, so `last_cursor() >= head()` means the replay is over
    /// (events are filtered, so the last replayed one may precede `head`).
    #[must_use]
    pub const fn head(&self) -> Cursor {
        self.head
    }

    /// The connection this subscription runs on.
    #[must_use]
    pub const fn client(&self) -> &Client {
        &self.client
    }

    /// How many delta batches were dropped because the consumer was slow
    /// (deltas are lossy by contract).
    #[must_use]
    pub fn dropped_deltas(&self) -> u64 {
        self.state.dropped_deltas.load(Ordering::Relaxed)
    }

    /// The next item, or `None` when the subscription has ended.
    #[allow(
        clippy::should_implement_trait,
        reason = "async inherent `next` for callers without `StreamExt`; the Stream impl shares the logic"
    )]
    pub async fn next(&mut self) -> Option<SubscriptionItem> {
        std::future::poll_fn(|cx| self.poll_item(cx)).await
    }

    /// Unsubscribes and waits for the daemon to confirm. (Dropping does the
    /// same without waiting.)
    pub async fn unsubscribe(mut self) -> Result<()> {
        self.finished = true;
        self.client.shared().remove_route(self.id);
        match self
            .client
            .request(RequestBody::Unsubscribe { sub: self.id })
            .await
        {
            Ok(_) => Ok(()),
            Err(e) if e.is_not_found() || e.is_disconnected() => Ok(()),
            Err(e) => Err(e),
        }
    }

    fn poll_item(&mut self, cx: &mut Context<'_>) -> Poll<Option<SubscriptionItem>> {
        if self.finished {
            return Poll::Ready(None);
        }
        match self.rx.poll_recv(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(raw)) => Poll::Ready(Some(self.accept(raw))),
            Poll::Ready(None) => {
                self.finished = true;
                if self.state.lagged.swap(false, Ordering::AcqRel) {
                    Poll::Ready(Some(SubscriptionItem::SnapshotRequired(
                        SnapshotReason::Lagged,
                    )))
                } else {
                    Poll::Ready(None)
                }
            }
        }
    }

    fn accept(&mut self, raw: Raw) -> SubscriptionItem {
        match raw {
            Raw::Event(envelope) => {
                self.last = envelope.cursor;
                SubscriptionItem::Event(envelope)
            }
            Raw::Deltas(batch) => SubscriptionItem::Deltas(batch),
            Raw::Snapshot { reason, cursor } => {
                if let Some(cursor) = cursor {
                    self.last = cursor;
                }
                SubscriptionItem::SnapshotRequired(reason)
            }
        }
    }
}

impl Stream for Subscription {
    type Item = SubscriptionItem;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.poll_item(cx)
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        if !self.finished {
            self.client.shared().detach(self.id);
        }
    }
}

impl Client {
    /// Subscribes to everything the filter admits, with default options for
    /// reconnecting; see [`ResumableSubscription`](crate::ResumableSubscription).
    ///
    /// # Errors
    ///
    /// [`ClientError::Unsupported`] if this client was not made by a connect
    /// function (it has no [`Connector`](crate::Connector) to reconnect with),
    /// plus the errors of [`Client::subscribe`].
    pub async fn subscribe_resumable(
        &self,
        filter: SubscriptionFilter,
        after: Option<Cursor>,
        options: crate::ResumeOptions,
    ) -> Result<crate::ResumableSubscription> {
        let connector = self.connector().cloned().ok_or(ClientError::Unsupported {
            method: "subscribe_resumable",
        })?;
        let first = self.subscribe(filter.clone(), after).await?;
        Ok(crate::ResumableSubscription::from_first(
            connector, filter, first, options,
        ))
    }
}
