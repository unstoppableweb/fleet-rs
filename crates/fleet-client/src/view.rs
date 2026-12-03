//! A session opened for viewing: snapshot, live subscription, and the model
//! that joins them.

use fleet_core::AccountPlan;
use fleet_core::commands::SessionCommands;
use fleet_core::event::ApprovalRequest;
use fleet_protocol::SessionOpened;

use crate::client::Client;
use crate::error::Result;
use crate::subscription::{Subscription, SubscriptionItem};
use crate::transcript::{TranscriptChange, TranscriptModel};

/// The result of [`Client::open_session`]: a [`TranscriptModel`] holding the
/// session's newest items, and the subscription that keeps it current.
///
/// Drive it with [`OpenedSession::next_item`]: each call waits for the next
/// delivery, applies it to the model, and reports which rows changed. Scroll
/// up with [`OpenedSession::load_older`].
#[derive(Debug)]
pub struct OpenedSession {
    client: Client,
    model: TranscriptModel,
    events: Subscription,
    commands: Option<SessionCommands>,
    approvals: Vec<ApprovalRequest>,
    plan: Option<Box<AccountPlan>>,
}

impl OpenedSession {
    pub(crate) fn new(client: Client, mut opened: SessionOpened, events: Subscription) -> Self {
        let commands = opened.commands.take().map(|boxed| *boxed);
        let approvals = std::mem::take(&mut opened.pending_approvals);
        let plan = opened
            .capabilities
            .as_mut()
            .and_then(|caps| caps.account_plan.take());
        Self {
            client,
            model: TranscriptModel::from_opened(opened),
            events,
            commands,
            approvals,
            plan,
        }
    }

    /// The account plan the session's agent reported (`agy`'s tier), once.
    /// `None` when the session is not live, the agent named none, or the
    /// daemon predates it.
    pub fn take_plan(&mut self) -> Option<Box<AccountPlan>> {
        self.plan.take()
    }

    /// The approval requests the session was blocked on when the daemon
    /// answered, oldest first, once. The subscription only carries requests
    /// made after that moment, so a view that opens a blocked session needs
    /// these to offer the answer (empty from an older daemon, which does not
    /// say; and when nothing was pending).
    pub fn take_approvals(&mut self) -> Vec<ApprovalRequest> {
        std::mem::take(&mut self.approvals)
    }

    /// The session's skills and commands as the daemon had them when it
    /// answered, once (`None` from an older daemon, or if it could not be
    /// computed, or the session was not opened with `include_commands`: ask
    /// with [`Client::session_commands`]). Later changes arrive as
    /// `session_commands` events when it was.
    pub const fn take_commands(&mut self) -> Option<SessionCommands> {
        self.commands.take()
    }

    /// The model.
    #[must_use]
    pub const fn model(&self) -> &TranscriptModel {
        &self.model
    }

    /// The model, mutably (window and eviction control).
    pub const fn model_mut(&mut self) -> &mut TranscriptModel {
        &mut self.model
    }

    /// The live subscription (for its cursor and drop counters).
    #[must_use]
    pub const fn subscription(&self) -> &Subscription {
        &self.events
    }

    /// Waits for the next delivery, applies it to the model and returns it.
    /// The changes it caused are appended to `changes`. `None` once the
    /// subscription ended (the connection closed, or after a `Lagged`
    /// notice, which also reset the model).
    pub async fn next_item(
        &mut self,
        changes: &mut Vec<TranscriptChange>,
    ) -> Option<SubscriptionItem> {
        let item = self.events.next().await?;
        self.model.apply(&item, |c| changes.push(c));
        Some(item)
    }

    /// Loads up to `limit` items older than the oldest loaded one and splices
    /// them in front. Returns how many were added (0 when the start of the
    /// transcript is already loaded); every index shifts up by it.
    ///
    /// # Errors
    ///
    /// As [`Client::transcript_before`].
    pub async fn load_older(&mut self, limit: u32) -> Result<usize> {
        let Some(before) = self.model.before().map(str::to_owned) else {
            return Ok(0);
        };
        let page = self
            .client
            .transcript_before(self.model.session_id(), Some(before), limit)
            .await?;
        Ok(self.model.prepend_page(page.items, page.next))
    }

    /// Splits into the model and the subscription (for a UI that drives them
    /// from different tasks).
    #[must_use]
    pub fn into_parts(self) -> (TranscriptModel, Subscription) {
        (self.model, self.events)
    }
}
