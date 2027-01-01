//! `AppState`'s side of scheduled sends: the Scheduled page (opened from the
//! sidebar, like Interrupted Sessions), cancelling one, and the edit dialog
//! that moves one and replaces its text. The set is
//! [`ScheduledModel`](crate::model::ScheduledModel); the page is
//! `views/scheduled.rs`, the chips are on the session page.

use fleet_core::{ScheduledSendId, Timestamp};
use gpui::Context;

use super::{AppState, OverlayRequest};
use crate::bridge::Command;

impl AppState {
    /// Whether the sidebar shows the Scheduled row: some send is still to come.
    #[must_use]
    pub fn shows_scheduled(&self) -> bool {
        self.scheduled.supported() && !self.scheduled.is_empty()
    }

    /// Whether the Scheduled page is showing in the detail pane.
    #[must_use]
    pub fn scheduled_page_open(&self) -> bool {
        self.scheduled_page == Some(self.model.selection_epoch())
    }

    /// Shows the Scheduled page over the detail pane, until the user selects
    /// anything in the tree.
    pub fn open_scheduled_page(&mut self, cx: &mut Context<'_, Self>) {
        self.scheduled_page = Some(self.model.selection_epoch());
        self.interrupted_page = None;
        self.plugins_page = None;
        self.settings_page = None;
        self.action_error = None;
        cx.notify();
    }

    /// Cancels a pending scheduled send; it leaves through its event.
    pub fn cancel_scheduled(&mut self, id: ScheduledSendId, cx: &mut Context<'_, Self>) {
        self.action_error = None;
        self.send_command(Command::CancelScheduled(id), cx);
        cx.notify();
    }

    /// Opens the dialog that moves a scheduled send and replaces its text.
    pub fn edit_scheduled(&mut self, id: ScheduledSendId, cx: &mut Context<'_, Self>) {
        if self.scheduled.get(id).is_some() {
            self.overlay = Some(OverlayRequest::EditScheduled(id));
            cx.notify();
        }
    }

    /// Saves the dialog's change, against the revision it was opened at (a
    /// send that changed or went out since is refused). The dialog waits on
    /// `scheduled_save` for the answer.
    pub fn save_scheduled(
        &mut self,
        id: ScheduledSendId,
        due_at: Option<Timestamp>,
        text: Option<String>,
        revision: u64,
        cx: &mut Context<'_, Self>,
    ) {
        if due_at.is_none() && text.is_none() {
            return;
        }
        self.action_error = None;
        self.scheduled_save = Some(Ok(id));
        self.send_command(
            Command::UpdateScheduled {
                id,
                due_at,
                text,
                revision,
            },
            cx,
        );
        cx.notify();
    }
}
