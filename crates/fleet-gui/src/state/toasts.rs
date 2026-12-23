//! `AppState`'s side of the toast stack: adding a card, its clock, closing
//! it. The cards are [`Toasts`](crate::model::Toasts); the stack is
//! `ui/toast.rs`, placed by `views/toasts.rs`.
//!
//! A card leaves [`TOAST_LIFETIME`] after it shows. The clock holds while the
//! pointer is over the stack or no window of the app is active: when it runs
//! out then, it starts again.

use gpui::Context;

use super::AppState;
use crate::model::TOAST_LIFETIME;

impl AppState {
    /// Takes the account an applied Canopy read carried: a committed change
    /// since the last one seen shows its card.
    /// Returns whether a card was added.
    pub(super) fn canopy_account_read(
        &mut self,
        daemon: Option<crate::bridge::DaemonId>,
        cx: &mut Context<'_, Self>,
    ) -> bool {
        let Some(id) = self
            .toasts
            .canopy_read(daemon, self.settings.canopy.last_change())
        else {
            return false;
        };
        run_toast_clock(id, cx);
        true
    }

    /// Closes card `id` (its close button, or its clock).
    pub fn dismiss_toast(&mut self, id: u64, cx: &mut Context<'_, Self>) {
        if self.toasts.dismiss(id) {
            cx.notify();
        }
    }

    /// The pointer entered or left the stack.
    pub fn hover_toasts(&mut self, hovered: bool) {
        self.toasts.hovered = hovered;
    }
}

// shortcut: a held clock restarts in full rather than resuming; a card
// leaves 0-6s after the hold ends, until the stack needs exact timing.
pub(super) fn run_toast_clock(id: u64, cx: &mut Context<'_, AppState>) {
    let timer = cx.background_executor().timer(TOAST_LIFETIME);
    cx.spawn(async move |this, cx| {
        timer.await;
        this.update(cx, |s, cx| {
            // Away from the window, or reading the card: not yet.
            let held = s.toasts.hovered || cx.active_window().is_none();
            if held && s.toasts.cards().any(|card| card.id == id) {
                run_toast_clock(id, cx);
            } else {
                s.dismiss_toast(id, cx);
            }
        })
        .ok();
    })
    .detach();
}
