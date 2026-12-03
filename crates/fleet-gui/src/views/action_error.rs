//! Shared, dismissible action failure on the page where it happened.

use gpui::Entity;

use crate::state::AppState;
use crate::ui::{Button, ButtonVariant, IconName, Notice, NoticeIntent};

pub(super) fn notice(message: String, state: &Entity<AppState>) -> Notice {
    let state = state.clone();
    Notice::new(NoticeIntent::Destructive, "Action failed")
        .body(message)
        .trailing(
            Button::icon_only("dismiss-action-error", IconName::X)
                .variant(ButtonVariant::GhostQuiet)
                .tooltip(Some("Dismiss"))
                .on_click(move |_, _, cx| {
                    state.update(cx, |s, cx| {
                        s.action_error = None;
                        cx.notify();
                    });
                }),
        )
}
