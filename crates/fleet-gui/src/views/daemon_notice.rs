//! The notice that the daemon is not the build this app came with, and the
//! confirmation before restarting it while turns are running.
//!
//! The notice is persistent and non-modal (docs/design/feedback.md): it sits
//! above the whole window, not in a page, because the daemon is the app's
//! footing, not one page's subject. Its one action, **Restart daemon**, shuts
//! fleetd down gracefully and lets the app start the one next to it.

use fleet_core::Timestamp;
use gpui::{
    AnyElement, Context, DismissEvent, Entity, EventEmitter, FocusHandle, Focusable,
    InteractiveElement as _, IntoElement, ParentElement as _, Render, Styled as _, Window, div, px,
};

use crate::actions::OVERLAY_CONTEXT;
use crate::state::{AppState, StaleDaemon, StaleKind};
use crate::theme::{TextStyle as _, Theme};
use crate::ui::text_input::Cancel;
use crate::ui::{Button, ButtonSize, ButtonVariant, Dialog, IconName, Notice, NoticeIntent, space};
use crate::{clock, format};

/// What the notice says: its title and the explanation after it.
#[must_use]
pub(super) fn notice_text(stale: StaleDaemon, now: Timestamp) -> (&'static str, String) {
    let started = format::ago(stale.started_at, now);
    // "Started just now" reads fine; "Started 5h ago" too.
    let (title, how) = match stale.kind {
        StaleKind::Predates => (
            "fleetd is running an older build",
            format!("It started {started} and predates build ids."),
        ),
        StaleKind::Differs => (
            "fleetd is running a different build",
            format!("It started {started}."),
        ),
        StaleKind::Refused => (
            "fleetd is older than this app",
            format!("It started {started} and cannot do what was asked."),
        ),
    };
    (
        title,
        format!(
            "{how} Restart it to use this version's features; sessions that can resume are parked and continue on your next message."
        ),
    )
}

/// The persistent notice, when the daemon is stale.
pub(super) fn daemon_notice(
    state: &Entity<AppState>,
    cx: &mut Context<'_, super::Workspace>,
) -> Option<AnyElement> {
    let stale = state.read(cx).stale_daemon()?;
    let now = clock::now(cx);
    // "It started 5h ago" reads the clock: draw again when it next changes.
    clock::redraw_in(cx, format::ago_changes_in(stale.started_at, now));
    let (title, body) = notice_text(stale, now);
    let state = state.clone();
    let restart = Button::new("restart-daemon", "Restart daemon")
        .icon(IconName::RotateCcw)
        .size(ButtonSize::Compact)
        .variant(ButtonVariant::Secondary)
        .on_click(move |_, _, cx| {
            state.update(cx, AppState::request_restart_daemon);
        });
    Some(
        div()
            .flex_none()
            .w_full()
            .px(px(space::INLINE))
            .py(px(space::INLINE))
            .child(
                Notice::new(NoticeIntent::Attention, title)
                    .body(body)
                    .trailing(restart),
            )
            .into_any_element(),
    )
}

/// What the confirmation says a restart does: the daemon pauses (parks) every
/// session that can resume, interrupts running turns first and cancels
/// pending approvals, and stops only the sessions that cannot resume.
const RESTART_EFFECT: &str = "Sessions are paused and pick up again on their next message. Running turns are interrupted and pending approvals are cancelled. A session whose agent cannot resume is stopped instead.";

/// The confirmation before a restart that cuts turns off.
pub(super) struct ConfirmRestartDaemon {
    state: Entity<AppState>,
    focus: FocusHandle,
}

impl EventEmitter<DismissEvent> for ConfirmRestartDaemon {}

impl Focusable for ConfirmRestartDaemon {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl ConfirmRestartDaemon {
    /// A confirmation over `state`.
    pub(super) fn new(state: Entity<AppState>, cx: &mut Context<'_, Self>) -> Self {
        Self {
            state,
            focus: cx.focus_handle(),
        }
    }
}

impl Render for ConfirmRestartDaemon {
    fn render(&mut self, _: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let turns = self.state.read(cx).turns_in_flight();
        let dialog = Dialog::new("Restart fleetd now?")
            .subtitle(match turns {
                1 => "1 session is in the middle of a turn".to_owned(),
                n => format!("{n} sessions are in the middle of a turn"),
            })
            .body(
                div()
                    .type_xs()
                    .text_color(t.fg_secondary)
                    .child(RESTART_EFFECT),
            )
            .action(
                Button::new("cancel-restart", "Cancel")
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|_, _, _, cx| cx.emit(DismissEvent))),
            )
            .action(
                Button::new("confirm-restart", "Restart daemon")
                    .variant(ButtonVariant::Primary)
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.state.update(cx, AppState::restart_daemon);
                        cx.emit(DismissEvent);
                    })),
            );
        div()
            .key_context(OVERLAY_CONTEXT)
            .track_focus(&self.focus)
            .on_action(cx.listener(|_, _: &Cancel, _, cx| cx.emit(DismissEvent)))
            .child(dialog)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR_MS: i64 = 3_600_000;

    fn stale(kind: StaleKind) -> StaleDaemon {
        StaleDaemon {
            kind,
            started_at: Timestamp(0),
        }
    }

    #[test]
    fn the_notice_names_the_state_when_it_started_and_what_a_restart_does() {
        let now = Timestamp(5 * HOUR_MS);
        let (title, body) = notice_text(stale(StaleKind::Predates), now);
        assert_eq!(title, "fleetd is running an older build");
        assert!(body.contains("started 5h ago"), "{body}");
        assert!(body.contains("predates build ids"), "{body}");
        assert!(body.contains("Restart it"), "{body}");
        // What graceful shutdown does, no more: resumable sessions are
        // parked, a turn in flight is not promised.
        assert!(
            body.contains("sessions that can resume are parked"),
            "{body}"
        );
        assert!(!body.contains("kept running"), "{body}");
        let (title, body) = notice_text(stale(StaleKind::Differs), now);
        assert_eq!(title, "fleetd is running a different build");
        assert!(!body.contains("predates"), "{body}");
        let (title, _) = notice_text(stale(StaleKind::Refused), now);
        assert_eq!(title, "fleetd is older than this app");
    }

    #[test]
    fn the_confirmation_says_sessions_pause_and_turns_are_interrupted() {
        assert!(RESTART_EFFECT.contains("paused"), "{RESTART_EFFECT}");
        assert!(RESTART_EFFECT.contains("next message"), "{RESTART_EFFECT}");
        assert!(
            RESTART_EFFECT.contains("Running turns are interrupted"),
            "{RESTART_EFFECT}"
        );
        assert!(!RESTART_EFFECT.contains("cuts"), "{RESTART_EFFECT}");
    }
}
