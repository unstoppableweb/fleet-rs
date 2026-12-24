//! Bottom status bar: connection, daemon identity and counters.
//!
//! It is on screen all the time, so nothing in it may change without a reason
//! to look: it reads the daemon's [`DaemonReadout`](crate::state::DaemonReadout),
//! equal from poll to poll while the daemon idles. It shows no uptime: a clock
//! here would draw a frame every minute of an idle app (the Daemon settings
//! page has it).

use gpui::ClickEvent;
use gpui::{
    Context, Div, Entity, IntoElement, ParentElement as _, Render, SharedString, Styled as _,
    Subscription, Window, div, px,
};

use crate::bridge::ConnState;
use crate::format;
use crate::state::AppState;
use crate::theme::{Hairline as _, TextStyle as _, Theme, hairline};
use crate::ui::{Button, ButtonVariant, Dot, DotTone, IconName};

/// The status bar view.
#[derive(Debug)]
pub struct StatusBar {
    state: Entity<AppState>,
    _observe: Subscription,
}

impl StatusBar {
    /// Creates the status bar over `state`.
    pub fn new(state: Entity<AppState>, cx: &mut Context<'_, Self>) -> Self {
        let observe = cx.observe(&state, |_, _, cx| cx.notify());
        Self {
            state,
            _observe: observe,
        }
    }
}

fn stat(theme: &Theme, label: &str, value: String) -> Div {
    div()
        .flex_none()
        .flex()
        .flex_row()
        .gap(px(4.))
        .child(
            div()
                .text_color(theme.fg_tertiary)
                .child(SharedString::from(label.to_owned())),
        )
        .child(
            div()
                .text_color(theme.fg_secondary)
                .tabular()
                .child(SharedString::from(value)),
        )
}

impl Render for StatusBar {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let theme = *cx.global::<Theme>();
        let state = self.state.read(cx);

        let (tone, text) = match &state.conn {
            ConnState::Connecting => (DotTone::Filter, "Connecting…".to_owned()),
            ConnState::Connected(d) if state.demo => {
                (DotTone::Success, format!("Demo ({})", d.version))
            }
            ConnState::Connected(d) => (
                DotTone::Success,
                format!("Connected · fleetd {} (pid {})", d.version, d.pid),
            ),
            ConnState::Restarting => (DotTone::Attention, "Restarting fleetd…".to_owned()),
            ConnState::Reconnecting { attempt } => (
                DotTone::Attention,
                format!("Reconnecting… (attempt {attempt})"),
            ),
            ConnState::Failed { error } => (DotTone::Danger, format!("Failed: {error}")),
        };

        let totals = state.model.totals();
        let (projects, worktrees, sessions) = state.model.entity_counts();
        let mut bar = div()
            .flex_none()
            .h(px(28.))
            .w_full()
            .pl(px(14.))
            .pr(px(6.))
            .flex()
            .flex_row()
            .items_center()
            .gap(px(16.))
            .bg(theme.bg_base)
            .hairline_t(hairline(window))
            .border_color(theme.line_base)
            .type_xs()
            .text_color(theme.fg_secondary)
            .child(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(px(8.))
                    .min_w_0()
                    .child(Dot::new(tone))
                    .child(div().truncate().child(SharedString::from(text))),
            );

        if let Some(rss) = state.daemon.as_ref().and_then(|d| d.rss_bytes) {
            bar = bar.child(stat(&theme, "daemon rss", format::bytes(rss)));
        }

        bar = bar
            .child(div().flex_1())
            .child(stat(&theme, "projects", format::int(projects as u64)))
            .child(stat(&theme, "worktrees", format::int(worktrees as u64)))
            .child(stat(&theme, "sessions", format::int(sessions as u64)))
            .child(stat(&theme, "live", format::int(u64::from(totals.live))))
            .child(stat(
                &theme,
                "running",
                format::int(u64::from(totals.running)),
            ));
        // Sessions whose agent has shell jobs or subagents still running: idle
        // is not finished, so they get their own count beside "running".
        if totals.background > 0 {
            bar = bar.child(stat(
                &theme,
                "background",
                format::int(u64::from(totals.background)),
            ));
        }
        if totals.attention > 0 {
            bar = bar.child(stat(
                &theme,
                "needs you",
                format::int(u64::from(totals.attention)),
            ));
        }
        if let Some(daemon) = &state.daemon {
            bar = bar.child(stat(&theme, "procs", format::int(daemon.child_processes)));
            // Like "background" and "needs you": said while there is some. An
            // idle fleet's rate is 0, and a 0 that never changes says nothing.
            if let Some(rate) = daemon.events_per_sec {
                bar = bar.child(stat(&theme, "events/s", format::int(rate)));
            }
        }
        let theme_tip = if cfg!(target_os = "macos") {
            "Toggle theme (\u{2318}\u{21e7}T)"
        } else {
            "Toggle theme (Ctrl+Shift+T)"
        };
        bar.child(
            Button::icon_only(
                "toggle-theme",
                if theme.dark {
                    IconName::Sun
                } else {
                    IconName::Moon
                },
            )
            .variant(ButtonVariant::GhostQuiet)
            .tooltip(Some(theme_tip))
            .aria_label(theme_tip)
            .on_click(|_: &ClickEvent, _: &mut Window, cx| Theme::toggle(cx)),
        )
    }
}
