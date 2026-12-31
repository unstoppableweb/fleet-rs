//! The session header's actions menu, behind its `…` button: Edit label, Edit
//! plugins, Park (Resume on a stopped session), Fork, Stop, for a session with
//! delegates Stop tree, and Remove (its confirmation).
//!
//! Fork is shown for a top-level session when the daemon can fork, and is
//! available under the daemon's own rules ([`fork_offer`]); when it is not,
//! its tooltip says why instead of what it does.
//!
//! Each row does exactly what the header button it replaced did, under the
//! same rule for when it is shown and when it is available ([`entries`]); the
//! menu only moves them out of the header. Park, Resume, Stop and Stop tree
//! carry a rich tooltip that says what choosing them does, available or not.
//! It is drawn beside the menu (a [`TooltipCard`] in the surface's aside) for
//! the row under the pointer, else the keyboard's row, so it never covers the
//! rows and keyboard users read it too.
//!
//! Like the other menus it is an overlay entity the workspace places (under
//! the button, against its right edge) and drops on [`DismissEvent`]. Up and
//! Down walk the rows that can be chosen, Enter chooses, Escape and a click
//! away close it, and the keyboard then goes back where it was. It closes
//! itself when its page goes away or the keyboard leaves it.

use fleet_core::SessionId;
use fleet_core::model::SessionState;
use fleet_protocol::StopScope;
use gpui::{
    Bounds, Context, DismissEvent, Entity, EventEmitter, FocusHandle, Focusable,
    InteractiveElement as _, IntoElement, ParentElement as _, Pixels, Render, Subscription, Window,
    div,
};
use smallvec::SmallVec;

use crate::actions::OVERLAY_CONTEXT;
use crate::bridge::Action;
use crate::model::SessionRow;
use crate::state::{AppState, OverlayRequest};
use crate::theme::hairline;
use crate::ui::text_input::Cancel;
use crate::ui::{
    AsideRoom, AsideSide, IconName, MENU_CONTEXT, MENU_DIVIDER_MARGIN, MENU_PADDING,
    MENU_ROW_HEIGHT, MenuChoose, MenuDown, MenuItem, MenuSurface, MenuUp, Tooltip, TooltipCard,
    menu_divider, menu_step,
};

/// Width of the session actions menu.
pub(super) const SESSION_MENU_WIDTH: f32 = 200.0;

/// Nearest a menu comes to the window's left edge (`Placement::UnderRight`).
pub(super) const MENU_EDGE: f32 = 8.0;

/// Gap between the `…` button and the menu (`Placement::UnderRight`).
pub(super) const MENU_GAP: f32 = 4.0;

/// The menu's height: its rows, the hairlines between groups, its padding.
fn menu_height(rows: &[Entry], divider: f32) -> f32 {
    let groups = rows
        .windows(2)
        .filter(|w| w[0].action.group() != w[1].action.group())
        .count();
    #[expect(clippy::cast_precision_loss, reason = "at most eight rows")]
    let (rows, groups) = (rows.len() as f32, groups as f32);
    2. * MENU_PADDING + MENU_ROW_HEIGHT * rows + divider * groups
}

/// What a row of the menu does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MenuAction {
    /// Rename the session in place (the title becomes a field).
    EditLabel,
    /// Open the session's plugins & skills panel.
    EditPlugins,
    /// Park the session.
    Park,
    /// Bring a stopped session back (Park's place while it is stopped).
    Resume,
    DismissPlan(crate::state::PlanDismissal),
    /// Start a new session on a fork of this one's conversation.
    Fork,
    /// Stop the session only.
    Stop,
    /// Stop the session and every delegate below it.
    StopTree,
    /// Open the confirmation that removes the session from fleet.
    Remove,
}

impl MenuAction {
    /// The row's label.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::EditLabel => "Edit label",
            Self::EditPlugins => "Edit plugins",
            Self::Park => "Park",
            Self::Resume => "Resume",
            Self::DismissPlan(_) => "Dismiss plan",
            Self::Fork => "Fork",
            Self::Stop => "Stop",
            Self::StopTree => "Stop tree",
            Self::Remove => "Remove\u{2026}",
        }
    }

    /// The leading icon: the one each header button carried.
    pub(crate) const fn icon(self) -> IconName {
        match self {
            Self::EditLabel => IconName::Pencil,
            Self::EditPlugins => IconName::Puzzle,
            Self::Park => IconName::Pause,
            Self::Resume => IconName::Play,
            Self::DismissPlan(_) => IconName::X,
            Self::Fork => IconName::RepoForked,
            Self::Stop => IconName::Square,
            Self::StopTree => IconName::Network,
            Self::Remove => IconName::Trash2,
        }
    }

    /// Ends an agent: destructive ink, in its own group under a hairline.
    pub(crate) const fn destructive(self) -> bool {
        matches!(self, Self::Stop | Self::StopTree | Self::Remove)
    }

    /// The group the row sits in; a hairline separates groups.
    const fn group(self) -> u8 {
        match self {
            Self::EditLabel | Self::EditPlugins => 0,
            Self::Park | Self::Resume | Self::Fork | Self::DismissPlan(_) => 1,
            Self::Stop | Self::StopTree | Self::Remove => 2,
        }
    }

    /// What choosing the row does, for the rows whose effect is not obvious
    /// from the label: `(title, body)` of a rich tooltip. The words follow
    /// the daemon (`docs/ARCHITECTURE.md`, "Session lifecycle").
    pub(crate) const fn explanation(self) -> Option<(&'static str, &'static str)> {
        match self {
            Self::EditLabel | Self::EditPlugins => None,
            Self::DismissPlan(_) => Some((
                "Plan unavailable",
                "Dismiss the unanswered plan without starting the agent.",
            )),
            Self::Park => Some((
                "Free this agent's process",
                "Shuts down the agent's process to free a live slot and its memory. The \
                 conversation and settings are kept, and your next message resumes it where it \
                 left off. Fleet parks idle agents on its own after the idle timeout; none can be \
                 parked mid-turn or with background work running.",
            )),
            Self::Resume => Some((
                "Start this agent again",
                "Starts the agent on its saved conversation, idle and ready, without sending \
                 anything. A message also resumes a stopped session, and runs as its \
                 first turn.",
            )),
            Self::Fork => Some((
                "Fork this session",
                "Starts a new session beside this one, on a copy of its whole conversation, with \
                 the same agent and settings, ready for your message. This session is left as it \
                 is.",
            )),
            Self::Stop => Some((
                "End this agent",
                "Ends this agent and interrupts a running turn. It stays stopped until it is \
                 resumed, or someone sends it a message while its agent can resume; messages \
                 between agents never wake it. The conversation is kept, and delegates it \
                 started keep running.",
            )),
            Self::StopTree => Some((
                "End this agent and its delegates",
                "Stops this agent and every delegate below it, at any depth, and cancels \
                 delegations still queued or starting under them. Each delegate is told an \
                 ancestor stopped it. Resume brings back only this agent.",
            )),
            Self::Remove => Some((
                "Remove this session from fleet",
                "Stops this agent and any delegates below it, then hides the session everywhere \
                 in fleet. Its history is kept, and `fleet session reopen` brings it back.",
            )),
        }
    }
}

/// One row: what it does and whether it can be chosen now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Entry {
    /// What the row does.
    pub(crate) action: MenuAction,
    /// Whether it can be chosen now (a disabled row dims and keeps its
    /// tooltip).
    pub(crate) enabled: bool,
    /// Why a disabled row cannot be chosen, when its tooltip says that
    /// instead of what it does (Fork).
    pub(crate) why_not: Option<&'static str>,
}

impl Entry {
    /// The row's tooltip: what it does, or why it cannot be chosen now.
    pub(crate) fn explanation(&self) -> Option<(&'static str, &'static str)> {
        let (title, body) = self.action.explanation()?;
        Some((title, self.why_not.unwrap_or(body)))
    }
}

/// Whether the menu offers Fork for a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ForkOffer {
    /// No row: the daemon cannot fork, or the session is a delegate or a
    /// closed tab, which it never forks.
    Hidden,
    /// The row, available.
    Ready,
    /// The row, disabled, with the reason its tooltip gives.
    Blocked(&'static str),
}

/// Fork for `row`, under the daemon's rules (`fork_session`): the harness
/// can fork (`harness_forks`; `None` while the catalog does not list it, when
/// the daemon decides), and the session is settled and has a turn behind it.
pub(crate) fn fork_offer(
    row: &SessionRow,
    daemon_forks: bool,
    harness_forks: Option<bool>,
) -> ForkOffer {
    if !daemon_forks || row.parent.is_some() || row.hidden {
        return ForkOffer::Hidden;
    }
    let blocked = if harness_forks == Some(false) {
        Some("This agent cannot fork a conversation.")
    } else {
        match row.state {
            SessionState::Running { .. } | SessionState::AwaitingApproval { .. } => {
                Some("A turn is running. Fork once it ends.")
            }
            SessionState::Starting => Some("The agent is still starting."),
            SessionState::Failed { .. } => Some("This session failed. Resume it, then fork it."),
            SessionState::Idle | SessionState::Parked | SessionState::Stopped
                if !row.has_history || !row.has_native =>
            {
                Some("Nothing to fork yet: no turn has finished.")
            }
            SessionState::Idle | SessionState::Parked | SessionState::Stopped => None,
        }
    };
    blocked.map_or(ForkOffer::Ready, ForkOffer::Blocked)
}

/// The rows for a session in `state`, in order. These are the header buttons'
/// rules, unchanged: renaming and plugins are always there; a stopped session
/// shows Resume where the others show Park, which needs a live session; Stop
/// needs a live or parked session; Stop tree is there only for a session with
/// delegates. Remove is always last and always available. Fork follows
/// Park/Resume as `fork` says.
pub(crate) fn entries(
    state: &SessionState,
    has_children: bool,
    fork: ForkOffer,
) -> SmallVec<[Entry; 7]> {
    let live = state.is_live();
    let row = |action, enabled| Entry {
        action,
        enabled,
        why_not: None,
    };
    let mut rows: SmallVec<[Entry; 7]> = SmallVec::new();
    rows.push(row(MenuAction::EditLabel, true));
    rows.push(row(MenuAction::EditPlugins, true));
    rows.push(if !live && !matches!(state, SessionState::Parked) {
        row(MenuAction::Resume, true)
    } else {
        row(MenuAction::Park, live)
    });
    match fork {
        ForkOffer::Hidden => {}
        ForkOffer::Ready => rows.push(row(MenuAction::Fork, true)),
        ForkOffer::Blocked(why) => rows.push(Entry {
            why_not: Some(why),
            ..row(MenuAction::Fork, false)
        }),
    }
    rows.push(row(
        MenuAction::Stop,
        live || matches!(state, SessionState::Parked | SessionState::Failed { .. }),
    ));
    if has_children {
        rows.push(row(MenuAction::StopTree, true));
    }
    rows.push(row(MenuAction::Remove, true));
    rows
}

/// The session menu as drawn (headless checks).
#[cfg(any(test, feature = "headless"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MenuProbe {
    /// The rows, in order.
    pub(crate) rows: Vec<MenuProbeRow>,
    /// The row the keyboard is on.
    pub(crate) highlight: Option<usize>,
    /// The row whose explanation shows beside the menu.
    pub(crate) explaining: Option<&'static str>,
    /// What that explanation says (its body).
    pub(crate) explanation: Option<&'static str>,
}

/// One row of a [`MenuProbe`].
#[cfg(any(test, feature = "headless"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MenuProbeRow {
    /// The label.
    pub(crate) label: &'static str,
    /// Whether it can be chosen.
    pub(crate) enabled: bool,
    /// Drawn in destructive ink.
    pub(crate) destructive: bool,
    /// Carries a rich tooltip.
    pub(crate) explained: bool,
}

/// Where the keyboard goes when the menu closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FocusAfter {
    /// Back where it was when the menu opened (a row like Park, Escape, a
    /// click away, the window losing the user's attention).
    Restore,
    /// Nowhere: the chosen row takes it (Edit label's field), or it already
    /// went somewhere else (`cmd-1`, another page).
    Leave,
    /// To the overlay the chosen row opens (Edit plugins), which gives it
    /// back where it was when that overlay closes.
    HandOff,
}

/// The menu over one session.
///
/// It lives only as long as its page: it closes itself when the session is no
/// longer the one the detail pane shows (another row selected, Plugins or
/// Settings opened, the tab closed, the session gone) and when the keyboard
/// leaves it (`cmd-1`, a shortcut that opens something else). A menu that
/// outlived its page would act on a session the user no longer sees.
pub(super) struct SessionMenu {
    state: Entity<AppState>,
    session: SessionId,
    /// The `…` button's window bounds: where the explanation card fits.
    anchor: Bounds<Pixels>,
    /// The one lit row, for the pointer and the keyboard alike; the
    /// explanation card is always this row's. The pointer can light an
    /// unavailable row (its explanation shows, its fill does not); the
    /// keyboard skips them. Kept by action: when its row goes away, no other
    /// row takes its place.
    highlight: Option<MenuAction>,
    /// Where the keyboard goes when the menu closes.
    focus_after: FocusAfter,
    closed: bool,
    focus: FocusHandle,
    _subs: [Subscription; 2],
}

impl EventEmitter<DismissEvent> for SessionMenu {}

impl Focusable for SessionMenu {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl SessionMenu {
    /// The menu of `session`, opened from the button at `anchor`.
    pub(super) fn new(
        state: Entity<AppState>,
        session: SessionId,
        anchor: Bounds<Pixels>,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) -> Self {
        let focus = cx.focus_handle();
        let page = cx.observe(&state, |this: &mut Self, state, cx| {
            if state.read(cx).session_page() != Some(this.session) {
                this.close(FocusAfter::Leave, cx);
            }
        });
        // GPUI reports the window losing the user's attention (Cmd-Tab) as a
        // focus-out too: the menu closes then, but the keyboard goes back
        // where it was, so it is there when the user returns.
        let blur = cx.on_focus_out(&focus, window, |this: &mut Self, _, window, cx| {
            let after = if window.is_window_active() {
                FocusAfter::Leave
            } else {
                FocusAfter::Restore
            };
            this.close(after, cx);
        });
        Self {
            state,
            session,
            anchor,
            highlight: None,
            focus_after: FocusAfter::Restore,
            closed: false,
            focus,
            _subs: [page, blur],
        }
    }

    /// Where the keyboard goes now that the menu closed.
    pub(super) const fn focus_after(&self) -> FocusAfter {
        self.focus_after
    }

    /// Closes the menu once, saying where the keyboard goes.
    fn close(&mut self, after: FocusAfter, cx: &mut Context<'_, Self>) {
        if self.closed {
            return;
        }
        self.closed = true;
        self.focus_after = after;
        cx.emit(DismissEvent);
    }

    /// The rows as the session stands now; none once it is gone (the menu
    /// is closing then).
    pub(super) fn entries(&self, cx: &gpui::App) -> SmallVec<[Entry; 7]> {
        let s = self.state.read(cx);
        let id = self.session;
        s.model.session(id).map_or_else(SmallVec::new, |row| {
            let harness_forks = s.harnesses.entry(&row.harness).map(|e| e.caps.fork);
            let fork = fork_offer(row, s.can_fork(), harness_forks);
            let mut rows = entries(&row.state, s.model.has_delegates(id), fork);
            rows[2].enabled &= row.has_native || !matches!(row.state, SessionState::Failed { .. });
            if let Some(plan) = s.plan_dismissal(id).filter(|plan| !plan.listed) {
                rows.insert(
                    3,
                    Entry {
                        action: MenuAction::DismissPlan(plan),
                        enabled: true,
                        why_not: None,
                    },
                );
            }
            rows
        })
    }

    /// The rows as drawn and the lit row (headless checks).
    #[cfg(any(test, feature = "headless"))]
    pub(crate) fn probe(&self, cx: &gpui::App) -> MenuProbe {
        let rows = self.entries(cx);
        let highlight = self.lit(&rows);
        let lit = highlight
            .and_then(|ix| rows.get(ix))
            .and_then(|e| Some((e.action.label(), e.explanation()?.1)));
        MenuProbe {
            explaining: lit.map(|(label, _)| label),
            explanation: lit.map(|(_, body)| body),
            rows: rows
                .iter()
                .map(|e| MenuProbeRow {
                    label: e.action.label(),
                    enabled: e.enabled,
                    destructive: e.action.destructive(),
                    explained: e.action.explanation().is_some(),
                })
                .collect(),
            highlight,
        }
    }

    /// The row of the lit action, if it is still there.
    fn lit(&self, rows: &[Entry]) -> Option<usize> {
        let lit = self.highlight?;
        rows.iter().position(|row| row.action == lit)
    }

    fn step(&mut self, delta: isize, cx: &mut Context<'_, Self>) {
        let rows = self.entries(cx);
        let enabled: SmallVec<[bool; 7]> = rows.iter().map(|e| e.enabled).collect();
        let next = menu_step(self.lit(&rows), delta, &enabled).map(|ix| rows[ix].action);
        if next != self.highlight {
            self.highlight = next;
            cx.notify();
        }
    }

    /// The pointer entered (`on`) or left the row of `action`: it takes the one
    /// highlight, so pointer and keyboard never light two rows and the
    /// explanation is always the lit row's.
    fn hover(&mut self, action: MenuAction, on: bool, cx: &mut Context<'_, Self>) {
        let highlight = if on {
            Some(action)
        } else {
            self.highlight.filter(|lit| *lit != action)
        };
        if highlight != self.highlight {
            self.highlight = highlight;
            cx.notify();
        }
    }

    fn choose_highlighted(&mut self, cx: &mut Context<'_, Self>) {
        let rows = self.entries(cx);
        if let Some(ix) = self.lit(&rows).filter(|ix| rows[*ix].enabled) {
            self.choose(rows[ix].action, cx);
        }
    }

    /// Does what the header button did, then closes.
    fn choose(&mut self, action: MenuAction, cx: &mut Context<'_, Self>) {
        let id = self.session;
        // Closed first: a row that opens another overlay (Edit plugins) must
        // not have it dropped by this menu's dismissal. Edit label and Edit
        // plugins take the keyboard themselves; the rest leave it where it
        // was before the menu opened, as the header buttons did.
        let after = match action {
            MenuAction::EditLabel => FocusAfter::Leave,
            MenuAction::EditPlugins | MenuAction::Remove | MenuAction::DismissPlan(_) => {
                FocusAfter::HandOff
            }
            _ => FocusAfter::Restore,
        };
        self.close(after, cx);
        self.state.update(cx, |s, cx| match action {
            MenuAction::EditLabel => {
                s.renaming = Some(id);
                cx.notify();
            }
            MenuAction::EditPlugins => {
                s.overlay = Some(OverlayRequest::SessionPlugins(id));
                cx.notify();
            }
            MenuAction::Park => s.act(Action::Park(id), cx),
            MenuAction::Resume => s.act(Action::Resume(id), cx),
            MenuAction::DismissPlan(plan) => s.request_plan_dismissal(plan, cx),
            // The new session is selected, its composer focused, when the
            // daemon answers (`Update::SelectSession`).
            MenuAction::Fork => s.act(Action::Fork(id), cx),
            MenuAction::Stop => s.act(
                Action::Stop {
                    session: id,
                    scope: StopScope::Session,
                },
                cx,
            ),
            MenuAction::StopTree => s.act(
                Action::Stop {
                    session: id,
                    scope: StopScope::Tree,
                },
                cx,
            ),
            MenuAction::Remove => s.request_remove(id, cx),
        });
    }
}

impl Render for SessionMenu {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let rows = self.entries(cx);
        let divider = 2. * MENU_DIVIDER_MARGIN + f32::from(hairline(window));
        let viewport_height = f32::from(window.viewport_size().height);
        // The menu's bottom in the window, for whether the card fits under
        // it: the rows, the dividers and the surface's padding.
        let menu_bottom = f32::from(self.anchor.bottom()) + MENU_GAP + menu_height(&rows, divider);
        // Where the workspace put the menu (`Placement::UnderRight`).
        let right = f32::from(self.anchor.right());
        let left = (right - SESSION_MENU_WIDTH).max(MENU_EDGE);
        let viewport = f32::from(window.viewport_size().width);
        let mut menu = MenuSurface::new(SESSION_MENU_WIDTH);
        let mut group = None;
        // Where the next row starts, from the surface's top.
        let mut top = MENU_PADDING;
        for (ix, entry) in rows.iter().enumerate() {
            let action = entry.action;
            if group.is_some_and(|g| g != action.group()) {
                menu = menu.child(menu_divider(window, cx));
                top += divider;
            }
            group = Some(action.group());
            let mut item = MenuItem::new(("session-menu", ix), action.label())
                .icon(action.icon())
                .disabled(!entry.enabled)
                .highlighted(self.highlight == Some(action))
                .host_highlight()
                .on_hover(cx.listener(move |this, on: &bool, _, cx| {
                    this.hover(action, *on, cx);
                }))
                .on_click(cx.listener(move |this, _, _, cx| this.choose(action, cx)));
            if action.destructive() {
                item = item.destructive();
            }
            if self.highlight == Some(action)
                && let Some((title, body)) = entry.explanation()
            {
                // Level with the row's top, so the title lines up with the
                // label; under (or over) the menu when neither side has room.
                let side = AsideSide::fit(
                    AsideRoom {
                        menu_left: left,
                        menu_right: right,
                        menu_top: menu_bottom - menu_height(&rows, divider),
                        menu_bottom,
                        viewport_width: viewport,
                        viewport_height,
                    },
                    top - MENU_PADDING,
                );
                menu = menu.aside(TooltipCard::new(Tooltip::titled(title, body)), side);
            }
            menu = menu.child(item);
            top += MENU_ROW_HEIGHT;
        }
        div()
            .key_context(OVERLAY_CONTEXT)
            .on_action(cx.listener(|this, _: &Cancel, _, cx| this.close(FocusAfter::Restore, cx)))
            .child(
                div()
                    .key_context(MENU_CONTEXT)
                    .track_focus(&self.focus)
                    .on_action(cx.listener(|this, _: &MenuUp, _, cx| this.step(-1, cx)))
                    .on_action(cx.listener(|this, _: &MenuDown, _, cx| this.step(1, cx)))
                    .on_action(cx.listener(|this, _: &MenuChoose, _, cx| {
                        this.choose_highlighted(cx);
                    }))
                    .child(menu),
            )
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::TurnId;

    use super::*;

    fn actions(state: &SessionState, has_children: bool) -> Vec<(MenuAction, bool)> {
        entries(state, has_children, ForkOffer::Hidden)
            .iter()
            .map(|e| (e.action, e.enabled))
            .collect()
    }

    #[test]
    fn a_live_session_with_delegates_has_every_row_in_order() {
        use MenuAction::*;
        assert_eq!(
            actions(&SessionState::Idle, true),
            [
                (EditLabel, true),
                (EditPlugins, true),
                (Park, true),
                (Stop, true),
                (StopTree, true),
                (Remove, true),
            ]
        );
    }

    #[test]
    fn stop_tree_is_only_there_with_delegates() {
        let rows = actions(&SessionState::Idle, false);
        assert!(!rows.iter().any(|(a, _)| *a == MenuAction::StopTree));
        assert_eq!(rows.len(), 5);
    }

    #[test]
    fn a_running_session_can_still_be_asked_to_park() {
        // The header enabled Park for any live session; the daemon refuses a
        // busy one and the page shows its reason. The menu keeps that rule.
        let running = SessionState::Running {
            turn: TurnId::new(),
        };
        assert!(actions(&running, false).contains(&(MenuAction::Park, true)));
        assert!(actions(&running, false).contains(&(MenuAction::Stop, true)));
    }

    #[test]
    fn a_parked_session_cannot_park_but_can_stop() {
        let rows = actions(&SessionState::Parked, false);
        assert!(rows.contains(&(MenuAction::Park, false)));
        assert!(rows.contains(&(MenuAction::Stop, true)));
    }

    #[test]
    fn a_stopped_session_offers_resume_in_parks_place() {
        let failed = SessionState::Failed { reason: "x".into() };
        assert_eq!(actions(&failed, true)[2], (MenuAction::Resume, true));
        assert!(actions(&failed, true).contains(&(MenuAction::Stop, true)));
        let rows = actions(&SessionState::Stopped, true);
        assert_eq!(rows[2], (MenuAction::Resume, true));
        assert!(!rows.iter().any(|(a, _)| *a == MenuAction::Park));
        assert!(rows.contains(&(MenuAction::Stop, false)));
        assert!(rows.contains(&(MenuAction::StopTree, true)));
    }

    #[test]
    fn only_the_stops_and_remove_are_destructive() {
        for row in entries(&SessionState::Idle, true, ForkOffer::Ready) {
            assert_eq!(
                row.action.destructive(),
                matches!(
                    row.action,
                    MenuAction::Stop | MenuAction::StopTree | MenuAction::Remove
                ),
                "{:?}",
                row.action
            );
        }
    }

    #[test]
    fn the_lifecycle_rows_explain_themselves() {
        use MenuAction::*;
        for action in [Park, Resume, Fork, Stop, StopTree, Remove] {
            let (title, body) = action.explanation().expect("a lifecycle row has a tooltip");
            assert!(!title.is_empty() && title.len() < 40, "{action:?}");
            // Two or three plain sentences.
            let sentences = body.matches(". ").count() + 1;
            assert!((2..=3).contains(&sentences), "{action:?}: {sentences}");
            assert!(!body.contains('\u{2014}'), "no em dashes: {action:?}");
        }
        assert!(EditLabel.explanation().is_none());
        assert!(EditPlugins.explanation().is_none());
    }

    #[test]
    fn groups_put_the_stops_last_under_their_own_hairline() {
        let rows = entries(&SessionState::Idle, true, ForkOffer::Ready);
        let groups: Vec<u8> = rows.iter().map(|e| e.action.group()).collect();
        assert_eq!(groups, [0, 0, 1, 1, 2, 2, 2]);
    }

    /// A settled top-level session that has finished a turn.
    fn forkable(state: SessionState) -> SessionRow {
        let id = SessionId::new();
        SessionRow {
            id,
            parent: None,
            root: id,
            depth: 0,
            project: None,
            worktree: None,
            cwd: "/".into(),
            harness: fleet_core::model::HarnessRef::new(fleet_core::model::HarnessKind::Claude),
            model: None,
            reasoning_effort: None,
            speed: fleet_core::SessionSpeed::Normal,
            permission_mode: fleet_core::model::PermissionMode::Ask,
            endpoint: None,
            native_sign_in: false,
            title: "t".into(),
            state,
            created_at: fleet_core::Timestamp(0),
            last_active_at: fleet_core::Timestamp(0),
            tab_order: 0,
            hidden: false,
            pinned: false,
            focus: false,
            background: Vec::new(),
            handoff: None,
            has_native: true,
            native_key: 0,
            has_history: true,
            awaits_plan: false,
            unanswered_plan: None,
            last_turn_failed: false,
            last_turn_sign_in: None,
            silent: false,
            interrupted: None,
        }
    }

    #[test]
    fn fork_is_ready_for_a_settled_session_with_history() {
        for state in [
            SessionState::Idle,
            SessionState::Parked,
            SessionState::Stopped,
        ] {
            let row = forkable(state);
            assert_eq!(fork_offer(&row, true, Some(true)), ForkOffer::Ready);
            // A harness the catalog does not list yet: the daemon decides.
            assert_eq!(fork_offer(&row, true, None), ForkOffer::Ready);
        }
        // It sits right after Park or Resume, available.
        let rows: Vec<_> = entries(&SessionState::Stopped, false, ForkOffer::Ready)
            .iter()
            .map(|e| (e.action, e.enabled))
            .collect();
        assert_eq!(
            rows[2..4],
            [(MenuAction::Resume, true), (MenuAction::Fork, true)]
        );
    }

    #[test]
    fn fork_is_hidden_where_the_daemon_never_forks() {
        let row = forkable(SessionState::Idle);
        assert_eq!(fork_offer(&row, false, Some(true)), ForkOffer::Hidden);
        let delegate = SessionRow {
            parent: Some(SessionId::new()),
            ..forkable(SessionState::Idle)
        };
        assert_eq!(fork_offer(&delegate, true, Some(true)), ForkOffer::Hidden);
        let closed = SessionRow {
            hidden: true,
            ..forkable(SessionState::Idle)
        };
        assert_eq!(fork_offer(&closed, true, Some(true)), ForkOffer::Hidden);
        let rows = actions(&SessionState::Idle, false);
        assert!(!rows.iter().any(|(a, _)| *a == MenuAction::Fork));
    }

    #[test]
    fn fork_is_disabled_with_the_reason_when_it_cannot_run_now() {
        let blocked = |row: &SessionRow, harness: Option<bool>| match fork_offer(row, true, harness)
        {
            ForkOffer::Blocked(why) => why,
            other => panic!("{other:?}"),
        };
        let idle = forkable(SessionState::Idle);
        assert!(blocked(&idle, Some(false)).contains("cannot fork"));
        let running = forkable(SessionState::Running {
            turn: TurnId::new(),
        });
        assert!(blocked(&running, Some(true)).contains("turn is running"));
        let starting = forkable(SessionState::Starting);
        assert!(blocked(&starting, Some(true)).contains("starting"));
        let fresh = SessionRow {
            has_history: false,
            ..forkable(SessionState::Idle)
        };
        assert!(blocked(&fresh, Some(true)).contains("no turn has finished"));
        let no_native = SessionRow {
            has_native: false,
            native_key: 0,
            ..forkable(SessionState::Stopped)
        };
        assert!(blocked(&no_native, Some(true)).contains("no turn has finished"));

        // The row stays, dimmed, and its tooltip gives the reason.
        let why = blocked(&running, Some(true));
        let rows = entries(&running.state, false, ForkOffer::Blocked(why));
        let fork = rows
            .iter()
            .find(|e| e.action == MenuAction::Fork)
            .expect("a blocked Fork is still shown");
        assert!(!fork.enabled);
        assert_eq!(fork.explanation(), Some(("Fork this session", why)));
    }

    #[test]
    fn remove_is_last_and_available_in_every_state() {
        for state in [
            SessionState::Idle,
            SessionState::Parked,
            SessionState::Stopped,
            SessionState::Running {
                turn: TurnId::new(),
            },
        ] {
            for has_children in [false, true] {
                let rows = actions(&state, has_children);
                assert_eq!(rows.last(), Some(&(MenuAction::Remove, true)), "{state:?}");
            }
        }
    }
}
