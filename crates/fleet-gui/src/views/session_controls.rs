//! The composer footer's harness, model, thinking-effort, speed and permission-mode
//! controls: dropdown chips over what the session's harness offers.
//!
//! Choosing writes the session's settings through the daemon
//! (`update_session_settings`). A model, effort or speed lands before the next turn
//! and never touches a running one, and those menus say so. A permission mode
//! reaches the agent at once when it can switch in place (even mid-turn);
//! full access on a session not started in it restarts the agent before the
//! next message, which that menu says. The chips show what the daemon says
//! the session is set to, so a change the daemon refused leaves the old value
//! showing.
//!
//! A control that cannot be used is shown disabled with the reason as its
//! tooltip: the harness has no such setting, the model has no effort levels,
//! the session has ended, or the daemon predates the change.

use compact_str::CompactString;
use fleet_core::handoff::PendingHandoff;
use fleet_core::model::{HarnessRef, PermissionMode};
use fleet_core::{Change, SessionId, SessionSpeed};
use gpui::{
    AppContext as _, Context, Entity, InteractiveElement as _, IntoElement, ParentElement as _,
    Render, SharedString, StatefulInteractiveElement as _, Styled as _, Subscription, Window, div,
    prelude::FluentBuilder as _, px,
};

use super::new_session::single_mode_acp;
use crate::bridge::Action;
use crate::model::{HarnessCatalog, HarnessEntry, SessionRow, family_label};
use crate::state::AppState;
use crate::theme::Theme;
use crate::ui::{
    Dropdown, DropdownEvent, DropdownHeader, DropdownOption, DropdownSide, DropdownStyle, Icon,
    IconName, IconSize, Tooltip, space,
};

mod handoff;
use handoff::{
    HandoffView, edit_busy, handoff_off, handoff_state_off, harness_pick, harness_value,
    pending_effort_pick, pending_model_pick, returns, target_endpoint,
};

/// Menu width of the footer dropdowns.
const MENU_WIDTH: f32 = 260.0;
/// The line at the bottom of the model, effort and speed menus.
const APPLIES: &str = "Takes effect with the next message";
/// The line at the bottom of the permission-mode menu.
const MODE_APPLIES: &str = "Takes effect now when the agent can switch";
/// The tooltip of the full-access row: the one mode that may need a restart.
const FULL_ACCESS_DETAIL: &str = "Everything is auto-approved. A session not started in full access restarts its agent before the next message.";

/// What the chips show and allow, for one session: a pure function of the
/// session row and the daemon's catalog.
#[derive(Debug, PartialEq)]
pub(super) struct ControlsView {
    /// The harness the model menu names: its mark and name.
    pub(super) header: DropdownHeader,
    pub(super) models: Vec<DropdownOption>,
    pub(super) default_model: Option<SharedString>,
    pub(super) model_value: Option<SharedString>,
    pub(super) model_off: Option<SharedString>,
    pub(super) efforts: Vec<DropdownOption>,
    pub(super) default_effort: Option<SharedString>,
    pub(super) effort_value: Option<SharedString>,
    pub(super) effort_off: Option<SharedString>,
    pub(super) modes: Vec<DropdownOption>,
    fixed_mode: bool,
    pub(super) mode_value: SharedString,
    pub(super) mode_off: Option<SharedString>,
    pub(super) speed_visible: bool,
    pub(super) speeds: Vec<DropdownOption>,
    pub(super) speed_value: SharedString,
    pub(super) speed_off: Option<SharedString>,
    pub(super) speed_footer: SharedString,
}

impl ControlsView {
    #[cfg(test)]
    pub(super) fn of(session: &SessionRow, catalog: &HarnessCatalog) -> Self {
        Self::of_busy(session, catalog, None)
    }

    /// The chips, with the pending-model chip waiting while `busy`.
    pub(super) fn of_busy(
        session: &SessionRow,
        catalog: &HarnessCatalog,
        busy: Option<&'static str>,
    ) -> Self {
        let entry = catalog.entry_for_session(&session.harness, session.endpoint);
        let fixed_mode = entry.is_some_and(single_mode_acp);
        let picker = super::new_session::PickerView::of(
            entry,
            catalog.is_loaded(),
            session.model.as_deref(),
        );
        // Reasons that hold for both controls come first.
        let both_off: Option<SharedString> =
            if !catalog.can_update_sessions() && catalog.is_loaded() {
                Some("This fleetd cannot change a session's model or effort; update it".into())
            } else if session.kind().is_ended() {
                Some("This session has ended".into())
            } else if !catalog.is_loaded() {
                Some("Waiting for fleetd".into())
            } else {
                None
            };
        let ultra =
            ultrafast_available(entry, session.model.as_deref(), session.endpoint.is_none());
        let unavailable = session.speed == SessionSpeed::Ultrafast && !ultra;
        let model_picker = session.pending_handoff().map(|pending| {
            let endpoint = target_endpoint(session, catalog, &pending.harness);
            let entry = catalog.entry_for_session(&pending.harness, endpoint);
            super::new_session::PickerView::of(entry, catalog.is_loaded(), pending.model.as_deref())
        });
        let (harness, model, model_entry, model_off) = match session.pending_handoff() {
            Some(pending) => (
                &pending.harness,
                pending.model.as_deref(),
                catalog.entry_for_session(
                    &pending.harness,
                    target_endpoint(session, catalog, &pending.harness),
                ),
                handoff_off(session, catalog, busy),
            ),
            None => (
                &session.harness,
                session.model.as_deref(),
                entry,
                both_off.clone(),
            ),
        };
        // While a handoff is pending, the effort chip, like the model chip,
        // edits the new harness's choice, never the current session's.
        let pending_effort = session.pending_handoff().map(|p| {
            (
                p.reasoning_effort.as_deref(),
                handoff_off(session, catalog, busy),
            )
        });
        let (efforts, default_effort, effort_value, effort_off) =
            match (&model_picker, pending_effort) {
                (Some(target), Some((value, off))) => (
                    target.efforts.clone(),
                    target.default_effort.clone(),
                    value.map(|e| e.to_owned().into()),
                    off.or_else(|| target.effort_off.clone()),
                ),
                _ => (
                    picker.efforts.clone(),
                    picker.default_effort.clone(),
                    session
                        .reasoning_effort
                        .as_deref()
                        .map(|e| e.to_owned().into()),
                    both_off.clone().or_else(|| picker.effort_off.clone()),
                ),
            };
        let (models, default_model, picker_model_off) = model_picker.map_or(
            (picker.models, picker.default_model, picker.model_off),
            |target| (target.models, target.default_model, target.model_off),
        );
        Self {
            speed_visible: catalog.can_set_speed() && entry.is_some_and(|e| e.caps.speed),
            speeds: [SessionSpeed::Normal, SessionSpeed::Fast, SessionSpeed::Ultrafast]
                .into_iter()
                .filter(|speed| *speed != SessionSpeed::Ultrafast || ultra)
                .map(|speed| DropdownOption::new(speed.as_str(), speed_label(speed)))
                .collect(),
            speed_value: if unavailable { "Ultra fast (unavailable)" } else { session.speed.as_str() }.into(),
            speed_off: session.kind().is_ended().then(|| "This session has ended".into()),
            speed_footer: if session.model.is_none() {
                "Choose a model to check Ultra fast availability. Takes effect with the next message"
            } else if unavailable {
                "Ultra fast is no longer advertised for this model and account; choose Normal or Fast"
            } else {
                APPLIES
            }.into(),
            header: DropdownHeader {
                harness: harness.clone(),
                name: harness_name(harness, model_entry).into(),
            },
            models,
            default_model,
            model_value: model.map(|id| id.to_owned().into()),
            model_off: model_off.or(picker_model_off),
            efforts,
            default_effort,
            effort_value,
            effort_off,
            modes: mode_options(entry, session.permission_mode, fixed_mode),
            fixed_mode,
            mode_value: mode_value(session.permission_mode).into(),
            mode_off: mode_off(session, catalog),
        }
    }
}

/// Native account metadata only speaks for the selected catalog model.
fn ultrafast_available(entry: Option<&HarnessEntry>, model: Option<&str>, native: bool) -> bool {
    native
        && entry.is_some_and(|entry| {
            entry.caps.speed
                && model
                    .and_then(|id| entry.model(id))
                    .is_some_and(|model| model.speed_levels.contains(&SessionSpeed::Ultrafast))
        })
}

const fn speed_label(speed: SessionSpeed) -> &'static str {
    match speed {
        SessionSpeed::Normal => "Normal",
        SessionSpeed::Fast => "Fast",
        SessionSpeed::Ultrafast => "Ultra fast",
    }
}

fn speed_of(value: &str) -> Option<SessionSpeed> {
    [
        SessionSpeed::Normal,
        SessionSpeed::Fast,
        SessionSpeed::Ultrafast,
    ]
    .into_iter()
    .find(|speed| speed.as_str() == value)
}

/// Why the permission-mode chip cannot be used, if it cannot.
fn mode_off(session: &SessionRow, catalog: &HarnessCatalog) -> Option<SharedString> {
    if session.kind().is_ended() {
        Some("This session has ended".into())
    } else if !catalog.is_loaded() {
        Some("Waiting for fleetd".into())
    } else if !catalog.can_switch_modes() {
        Some("This fleetd cannot change a session's permission mode; update it".into())
    } else {
        None
    }
}

/// The modes the chip offers: those the harness lists (all of them when it
/// does not say, or the daemon did not list it), and always the one in force
/// so the chip can show it.
fn mode_options(
    entry: Option<&HarnessEntry>,
    current: PermissionMode,
    fixed_mode: bool,
) -> Vec<DropdownOption> {
    if fixed_mode {
        return Vec::new();
    }
    let offered = entry.map_or(&[][..], |e| e.caps.permission_modes.as_slice());
    super::new_session::PERMISSIONS
        .iter()
        .filter(|(mode, _)| {
            let listed = offered.is_empty() || offered.contains(mode);
            listed || *mode == current
        })
        .map(|(mode, label)| {
            let option = DropdownOption::new(mode_value(*mode), *label);
            if *mode == PermissionMode::FullAccess {
                option.detail(FULL_ACCESS_DETAIL)
            } else {
                option
            }
        })
        .collect()
}

/// A mode's dropdown value (its wire name).
const fn mode_value(mode: PermissionMode) -> &'static str {
    match mode {
        PermissionMode::Ask => "ask",
        PermissionMode::AcceptEdits => "accept_edits",
        PermissionMode::Plan => "plan",
        PermissionMode::FullAccess => "full_access",
    }
}

/// The mode a dropdown value stands for.
fn mode_of(value: &str) -> Option<PermissionMode> {
    super::new_session::PERMISSIONS
        .iter()
        .map(|(mode, _)| *mode)
        .find(|mode| mode_value(*mode) == value)
}

fn harness_name(harness: &HarnessRef, entry: Option<&HarnessEntry>) -> String {
    entry.map_or_else(
        || match &harness.agent {
            Some(agent) => agent.to_string(),
            None => family_label(harness.kind).to_owned(),
        },
        |e| e.label.clone(),
    )
}

/// A change to a session's settings: for each, unchanged, a value or back to
/// the default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SettingsChange {
    pub(super) model: Change<CompactString>,
    pub(super) effort: Change<CompactString>,
}

/// The change a model pick makes: the new model and, when the effort in force
/// is not one the new model takes, the effort back to its default in the same
/// step.
pub(super) fn model_change(
    entry: Option<&HarnessEntry>,
    current_effort: Option<&str>,
    picked: Option<&str>,
) -> SettingsChange {
    let drop_effort = match (entry, current_effort) {
        (Some(entry), Some(effort)) => !entry.efforts(picked).iter().any(|l| l == effort),
        _ => false,
    };
    SettingsChange {
        model: Change::of(picked.map(CompactString::from)),
        effort: if drop_effort {
            Change::Reset
        } else {
            Change::Keep
        },
    }
}

/// Everything [`ControlsView::of`] reads, as of the last time the chips were
/// told: while a state change leaves all of it as it was, rebuilding the
/// options and labels would produce the same chips, so it is skipped.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SyncKey {
    session: SessionId,
    /// [`AppState::harnesses_rev`]: which catalog.
    catalog: u64,
    harness: HarnessRef,
    model: Option<CompactString>,
    effort: Option<CompactString>,
    mode: PermissionMode,
    speed: SessionSpeed,
    endpoint: Option<fleet_core::EndpointId>,
    native_sign_in: bool,
    ended: bool,
    dev: bool,
    handoff_off: Option<&'static str>,
    busy: Option<&'static str>,
    pending: Option<PendingHandoff>,
    returning: bool,
    background_count: usize,
    tooltip_tasks: Vec<(
        fleet_core::background::BackgroundKind,
        fleet_core::Timestamp,
        bool,
    )>,
}

impl SyncKey {
    fn of(
        session: &SessionRow,
        catalog: u64,
        dev: bool,
        harnesses: &HarnessCatalog,
        busy: Option<&'static str>,
    ) -> Self {
        Self {
            session: session.id,
            catalog,
            harness: session.harness.clone(),
            model: session.model.clone(),
            effort: session.reasoning_effort.clone(),
            mode: session.permission_mode,
            speed: session.speed,
            endpoint: session.endpoint,
            native_sign_in: session.native_sign_in,
            ended: session.kind().is_ended(),
            dev,
            handoff_off: handoff_state_off(session),
            busy,
            pending: session.pending_handoff().cloned(),
            returning: returns(session, harnesses),
            background_count: session.background.len(),
            tooltip_tasks: tooltip_tasks(session).collect(),
        }
    }

    /// Whether `session` and `catalog` are what this key was made of (no
    /// allocation: it runs on every state change).
    fn is(
        &self,
        session: &SessionRow,
        catalog: u64,
        dev: bool,
        harnesses: &HarnessCatalog,
        busy: Option<&'static str>,
    ) -> bool {
        self.session == session.id
            && self.catalog == catalog
            && self.model == session.model
            && self.effort == session.reasoning_effort
            && self.mode == session.permission_mode
            && self.speed == session.speed
            && self.endpoint == session.endpoint
            && self.native_sign_in == session.native_sign_in
            && self.ended == session.kind().is_ended()
            && self.harness == session.harness
            && self.dev == dev
            && self.handoff_off == handoff_state_off(session)
            && self.busy == busy
            && self.pending.as_ref() == session.pending_handoff()
            && self.returning == returns(session, harnesses)
            && self.background_count == session.background.len()
            && self
                .tooltip_tasks
                .iter()
                .copied()
                .eq(tooltip_tasks(session))
    }
}

/// What the tooltip's background summary is made of (kinds, start times
/// and whether the pending force covers each task; never descriptions),
/// while a handoff is pending.
fn tooltip_tasks(
    session: &SessionRow,
) -> impl Iterator<
    Item = (
        fleet_core::background::BackgroundKind,
        fleet_core::Timestamp,
        bool,
    ),
> + '_ {
    let pending = session.pending_handoff();
    session
        .background
        .iter()
        .filter(move |_| pending.is_some())
        .map(move |task| {
            let covered = pending.is_some_and(|p| p.covers_task(task));
            (task.kind, task.started_at, covered)
        })
}

#[cfg(feature = "headless")]
thread_local! {
    static WARNING_BOUNDS: std::cell::Cell<Option<gpui::Bounds<gpui::Pixels>>> = const { std::cell::Cell::new(None) };
}

fn warning_icon(body: SharedString, ink: gpui::Hsla) -> impl IntoElement {
    let icon = div()
        .id("session-handoff-warning")
        .flex_none()
        .size(px(IconSize::Sm.px()))
        .tooltip(Tooltip::rich("Harness change pending", body))
        .child(
            Icon::new(IconName::TriangleAlert)
                .size(IconSize::Sm)
                .color(ink),
        );
    #[cfg(feature = "headless")]
    let icon = icon.relative().child(
        gpui::canvas(
            |bounds, _, _| WARNING_BOUNDS.set(Some(bounds)),
            |_, (), _, _| {},
        )
        .absolute()
        .top_0()
        .left_0()
        .size_full(),
    );
    icon
}

/// The controls.
pub struct SessionControls {
    state: Entity<AppState>,
    harness_menu: Entity<Dropdown>,
    handoff_tooltip: Option<SharedString>,
    model_menu: Entity<Dropdown>,
    effort_menu: Entity<Dropdown>,
    mode_menu: Entity<Dropdown>,
    fixed_mode: bool,
    speed_menu: Entity<Dropdown>,
    speed_visible: bool,
    synced: Option<SyncKey>,
    _subs: Vec<Subscription>,
}

impl SessionControls {
    /// The warning icon's bounds in a headless frame, for testing the real hover.
    #[cfg(feature = "headless")]
    pub(crate) fn take_warning_bounds() -> Option<gpui::Bounds<gpui::Pixels>> {
        WARNING_BOUNDS.take()
    }

    /// Controls over `state`'s open session.
    pub fn new(state: Entity<AppState>, cx: &mut Context<'_, Self>) -> Self {
        let harness_menu = cx.new(|cx| {
            Dropdown::new("session-harness", cx)
                .style(DropdownStyle::Chip)
                .side(DropdownSide::Above)
                .menu_width(MENU_WIDTH)
        });
        let model_menu = cx.new(|cx| {
            Dropdown::new("session-model", cx)
                .style(DropdownStyle::Chip)
                .side(DropdownSide::Above)
                .with_default_row("Default")
                .with_custom_entry("Custom model id", "e.g. a newer model", cx)
                .menu_width(MENU_WIDTH)
        });
        let effort_menu = cx.new(|cx| {
            Dropdown::new("session-effort", cx)
                .style(DropdownStyle::Chip)
                .side(DropdownSide::Above)
                .with_default_row("Default")
                .leading(IconName::Brain)
                .menu_width(MENU_WIDTH)
        });
        let mode_menu = cx.new(|cx| {
            Dropdown::new("session-mode", cx)
                .style(DropdownStyle::Chip)
                .side(DropdownSide::Above)
                .menu_width(MENU_WIDTH)
        });
        let speed_menu = cx.new(|cx| {
            Dropdown::new("session-speed", cx)
                .style(DropdownStyle::Chip)
                .side(DropdownSide::Above)
                .menu_width(MENU_WIDTH)
        });
        let subs = vec![
            cx.observe(&state, |this, _, cx| this.sync(cx)),
            cx.subscribe(&harness_menu, |this, _, event: &DropdownEvent, cx| {
                if let DropdownEvent::Changed(Some(value)) = event {
                    this.change_harness(value, cx);
                }
            }),
            cx.subscribe(&model_menu, |this, _, event: &DropdownEvent, cx| {
                let DropdownEvent::Changed(value) = event;
                this.change_model(value.as_deref(), cx);
            }),
            cx.subscribe(&effort_menu, |this, _, event: &DropdownEvent, cx| {
                let DropdownEvent::Changed(value) = event;
                this.change_effort(value.as_deref(), cx);
            }),
            cx.subscribe(&speed_menu, |this, _, event: &DropdownEvent, cx| {
                let DropdownEvent::Changed(value) = event;
                this.change_speed(value.as_deref(), cx);
            }),
            cx.subscribe(&mode_menu, |this, _, event: &DropdownEvent, cx| {
                let DropdownEvent::Changed(value) = event;
                this.change_mode(value.as_deref(), cx);
            }),
        ];
        let mut controls = Self {
            state,
            harness_menu,
            handoff_tooltip: None,
            model_menu,
            effort_menu,
            mode_menu,
            fixed_mode: false,
            speed_menu,
            speed_visible: false,
            synced: None,
            _subs: subs,
        };
        controls.sync(cx);
        controls
    }

    /// The named footer dropdown.
    #[cfg(feature = "headless")]
    fn menu(&self, which: &str) -> &Entity<Dropdown> {
        match which {
            "harness" => &self.harness_menu,
            "effort" => &self.effort_menu,
            "mode" => &self.mode_menu,
            "speed" => &self.speed_menu,
            _ => &self.model_menu,
        }
    }

    /// Opens the named footer dropdown as a click would (the headless harness).
    #[cfg(feature = "headless")]
    pub fn open_menu(&mut self, which: &str, window: &mut Window, cx: &mut Context<'_, Self>) {
        let menu = self.menu(which).clone();
        menu.update(cx, |dropdown, cx| dropdown.open(window, cx));
    }

    /// Whether the named footer dropdown is open (the headless harness checks).
    #[cfg(feature = "headless")]
    #[must_use]
    pub fn menu_open(&self, which: &str, cx: &gpui::App) -> bool {
        self.menu(which).read(cx).is_open()
    }

    /// The open session's row, if one is open.
    fn session(&self, cx: &gpui::App) -> Option<SessionRow> {
        let s = self.state.read(cx);
        let slot = s.session.as_ref()?;
        s.model.session(slot.id()).cloned()
    }

    fn sync(&mut self, cx: &mut Context<'_, Self>) {
        let (key, view, handoff, harness_off) = {
            let s = self.state.read(cx);
            let Some(session) = s
                .session
                .as_ref()
                .and_then(|slot| s.model.session(slot.id()))
            else {
                return;
            };
            let busy = edit_busy(s, session.id);
            if self.synced.as_ref().is_some_and(|k| {
                k.is(
                    session,
                    s.harnesses_rev,
                    s.dev_harnesses,
                    &s.harnesses,
                    busy,
                )
            }) {
                return;
            }
            (
                SyncKey::of(
                    session,
                    s.harnesses_rev,
                    s.dev_harnesses,
                    &s.harnesses,
                    busy,
                ),
                ControlsView::of_busy(session, &s.harnesses, busy),
                HandoffView::of(session, &s.harnesses, s.dev_harnesses),
                handoff_off(session, &s.harnesses, busy),
            )
        };
        self.synced = Some(key);
        self.handoff_tooltip = handoff.tooltip;
        self.speed_visible = view.speed_visible;
        self.harness_menu.update(cx, |d, cx| {
            d.set_options(handoff.options, cx);
            d.set_trigger_choice(handoff.current, cx);
            d.set_disabled(harness_off, cx);
            d.set_warning(handoff.warning, cx);
        });
        self.speed_menu.update(cx, |d, cx| {
            d.set_options(view.speeds, cx);
            d.set_disabled(view.speed_off, cx);
            d.set_footer(Some(view.speed_footer), cx);
            d.set_value(Some(view.speed_value), cx);
        });
        self.model_menu.update(cx, |d, cx| {
            d.set_header(Some(view.header), cx);
            d.set_options(view.models, cx);
            d.set_default_hint(view.default_model, cx);
            d.set_disabled(view.model_off, cx);
            d.set_footer(Some(APPLIES.into()), cx);
            d.set_value(view.model_value, cx);
        });
        self.effort_menu.update(cx, |d, cx| {
            d.set_options(view.efforts, cx);
            d.set_default_hint(view.default_effort, cx);
            d.set_disabled(view.effort_off, cx);
            d.set_footer(Some(APPLIES.into()), cx);
            d.set_value(view.effort_value, cx);
        });
        self.fixed_mode = view.fixed_mode;
        self.mode_menu.update(cx, |d, cx| {
            if self.fixed_mode {
                d.close(cx);
                return;
            }
            d.set_options(view.modes, cx);
            d.set_disabled(view.mode_off, cx);
            d.set_footer(Some(MODE_APPLIES.into()), cx);
            d.set_value(Some(view.mode_value), cx);
        });
        cx.notify();
    }

    fn change_harness(&mut self, picked: &str, cx: &mut Context<'_, Self>) {
        let Some(session) = self.session(cx) else {
            return;
        };
        let state = self.state.read(cx);
        if handoff_off(&session, &state.harnesses, edit_busy(state, session.id)).is_some() {
            return;
        }
        let target = if harness_value(&session.harness) == picked {
            Some(session.harness.clone())
        } else {
            state
                .harnesses
                .choices(state.dev_harnesses)
                .find(|entry| harness_value(&entry.harness) == picked)
                .map(|entry| entry.harness.clone())
        };
        let Some(harness) = target else {
            return;
        };
        // Stopping background work needs the person's yes to the warning.
        if harness != session.harness && !session.background.is_empty() {
            self.state.update(cx, |state, cx| {
                state.confirm_handoff(session.id, harness, cx);
            });
        } else if let Some(action) = harness_pick(&session, &harness, false) {
            self.state.update(cx, |state, cx| state.act(action, cx));
        }
    }

    fn change_model(&mut self, picked: Option<&str>, cx: &mut Context<'_, Self>) {
        let Some(session) = self.session(cx) else {
            return;
        };
        let state = self.state.read(cx);
        let catalog = &state.harnesses;
        if let Some(action) = pending_model_pick(&session, catalog, picked) {
            if handoff_off(&session, catalog, edit_busy(state, session.id)).is_none() {
                self.state.update(cx, |state, cx| state.act(action, cx));
            }
            return;
        }
        let SettingsChange { model, effort } = {
            model_change(
                catalog.entry_for_session(&session.harness, session.endpoint),
                session.reasoning_effort.as_deref(),
                picked,
            )
        };
        self.state.update(cx, |s, cx| {
            s.act(
                Action::SetSessionSettings {
                    session: session.id,
                    model,
                    effort,
                    permission_mode: None,
                    speed: None,
                },
                cx,
            );
        });
    }

    fn change_effort(&mut self, picked: Option<&str>, cx: &mut Context<'_, Self>) {
        let Some(session) = self.session(cx) else {
            return;
        };
        let state = self.state.read(cx);
        if let Some(action) = pending_effort_pick(&session, picked) {
            if handoff_off(&session, &state.harnesses, edit_busy(state, session.id)).is_none() {
                self.state.update(cx, |state, cx| state.act(action, cx));
            }
            return;
        }
        self.state.update(cx, |s, cx| {
            s.act(
                Action::SetSessionSettings {
                    session: session.id,
                    model: Change::Keep,
                    effort: Change::of(picked.map(CompactString::from)),
                    permission_mode: None,
                    speed: None,
                },
                cx,
            );
        });
    }

    fn change_speed(&mut self, picked: Option<&str>, cx: &mut Context<'_, Self>) {
        let Some(session) = self.session(cx) else {
            return;
        };
        let Some(speed) = picked.and_then(speed_of) else {
            return;
        };
        if speed == session.speed || !self.speed_visible {
            return;
        }
        self.state.update(cx, |s, cx| {
            s.act(
                Action::SetSessionSettings {
                    session: session.id,
                    model: Change::Keep,
                    effort: Change::Keep,
                    permission_mode: None,
                    speed: Some(speed),
                },
                cx,
            );
        });
    }

    fn change_mode(&mut self, picked: Option<&str>, cx: &mut Context<'_, Self>) {
        if self.fixed_mode {
            return;
        }
        let Some(session) = self.session(cx) else {
            return;
        };
        let Some(mode) = picked.and_then(mode_of) else {
            return;
        };
        if mode == session.permission_mode {
            return;
        }
        self.state.update(cx, |s, cx| {
            s.act(
                Action::SetSessionSettings {
                    session: session.id,
                    model: Change::Keep,
                    effort: Change::Keep,
                    permission_mode: Some(mode),
                    speed: None,
                },
                cx,
            );
        });
    }
}

impl Render for SessionControls {
    fn render(&mut self, _: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let ink = cx.global::<Theme>().fg_warning;
        let mode = (!self.fixed_mode).then(|| self.mode_menu.clone());
        div()
            .min_w_0()
            .flex()
            .flex_row()
            .flex_wrap()
            .items_center()
            .gap(px(space::INLINE))
            .child(self.harness_menu.clone())
            .when_some(self.handoff_tooltip.clone(), |d, body| {
                d.child(warning_icon(body, ink))
            })
            .child(self.model_menu.clone())
            .child(self.effort_menu.clone())
            .when(self.speed_visible, |d| d.child(self.speed_menu.clone()))
            .children(mode)
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::Capabilities;
    use fleet_core::SessionId;
    use fleet_core::capabilities::ModelInfo;
    use fleet_core::model::{HarnessKind, PermissionMode, SessionState};
    use fleet_protocol::HarnessInfo;

    use super::*;

    fn catalog(can_update: bool) -> HarnessCatalog {
        catalog_with(can_update, Vec::new()).with_mode_switching(can_update)
    }

    fn catalog_with(can_update: bool, modes: Vec<PermissionMode>) -> HarnessCatalog {
        HarnessCatalog::from_list(
            vec![HarnessInfo {
                kind: HarnessKind::Claude,
                agents: Vec::new(),
                effort_levels: Vec::new(),
                default_agent: None,
                capabilities: Capabilities {
                    model_select: true,
                    reasoning_effort: true,
                    permission_modes: modes,
                    ..Capabilities::default()
                },
                models: vec![
                    ModelInfo::new("opus", "Opus")
                        .with_efforts(["low", "high"])
                        .default_model(),
                    ModelInfo::new("haiku", "Haiku"),
                ],
            }],
            can_update,
        )
    }

    fn session(model: Option<&str>, effort: Option<&str>, state: SessionState) -> SessionRow {
        SessionRow {
            id: SessionId::new(),
            parent: None,
            root: SessionId::new(),
            depth: 0,
            project: None,
            worktree: None,
            cwd: "/".into(),
            harness: HarnessRef::new(HarnessKind::Claude),
            model: model.map(Into::into),
            reasoning_effort: effort.map(Into::into),
            speed: SessionSpeed::Normal,
            permission_mode: PermissionMode::Ask,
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

    /// A session on the scripted harness with the dev option off keeps that
    /// harness as a choice while a handoff is pending: picking it cancels.
    #[test]
    fn the_scripted_harness_stays_a_choice_to_cancel_a_pending_handoff() {
        let mut live = session(None, None, SessionState::Idle);
        live.harness = HarnessRef::new(HarnessKind::Fake);
        let none = HarnessCatalog::default();
        let shown = |row: &SessionRow| {
            let view = handoff::HandoffView::of(row, &none, false);
            view.options.iter().any(|o| o.value == view.current.value)
        };
        assert!(!shown(&live), "hidden without the dev option");
        live.handoff = Some(Box::new(fleet_core::handoff::Handoff {
            pending: Some(fleet_core::handoff::PendingHandoff {
                id: fleet_core::ItemId::new(),
                harness: HarnessRef::new(HarnessKind::Codex),
                model: None,
                reasoning_effort: None,
                force: false,
                covers: Vec::new(),
                requested_at: fleet_core::Timestamp(0),
            }),
            ..fleet_core::handoff::Handoff::default()
        }));
        assert!(shown(&live), "kept to cancel the pending handoff");
    }

    /// A covered task replaced by an uncovered one with the same kind and
    /// start time changes the key: the warning's coverage split is redrawn.
    #[test]
    fn the_warning_is_rebuilt_when_task_coverage_changes() {
        use fleet_core::background::{BackgroundKind, BackgroundTask};
        let task = |token: fleet_core::ItemId| {
            let mut t = BackgroundTask::new("build", BackgroundKind::Shell, "x")
                .started(fleet_core::Timestamp(7));
            t.token = Some(token);
            t
        };
        let covered = fleet_core::ItemId::new();
        let mut live = session(None, None, SessionState::Idle);
        live.handoff = Some(Box::new(fleet_core::handoff::Handoff {
            pending: Some(fleet_core::handoff::PendingHandoff {
                id: fleet_core::ItemId::new(),
                harness: HarnessRef::new(fleet_core::model::HarnessKind::Codex),
                model: None,
                reasoning_effort: None,
                force: true,
                covers: vec![covered],
                requested_at: fleet_core::Timestamp(0),
            }),
            ..fleet_core::handoff::Handoff::default()
        }));
        live.background = vec![task(covered)];
        let none = HarnessCatalog::default();
        let key = SyncKey::of(&live, 3, false, &none, None);
        let replaced = SessionRow {
            background: vec![task(fleet_core::ItemId::new())],
            ..live.clone()
        };
        assert!(!key.is(&replaced, 3, false, &none, None));
    }

    #[test]
    fn the_chips_are_rebuilt_only_when_something_they_show_changed() {
        let live = session(Some("opus"), Some("high"), SessionState::Idle);
        let none = HarnessCatalog::default();
        let key = SyncKey::of(&live, 3, false, &none, None);
        assert!(
            key.is(&live, 3, false, &none, None),
            "an unrelated state change: same chips"
        );
        // The title or activity is not on the chips.
        let renamed = SessionRow {
            title: "other".into(),
            ..live.clone()
        };
        assert!(key.is(&renamed, 3, false, &none, None));
        assert!(!key.is(&live, 4, false, &none, None), "a new catalog");
        let other_model = SessionRow {
            model: Some("haiku".into()),
            ..live.clone()
        };
        assert!(!key.is(&other_model, 3, false, &none, None));
        let other_effort = SessionRow {
            reasoning_effort: None,
            ..live.clone()
        };
        assert!(!key.is(&other_effort, 3, false, &none, None));
        let ended = SessionRow {
            state: SessionState::Stopped,
            ..live.clone()
        };
        assert!(
            !key.is(&ended, 3, false, &none, None),
            "an ended session turns the chips off"
        );
        let planning = SessionRow {
            permission_mode: PermissionMode::Plan,
            ..live.clone()
        };
        assert!(
            !key.is(&planning, 3, false, &none, None),
            "a new permission mode"
        );
        // A running turn is not an ending: the chips stay as they were.
        let running = SessionRow {
            state: SessionState::Running {
                turn: fleet_core::TurnId::new(),
            },
            ..live.clone()
        };
        assert!(key.is(&running, 3, false, &none, None));
        assert!(!key.is(
            &session(Some("opus"), Some("high"), SessionState::Idle),
            3,
            false,
            &none,
            None
        ));
    }

    #[test]
    fn a_live_session_shows_its_values_and_both_controls_work() {
        let view = ControlsView::of(
            &session(Some("opus"), Some("high"), SessionState::Idle),
            &catalog(true),
        );
        assert_eq!(
            view.header,
            DropdownHeader {
                harness: HarnessRef::new(HarnessKind::Claude),
                name: "Claude".into(),
            }
        );
        assert_eq!(view.model_value.as_deref(), Some("opus"));
        assert_eq!(view.effort_value.as_deref(), Some("high"));
        assert_eq!((view.model_off, view.effort_off), (None, None));
        assert_eq!(view.efforts.len(), 2);
    }

    #[test]
    fn a_model_without_effort_levels_turns_the_effort_chip_off_with_the_reason() {
        let view = ControlsView::of(
            &session(Some("haiku"), None, SessionState::Idle),
            &catalog(true),
        );
        assert_eq!(view.model_off, None);
        assert_eq!(
            view.effort_off.as_deref(),
            Some("Haiku has no thinking-effort setting")
        );
    }

    #[test]
    fn an_ended_session_and_an_old_daemon_turn_both_off() {
        let ended = ControlsView::of(&session(None, None, SessionState::Stopped), &catalog(true));
        assert_eq!(ended.model_off.as_deref(), Some("This session has ended"));
        assert_eq!(ended.effort_off, ended.model_off);
        let old = ControlsView::of(&session(None, None, SessionState::Idle), &catalog(false));
        assert!(
            old.model_off
                .as_deref()
                .is_some_and(|r| r.contains("cannot change")),
            "{:?}",
            old.model_off
        );
        // Not asked yet: nothing is known, and the chips say they wait.
        let waiting = ControlsView::of(
            &session(None, None, SessionState::Idle),
            &HarnessCatalog::default(),
        );
        assert_eq!(waiting.model_off.as_deref(), Some("Waiting for fleetd"));
    }

    #[test]
    fn switching_to_a_model_that_lacks_the_effort_in_force_resets_it_too() {
        let catalog = catalog(true);
        let entry = catalog.entry(&HarnessRef::new(HarnessKind::Claude));
        assert_eq!(
            model_change(entry, Some("high"), Some("haiku")),
            SettingsChange {
                model: Change::Set("haiku".into()),
                effort: Change::Reset,
            }
        );
        // A model that takes it leaves the effort alone.
        assert_eq!(
            model_change(entry, Some("high"), Some("opus")),
            SettingsChange {
                model: Change::Set("opus".into()),
                effort: Change::Keep,
            }
        );
        // Back to the default model keeps an effort the default model takes.
        assert_eq!(
            model_change(entry, Some("low"), None),
            SettingsChange {
                model: Change::Reset,
                effort: Change::Keep,
            }
        );
        // Nothing in force, nothing to reset.
        assert_eq!(
            model_change(entry, None, Some("haiku")).effort,
            Change::Keep
        );
    }

    fn values(options: &[DropdownOption]) -> Vec<&str> {
        options.iter().map(|o| o.value.as_ref()).collect()
    }

    #[test]
    fn the_mode_chip_shows_the_mode_in_force_and_offers_what_the_harness_does() {
        let mut planning = session(None, None, SessionState::Idle);
        planning.permission_mode = PermissionMode::Plan;
        // A harness that does not say: every mode.
        let view = ControlsView::of(&planning, &catalog(true));
        assert_eq!(view.mode_value.as_ref(), "plan");
        assert_eq!(view.mode_off, None);
        assert_eq!(
            values(&view.modes),
            ["ask", "accept_edits", "plan", "full_access"]
        );
        // Only the listed ones, plus the one in force so it can show.
        let listed = catalog_with(true, vec![PermissionMode::Ask, PermissionMode::FullAccess])
            .with_mode_switching(true);
        let view = ControlsView::of(&planning, &listed);
        assert_eq!(values(&view.modes), ["ask", "plan", "full_access"]);
        // Full access says it may restart the agent.
        let full = view
            .modes
            .iter()
            .find(|o| o.value.as_ref() == "full_access");
        assert!(
            full.and_then(|o| o.detail.as_deref())
                .is_some_and(|d| d.contains("restarts")),
            "{full:?}"
        );
        let single = catalog_with(true, vec![PermissionMode::Ask]);
        let view = ControlsView::of(&planning, &single);
        assert_eq!(values(&view.modes), ["ask", "plan"]);
        // A value goes back to its mode, and nothing else does.
        for (mode, _) in super::super::new_session::PERMISSIONS {
            assert_eq!(mode_of(mode_value(mode)), Some(mode));
        }
        assert_eq!(mode_of("yolo"), None);
    }

    #[test]
    fn the_mode_chip_is_off_for_an_ended_session_an_old_daemon_or_before_the_catalog() {
        let live = session(None, None, SessionState::Idle);
        let ended = ControlsView::of(&session(None, None, SessionState::Stopped), &catalog(true));
        assert_eq!(ended.mode_off.as_deref(), Some("This session has ended"));
        // Can change model and effort, but not the mode.
        let old = ControlsView::of(&live, &catalog_with(true, Vec::new()));
        assert_eq!(old.model_off, None);
        assert!(
            old.mode_off
                .as_deref()
                .is_some_and(|r| r.contains("permission mode")),
            "{:?}",
            old.mode_off
        );
        let waiting = ControlsView::of(&live, &HarnessCatalog::default());
        assert_eq!(waiting.mode_off.as_deref(), Some("Waiting for fleetd"));
    }
}
