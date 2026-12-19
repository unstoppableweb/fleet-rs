//! The new-session picker behind a tab bar's "+": harness, model, thinking
//! effort, permissions, and the worktree's closed tabs to reopen.
//!
//! The model and the effort are [`Dropdown`]s over what the daemon listed for
//! the chosen harness (`list_harnesses`): the model dropdown has a "Default"
//! row and, on native routes, a text entry for an id nobody listed. The effort dropdown offers
//! the levels the chosen model accepts and is disabled, with the reason, when
//! the harness or the model has no such setting.

use compact_str::CompactString;
use fleet_core::capabilities::SelectChoice;
use fleet_core::endpoint::GOOGLE_ACCOUNT_RISK_NOTICE;
use fleet_core::model::{HarnessKind, HarnessRef, PermissionMode};
use fleet_core::{EndpointId, SessionId, WorktreeId};
use gpui::{
    AppContext as _, ClickEvent, Context, DismissEvent, Entity, EventEmitter, FocusHandle,
    Focusable, InteractiveElement as _, IntoElement, ParentElement as _, Render, SharedString,
    StatefulInteractiveElement as _, Styled as _, Subscription, Window, div,
    prelude::FluentBuilder as _, px,
};

use crate::actions::OVERLAY_CONTEXT;
use crate::bridge::{Action, ConnState, NewSession, NewSessionRoute};
use crate::model::{HarnessCatalog, HarnessEntry, effort_label, family_label, is_antigravity};
use crate::state::{AppState, NewSessionDefaults};
use crate::ui::text_input::Cancel;
use crate::ui::{
    Button, ButtonSize, ButtonVariant, Choice, Dropdown, DropdownEvent, DropdownOption, IconName,
    InlineNote, MenuItem, MenuSurface, NoteTone, Notice, NoticeIntent, TAB_BAR_HEIGHT,
    menu_divider, menu_label, space,
};

/// Width of the new-session picker.
pub(super) const PICKER_WIDTH: f32 = 320.0;
/// Width of a dropdown's menu inside the picker (the field is the picker less
/// its padding).
const DROPDOWN_WIDTH: f32 = PICKER_WIDTH - 2.0 * 8.0 - 8.0;

/// The permission modes the picker offers, with short labels (the composer
/// footer's mode chip uses the same ones).
pub(super) const PERMISSIONS: [(PermissionMode, &str); 4] = [
    (PermissionMode::Ask, "Ask"),
    (PermissionMode::AcceptEdits, "Accept edits"),
    (PermissionMode::Plan, "Plan"),
    (PermissionMode::FullAccess, "Full access"),
];

/// The picker.
pub(super) struct NewSessionMenu {
    state: Entity<AppState>,
    worktree: WorktreeId,
    harness: HarnessRef,
    permission: PermissionMode,
    model_menu: Entity<Dropdown>,
    select_menu: Entity<Dropdown>,
    select_label: Option<SharedString>,
    select_choices: Vec<SelectChoice>,
    select: Option<SelectChoice>,
    select_daemon: Option<crate::bridge::DaemonId>,
    effort_menu: Entity<Dropdown>,
    /// The chosen model (`None`: the harness default).
    model: Option<SharedString>,
    endpoint: Option<EndpointId>,
    /// The chosen effort (`None`: the model's default).
    effort: Option<SharedString>,
    agents: Vec<CompactString>,
    /// Which catalog (and whether the scripted harness is offered) the
    /// dropdowns were last told about: an unrelated state change leaves
    /// them alone.
    synced: Option<(u64, bool, bool)>,
    focus: FocusHandle,
    _subs: Vec<Subscription>,
}

impl EventEmitter<DismissEvent> for NewSessionMenu {}

impl Focusable for NewSessionMenu {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl NewSessionMenu {
    /// A picker for `worktree`, starting from the last choice.
    pub(super) fn new(
        state: Entity<AppState>,
        worktree: WorktreeId,
        cx: &mut Context<'_, Self>,
    ) -> Self {
        let (defaults, agents) = state.update(cx, |s, cx| {
            s.list_closed_tabs(worktree, cx);
            // The models of a harness the daemon has since refreshed.
            s.refresh_harnesses(cx);
            (s.new_session.clone(), s.model.acp_agents())
        });
        let model_menu = cx.new(|cx| {
            Dropdown::new("new-session-model", cx)
                .with_default_row("Default")
                .with_custom_entry("Custom model id", "e.g. a newer model", cx)
                .menu_width(DROPDOWN_WIDTH)
        });
        let select_menu = cx.new(|cx| {
            Dropdown::new("new-session-select", cx)
                .with_default_row("Default")
                .menu_width(DROPDOWN_WIDTH)
        });
        let effort_menu = cx.new(|cx| {
            Dropdown::new("new-session-effort", cx)
                .with_default_row("Default")
                .leading(IconName::Brain)
                .menu_width(DROPDOWN_WIDTH)
        });
        let subs = vec![
            cx.observe(&state, |this, state, cx| {
                let seen = {
                    let s = state.read(cx);
                    (s.harnesses_rev, s.dev_harnesses, s.can_offer_select())
                };
                if this.synced != Some(seen) {
                    this.sync(cx);
                }
                cx.notify();
            }),
            cx.subscribe(&model_menu, |this, _, event: &DropdownEvent, cx| {
                let DropdownEvent::Changed(value) = event;
                this.model.clone_from(value);
                this.sync(cx);
            }),
            cx.subscribe(&select_menu, |this, _, event: &DropdownEvent, cx| {
                let DropdownEvent::Changed(value) = event;
                this.select = value
                    .as_ref()
                    .and_then(|key| key.parse::<usize>().ok())
                    .and_then(|index| this.select_choices.get(index).cloned());
                this.sync(cx);
            }),
            cx.subscribe(&effort_menu, |this, _, event: &DropdownEvent, cx| {
                let DropdownEvent::Changed(value) = event;
                this.effort.clone_from(value);
                this.sync(cx);
            }),
        ];
        let mut menu = Self {
            state,
            worktree,
            harness: defaults.harness,
            permission: defaults.permission_mode,
            model_menu,
            select_menu,
            select_label: None,
            select_choices: Vec::new(),
            select: None,
            select_daemon: None,
            effort_menu,
            model: (!defaults.model.is_empty()).then(|| defaults.model.into()),
            endpoint: defaults.endpoint,
            effort: (!defaults.effort.is_empty()).then(|| defaults.effort.into()),
            agents,
            synced: None,
            focus: cx.focus_handle(),
            _subs: subs,
        };
        menu.sync(cx);
        menu
    }

    /// Opens the `which` ("model" or "effort") dropdown, as a click on it
    /// would (the headless harness).
    #[cfg(feature = "headless")]
    pub(super) fn open_menu(
        &mut self,
        which: &str,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) {
        let menu = if which == "effort" {
            &self.effort_menu
        } else {
            &self.model_menu
        };
        menu.update(cx, |dropdown, cx| dropdown.open(window, cx));
    }

    /// Makes the dropdowns say what the catalog offers for the chosen
    /// harness and model. Quiet when nothing changed.
    fn sync(&mut self, cx: &mut Context<'_, Self>) {
        let mut rows = Vec::new();
        let mut choices = Vec::new();
        let mut route_changed = false;
        let view = {
            let s = self.state.read(cx);
            let can_select = s.can_offer_select();
            self.synced = Some((s.harnesses_rev, s.dev_harnesses, can_select));
            // The remembered harness may not exist on this daemon (or only
            // as the scripted one): start from one that does.
            if let Some(first) = fallback_harness(&self.harness, &s.harnesses, s.dev_harnesses) {
                self.harness = first;
                route_changed = true;
                self.model = None;
                self.effort = None;
            }
            let endpoint = s.harnesses.default_endpoint(&self.harness);
            let entry = s.harnesses.entry_for_session(&self.harness, endpoint);
            let options = entry
                .filter(|_| can_select)
                .map_or(&[][..], |entry| entry.select_options.as_slice());
            for option in options {
                for value in &option.values {
                    let label = if options.len() == 1 {
                        value.name.clone()
                    } else {
                        format!("{}: {}", option.name, value.name)
                    };
                    rows.push(DropdownOption::new(rows.len().to_string(), label));
                    choices.push(SelectChoice {
                        id: option.id.clone(),
                        value: value.id.clone(),
                    });
                }
            }
            let daemon = s.harnesses.select_source.map(|source| source.daemon);
            route_changed |= self.select_daemon != daemon;
            route_changed |= endpoint != self.endpoint;
            self.select_daemon = daemon;
            if route_changed {
                self.select = None;
            }
            self.select_label = match options {
                _ if rows.is_empty() => None,
                [option] => Some(option.name.clone().into()),
                _ => Some("Second model".into()),
            };
            if (endpoint.is_some() || endpoint != self.endpoint)
                && let Some(model) = &self.model
                && entry.and_then(|entry| entry.model(model)).is_none()
            {
                self.model = None;
            }
            self.endpoint = endpoint;
            PickerView::of(entry, s.harnesses.is_loaded(), self.model.as_deref())
        };

        // An effort the new model does not take is dropped.
        if let Some(effort) = &self.effort
            && !view.efforts.iter().any(|o| o.value == *effort)
        {
            self.effort = None;
        }
        let (model, effort) = (self.model.clone(), self.effort.clone());
        let allow_custom = self.endpoint.is_none();
        self.model_menu.update(cx, |dropdown, cx| {
            dropdown.set_options(view.models, cx);
            dropdown.set_default_hint(view.default_model, cx);
            dropdown.set_custom_entry_enabled(allow_custom, cx);
            dropdown.set_disabled(view.model_off, cx);
            dropdown.set_value(model, cx);
        });
        let selected = choices
            .iter()
            .position(|choice| Some(choice) == self.select.as_ref());
        if selected.is_none() && self.state.read(cx).picker_ready() {
            self.select = None;
        }
        self.select_menu.update(cx, |dropdown, cx| {
            if route_changed || choices != self.select_choices {
                dropdown.close(cx);
            }
            dropdown.set_options(rows, cx);
            dropdown.set_value(selected.map(|index| index.to_string().into()), cx);
        });
        self.select_choices = choices;
        self.effort_menu.update(cx, |dropdown, cx| {
            dropdown.set_options(view.efforts, cx);
            dropdown.set_default_hint(view.default_effort, cx);
            dropdown.set_disabled(view.effort_off, cx);
            dropdown.set_value(effort, cx);
        });
    }

    fn pick_harness(&mut self, harness: HarnessRef, cx: &mut Context<'_, Self>) {
        if self.harness != harness {
            self.harness = harness;
            self.select = None;
            self.select_menu.update(cx, Dropdown::close);
            // A model id and an effort belong to one harness's vocabulary.
            self.model = None;
            self.effort = None;
            self.sync(cx);
            cx.notify();
        }
    }

    fn can_start(&self, cx: &gpui::App) -> bool {
        let state = self.state.read(cx);
        state.picker_ready() && (self.select.is_none() || !state.harnesses_failed)
    }

    fn start(&mut self, cx: &mut Context<'_, Self>) {
        if !self.can_start(cx) {
            return;
        }
        if self
            .state
            .read(cx)
            .session_disabled_reason(self.worktree)
            .is_some()
        {
            return;
        }
        self.sync(cx);
        let model = self.model.as_ref().map(ToString::to_string);
        // An effort the dropdown is not offering (disabled) is not sent.
        let effort = self
            .effort
            .as_ref()
            .filter(|_| self.effort_menu.read(cx).disabled().is_none())
            .map(ToString::to_string);
        let route = match self.endpoint {
            Some(endpoint) => NewSessionRoute::Profile(endpoint),
            None if is_antigravity(&self.harness) => NewSessionRoute::Native,
            None => NewSessionRoute::Default,
        };
        let source = self.state.read(cx).harnesses.select_source;
        let choice = NewSession {
            worktree: self.worktree,
            harness: self.harness.clone(),
            route,
            select: source.zip(self.select.clone()).map(Box::new),
            model: model.clone().map(Into::into),
            reasoning_effort: effort.clone().map(Into::into),
            permission_mode: Some(selected_permission(
                self.offered_permissions(cx),
                self.permission,
            )),
        };
        let defaults = NewSessionDefaults {
            harness: self.harness.clone(),
            model: model.unwrap_or_default(),
            endpoint: self.endpoint,
            effort: effort.unwrap_or_default(),
            permission_mode: self.permission,
        };
        self.state.update(cx, |s, cx| {
            s.new_session = defaults;
            s.act(Action::CreateSession(choice), cx);
        });
        cx.emit(DismissEvent);
    }

    fn offered_permissions<'a>(&self, cx: &'a gpui::App) -> &'a [PermissionMode] {
        self.state
            .read(cx)
            .harnesses
            .entry_for_session(&self.harness, self.endpoint)
            .filter(|entry| single_mode_acp(entry))
            .map_or(&[], |entry| entry.caps.permission_modes.as_slice())
    }

    fn reopen(&mut self, id: SessionId, cx: &mut Context<'_, Self>) {
        self.state.update(cx, |s, cx| {
            s.act(
                Action::SetHidden {
                    session: id,
                    hidden: false,
                },
                cx,
            );
            s.select_session(id);
            cx.notify();
        });
        cx.emit(DismissEvent);
    }

    /// What the harness chips offer: the daemon's list (the scripted `fake`
    /// harness only when the launch option asks), else, before it has
    /// answered, what the model already knows of.
    fn harnesses(&self, cx: &Context<'_, Self>) -> Vec<(HarnessRef, SharedString)> {
        let state = self.state.read(cx);
        let mut out: Vec<(HarnessRef, SharedString)> = state
            .harnesses
            .choices(state.dev_harnesses)
            .map(|e| {
                let label = if e.unavailable_reason.is_some() {
                    format!("{} (unavailable)", e.label)
                } else {
                    e.label.clone()
                };
                (e.harness.clone(), SharedString::from(label))
            })
            .collect();
        if !state.harnesses.is_loaded() {
            out = vec![
                (
                    HarnessRef::new(HarnessKind::Claude),
                    family_label(HarnessKind::Claude).into(),
                ),
                (
                    HarnessRef::new(HarnessKind::Codex),
                    family_label(HarnessKind::Codex).into(),
                ),
            ];
            for agent in &self.agents {
                out.push((
                    HarnessRef {
                        kind: HarnessKind::Acp,
                        agent: Some(agent.clone()),
                    },
                    SharedString::from(agent.to_string()),
                ));
            }
            if state.dev_harnesses {
                out.push((
                    HarnessRef::new(HarnessKind::Fake),
                    family_label(HarnessKind::Fake).into(),
                ));
            }
        }
        out
    }

    /// Closed top-level tabs of the worktree: the daemon's list, else the
    /// model's.
    fn closed(&self, cx: &Context<'_, Self>) -> Vec<(SessionId, SharedString)> {
        let s = self.state.read(cx);
        let mut closed: Vec<(SessionId, SharedString)> = match &s.closed_tabs {
            Some((w, rows)) if *w == self.worktree => rows
                .iter()
                .map(|r| (r.id, SharedString::from(r.title.to_string())))
                .collect(),
            _ => Vec::new(),
        };
        for row in s.model.closed_tabs(self.worktree) {
            if closed.iter().all(|(id, _)| *id != row.id) {
                closed.push((row.id, SharedString::from(row.title.to_string())));
            }
        }
        closed.sort_by_key(|(id, _)| *id);
        closed
    }
}

/// The harness to start from when `current` (the last choice, remembered) is
/// not on offer: the first listed harness that does not require an explicit
/// choice. `None` while the daemon has not answered, when `current` is listed,
/// or when there is no automatic fallback.
fn fallback_harness(
    current: &HarnessRef,
    catalog: &HarnessCatalog,
    dev: bool,
) -> Option<HarnessRef> {
    if !catalog.is_loaded() || catalog.choices(dev).any(|e| e.harness == *current) {
        return None;
    }
    catalog
        .choices(dev)
        .find(|entry| {
            entry.antigravity_preset
                != Some(fleet_core::endpoint::AntigravityPreset::AutoRegistered)
        })
        .map(|entry| entry.harness.clone())
}

/// What the two dropdowns show for one harness and model: a pure function of
/// the catalog, so what is offered, and why a control is off, is testable.
#[derive(Debug, PartialEq)]
pub(super) struct PickerView {
    pub(super) models: Vec<DropdownOption>,
    pub(super) default_model: Option<SharedString>,
    /// Why the model dropdown is off.
    pub(super) model_off: Option<SharedString>,
    pub(super) efforts: Vec<DropdownOption>,
    pub(super) default_effort: Option<SharedString>,
    /// Why the effort dropdown is off.
    pub(super) effort_off: Option<SharedString>,
}

impl PickerView {
    /// The view for `entry` (the harness, if the daemon listed it) with
    /// `model` chosen (`None`: the default). `loaded`: the daemon has
    /// answered `list_harnesses` at all.
    pub(super) fn of(entry: Option<&HarnessEntry>, loaded: bool, model: Option<&str>) -> Self {
        let Some(entry) = entry else {
            // Nothing known about this harness. Before the daemon answers the
            // model can still be typed; the effort waits for it.
            return Self {
                models: Vec::new(),
                default_model: None,
                model_off: None,
                efforts: Vec::new(),
                default_effort: None,
                effort_off: Some(
                    if loaded {
                        "This harness has no thinking-effort setting"
                    } else {
                        "Waiting for fleetd to list what this harness offers"
                    }
                    .into(),
                ),
            };
        };
        let models = model_options(entry);
        let efforts = entry.efforts(model);
        let effort_off = if !entry.caps.reasoning_effort {
            Some(format!("{} has no thinking-effort setting", entry.label))
        } else if efforts.is_empty() {
            // The model the session will run: the one chosen, else the default.
            let running = match model {
                Some(id) => entry.model(id),
                None => entry.default_model(),
            };
            Some(match running {
                Some(m) => format!("{} has no thinking-effort setting", m.name),
                None if model.is_none() => format!(
                    "fleetd lists no thinking-effort levels for {}; pick a model first",
                    entry.label
                ),
                None => "This model has no thinking-effort setting".to_owned(),
            })
        } else {
            None
        };
        let chosen = model
            .and_then(|m| entry.model(m))
            .or_else(|| entry.default_model());
        Self {
            models,
            default_model: entry
                .default_model()
                .map(|m| SharedString::from(m.name.clone())),
            model_off: (!entry.caps.model_select)
                .then(|| SharedString::from(format!("{} does not switch models", entry.label))),
            efforts: efforts
                .iter()
                .map(|level| DropdownOption::new(level.to_string(), effort_label(level)))
                .collect(),
            default_effort: chosen
                .and_then(|m| m.default_effort.as_deref())
                .map(|level| SharedString::from(effort_label(level))),
            effort_off: effort_off.map(SharedString::from),
        }
    }
}

/// The model rows of a harness: the name, the id as a hint when it says more
/// than the name, the description in a tooltip.
pub(super) fn model_options(entry: &HarnessEntry) -> Vec<DropdownOption> {
    entry
        .models
        .iter()
        .map(|m| {
            let mut option = DropdownOption::new(m.id.to_string(), m.name.clone());
            if !m.id.eq_ignore_ascii_case(&m.name) {
                option = option.hint(m.id.to_string());
            }
            if !m.description.is_empty() {
                option = option.detail(m.description.clone());
            }
            option
        })
        .collect()
}

impl Render for NewSessionMenu {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let closed = self.closed(cx);
        // A daemon that has answered and offers the chosen harness nothing
        // (it lists none at all) has nothing to start.
        let disabled = self
            .state
            .read(cx)
            .session_disabled_reason(self.worktree)
            .map(str::to_owned);
        let startable = disabled.is_none() && self.can_start(cx) && {
            let s = self.state.read(cx);
            !s.harnesses.is_loaded()
                || s.harnesses
                    .choices(s.dev_harnesses)
                    .any(|e| e.harness == self.harness)
        };
        let harness_chips = self
            .harnesses(cx)
            .into_iter()
            .enumerate()
            .map(|(ix, (h, label))| {
                let mut chip =
                    Choice::new(("harness", ix), label, h == self.harness).on_click(cx.listener({
                        let h = h.clone();
                        move |this, _: &ClickEvent, _, cx| this.pick_harness(h.clone(), cx)
                    }));
                if h.kind == HarnessKind::Acp {
                    chip = chip.mono();
                }
                chip
            });
        let offered = self.offered_permissions(cx).to_vec();
        let selected = selected_permission(&offered, self.permission);
        let fixed = (offered.len() == 1)
            .then(|| PERMISSIONS.iter().find(|(mode, _)| *mode == selected))
            .flatten()
            .map(|(_, label)| *label);
        let permission_chips = PERMISSIONS
            .iter()
            .enumerate()
            .filter(|(_, (mode, _))| offered.is_empty() || offered.contains(mode))
            .map(|(ix, (mode, label))| {
                let mode = *mode;
                Choice::new(("permission", ix), *label, mode == selected).on_click(cx.listener(
                    move |this, _: &ClickEvent, _, cx| {
                        this.permission = mode;
                        cx.notify();
                    },
                ))
            });
        let chips = |chips: Vec<Choice>| {
            div()
                .flex()
                .flex_row()
                .flex_wrap()
                .gap(px(6.))
                .px(px(space::INLINE))
                .children(chips)
        };
        let fields = div()
            .flex()
            .flex_col()
            .child(menu_label("Harness", cx))
            .child(chips(harness_chips.collect()))
            .child(menu_label("Model", cx))
            .child(div().px(px(space::INLINE)).child(self.model_menu.clone()))
            .when_some(self.select_label.clone(), |fields, label| {
                fields
                    .child(menu_label(label, cx))
                    .child(div().px(px(space::INLINE)).child(self.select_menu.clone()))
            })
            .child(menu_label("Thinking effort", cx))
            .child(div().px(px(space::INLINE)).child(self.effort_menu.clone()))
            .child(menu_label("Permissions", cx))
            .child(match fixed {
                Some(label) => div().px(px(space::INLINE)).child(label),
                None => chips(permission_chips.collect()),
            });
        let state = self.state.read(cx);
        let retry = state.harnesses_failed && matches!(state.conn, ConnState::Connected(_));
        let start = div()
            .flex_none()
            .w_full()
            .flex()
            .flex_col()
            .items_end()
            .gap(px(space::INLINE))
            .p(px(space::INLINE))
            .child(
                Button::new("start-session", "Start session")
                    .variant(ButtonVariant::Primary)
                    .size(ButtonSize::Compact)
                    .disabled(!startable)
                    .tooltip(disabled)
                    .on_click(cx.listener(|this, _, _, cx| this.start(cx))),
            )
            .when(retry, |footer| {
                footer.child(
                    Notice::new(NoticeIntent::Destructive, "Could not load harnesses").trailing(
                        Button::new("retry-harnesses", "Retry")
                            .size(ButtonSize::Compact)
                            .variant(ButtonVariant::Secondary)
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.state.update(cx, AppState::refresh_harnesses);
                            })),
                    ),
                )
            });
        let closed = (!closed.is_empty()).then(|| {
            div()
                .flex()
                .flex_col()
                .child(menu_divider(window, cx))
                .child(menu_label("Closed tabs", cx))
                .children(closed.into_iter().enumerate().map(|(ix, (id, title))| {
                    MenuItem::new(("closed", ix), title)
                        .icon(IconName::RotateCcw)
                        .on_click(cx.listener(move |this, _, _, cx| this.reopen(id, cx)))
                }))
        });
        let menu = MenuSurface::new(PICKER_WIDTH);
        let menu = if self.endpoint.is_some() && is_antigravity(&self.harness) {
            let height = window.viewport_size().height - px(TAB_BAR_HEIGHT + space::INLINE);
            menu.max_height(height)
                .child(
                    div()
                        .id("new-session-options")
                        .min_h_0()
                        .overflow_y_scroll()
                        .child(fields)
                        .child(div().px(px(space::INLINE)).child(InlineNote::new(
                            NoteTone::Warning,
                            GOOGLE_ACCOUNT_RISK_NOTICE,
                        )))
                        .children(closed),
                )
                .child(start)
        } else {
            menu.child(fields).child(start).children(closed)
        };
        div()
            .key_context(OVERLAY_CONTEXT)
            .track_focus(&self.focus)
            .on_action(cx.listener(|_, _: &Cancel, _, cx| cx.emit(DismissEvent)))
            .child(menu)
    }
}

pub(super) fn single_mode_acp(entry: &HarnessEntry) -> bool {
    let single = entry.caps.permission_modes.len() == 1;
    entry.harness.kind == HarnessKind::Acp && single
}

fn selected_permission(offered: &[PermissionMode], remembered: PermissionMode) -> PermissionMode {
    if offered.contains(&remembered) {
        remembered
    } else {
        offered.first().copied().unwrap_or(remembered)
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::Capabilities;
    use fleet_core::capabilities::ModelInfo;
    use fleet_protocol::HarnessInfo;

    use super::*;

    #[test]
    fn auto_registered_antigravity_never_becomes_the_picker_fallback() {
        let acp = r#"{"kind":"acp","capabilities":{},"agents":[{"id":"antigravity","display_name":"Antigravity","capabilities":{},"antigravity_preset":"auto_registered"}]}"#;
        let list = |rest| {
            HarnessCatalog::from_list(
                serde_json::from_str(&format!("[{acp}{rest}]")).unwrap(),
                true,
            )
        };
        let current = HarnessRef::new(HarnessKind::Claude);
        let codex = HarnessRef::new(HarnessKind::Codex);
        let antigravity = HarnessRef {
            kind: HarnessKind::Acp,
            agent: Some("antigravity".into()),
        };
        let mixed = list(r#",{"kind":"codex","capabilities":{}}"#);
        assert_eq!(fallback_harness(&current, &mixed, false), Some(codex));
        let only = list("");
        assert_eq!(fallback_harness(&current, &only, false), None);
        assert!(only.entry(&antigravity).is_some());
        assert_eq!(fallback_harness(&antigravity, &mixed, false), None);
    }

    fn catalog_of(kinds: &[HarnessKind]) -> HarnessCatalog {
        HarnessCatalog::from_list(
            kinds
                .iter()
                .map(|&kind| HarnessInfo {
                    kind,
                    agents: Vec::new(),
                    effort_levels: Vec::new(),
                    default_agent: None,
                    capabilities: Capabilities::default(),
                    models: Vec::new(),
                })
                .collect(),
            true,
        )
    }

    #[test]
    fn a_remembered_harness_the_daemon_does_not_list_falls_back_to_the_first_listed() {
        let catalog = catalog_of(&[HarnessKind::Claude, HarnessKind::Codex]);
        let codex = HarnessRef::new(HarnessKind::Codex);
        assert_eq!(fallback_harness(&codex, &catalog, false), None, "listed");
        // The remembered one is gone from this daemon.
        let gone = HarnessRef {
            kind: HarnessKind::Acp,
            agent: Some("gemini".into()),
        };
        assert_eq!(
            fallback_harness(&gone, &catalog, false),
            Some(HarnessRef::new(HarnessKind::Claude))
        );
        // The scripted harness is offered only with the launch option.
        let fake = HarnessRef::new(HarnessKind::Fake);
        let with_fake = catalog_of(&[HarnessKind::Fake, HarnessKind::Claude]);
        assert_eq!(fallback_harness(&fake, &with_fake, true), None);
        assert_eq!(
            fallback_harness(&fake, &with_fake, false),
            Some(HarnessRef::new(HarnessKind::Claude))
        );
    }

    #[test]
    fn nothing_changes_before_the_daemon_answers_or_when_it_lists_nothing() {
        let gone = HarnessRef::new(HarnessKind::Codex);
        assert_eq!(
            fallback_harness(&gone, &HarnessCatalog::default(), false),
            None
        );
        assert_eq!(fallback_harness(&gone, &catalog_of(&[]), false), None);
    }

    fn entry(model_select: bool, effort: bool) -> HarnessEntry {
        let levels = ["low", "high"];
        HarnessEntry {
            select_options: Vec::new(),
            unavailable_reason: None,
            antigravity_preset: None,
            harness: HarnessRef::new(HarnessKind::Claude),
            effort_levels: Vec::new(),
            label: "Claude".to_owned(),
            caps: Capabilities {
                model_select,
                reasoning_effort: effort,
                ..Capabilities::default()
            },
            models: vec![
                ModelInfo::new("opus", "Opus")
                    .describe("Best for hard tasks")
                    .with_efforts(levels)
                    .default_model(),
                ModelInfo::new("gpt-5-codex", "GPT-5 Codex"),
            ],
        }
    }

    fn values(options: &[DropdownOption]) -> Vec<&str> {
        options.iter().map(|o| o.value.as_ref()).collect()
    }

    #[test]
    fn models_come_from_the_harness_with_ids_as_hints_only_when_they_differ() {
        let view = PickerView::of(Some(&entry(true, true)), true, None);
        assert_eq!(values(&view.models), ["opus", "gpt-5-codex"]);
        assert_eq!(view.models[0].hint, None, "the id is the name, lowercased");
        assert_eq!(view.models[1].hint.as_deref(), Some("gpt-5-codex"));
        assert_eq!(
            view.models[0].detail.as_deref(),
            Some("Best for hard tasks")
        );
        assert_eq!(view.default_model.as_deref(), Some("Opus"));
        assert_eq!(view.model_off, None);
    }

    #[test]
    fn efforts_are_the_chosen_models_and_default_to_the_default_models() {
        let e = entry(true, true);
        let view = PickerView::of(Some(&e), true, None);
        assert_eq!(values(&view.efforts), ["low", "high"]);
        assert_eq!(view.efforts[0].label.as_ref(), "Low");
        assert_eq!(view.effort_off, None);
        // A model with no effort setting turns the control off, saying why.
        let view = PickerView::of(Some(&e), true, Some("gpt-5-codex"));
        assert!(view.efforts.is_empty(), "no levels to offer");
        assert_eq!(
            view.effort_off.as_deref(),
            Some("GPT-5 Codex has no thinking-effort setting")
        );
    }

    #[test]
    fn a_harness_that_cannot_set_either_turns_the_controls_off_with_a_reason() {
        let view = PickerView::of(Some(&entry(false, false)), true, None);
        assert_eq!(
            view.model_off.as_deref(),
            Some("Claude does not switch models")
        );
        assert_eq!(
            view.effort_off.as_deref(),
            Some("Claude has no thinking-effort setting")
        );
    }

    #[test]
    fn before_the_daemon_answers_the_effort_waits_and_the_model_can_still_be_typed() {
        let view = PickerView::of(None, false, None);
        assert!(view.models.is_empty() && view.model_off.is_none());
        assert_eq!(
            view.effort_off.as_deref(),
            Some("Waiting for fleetd to list what this harness offers")
        );
        // Answered, but without this harness: it has nothing to offer.
        let view = PickerView::of(None, true, None);
        assert_eq!(
            view.effort_off.as_deref(),
            Some("This harness has no thinking-effort setting")
        );
    }

    /// What `fleet harnesses --json` prints from a fresh daemon: Claude as a
    /// current build answers (scrubbed from a real run), and Codex as it
    /// answers once `model/list` has been read (its levels are per model, and
    /// it names no harness-wide set).
    const LIST_HARNESSES: &str = r#"[
      {"kind":"claude",
       "capabilities":{"model_select":true,"reasoning_effort":true,"resume":true,"plugins":true},
       "models":[
         {"id":"opus","name":"Opus","description":"Best for everyday, complex tasks","is_default":true,
          "efforts":["low","medium","high","xhigh","max"]},
         {"id":"sonnet","name":"Sonnet","description":"Efficient for routine tasks",
          "efforts":["low","medium","high","xhigh","max"]},
         {"id":"haiku","name":"Haiku","description":"Fastest for quick answers"}],
       "effort_levels":["low","medium","high","xhigh","max"]},
      {"kind":"codex",
       "capabilities":{"model_select":true,"reasoning_effort":true,"resume":true,"plugins":true},
       "models":[
         {"id":"gpt-5-codex","name":"GPT-5 Codex","description":"Tuned for coding","is_default":true,
          "efforts":["low","medium","high"],"default_effort":"medium"},
         {"id":"gpt-5-mini","name":"GPT-5 mini","efforts":["minimal","low","medium"]}]}
    ]"#;

    fn realistic() -> HarnessCatalog {
        let list: Vec<HarnessInfo> = serde_json::from_str(LIST_HARNESSES).unwrap();
        HarnessCatalog::from_list(list, true)
    }

    #[test]
    fn a_current_daemons_answer_fills_both_dropdowns_for_claude_and_codex() {
        let catalog = realistic();
        let claude = catalog
            .entry(&HarnessRef::new(HarnessKind::Claude))
            .expect("claude is listed");
        let view = PickerView::of(Some(claude), true, None);
        assert_eq!(values(&view.models), ["opus", "sonnet", "haiku"]);
        assert_eq!(view.default_model.as_deref(), Some("Opus"));
        assert_eq!(view.model_off, None);
        // "Default" is usable: it is Opus's levels.
        assert_eq!(
            values(&view.efforts),
            ["low", "medium", "high", "xhigh", "max"]
        );
        assert_eq!(view.effort_off, None);
        // A model without an effort setting turns the control off, saying so.
        let haiku = PickerView::of(Some(claude), true, Some("haiku"));
        assert_eq!(haiku.efforts.len(), 0);
        assert_eq!(
            haiku.effort_off.as_deref(),
            Some("Haiku has no thinking-effort setting")
        );

        let codex = catalog
            .entry(&HarnessRef::new(HarnessKind::Codex))
            .expect("codex is listed");
        let view = PickerView::of(Some(codex), true, None);
        assert_eq!(values(&view.models), ["gpt-5-codex", "gpt-5-mini"]);
        assert_eq!(view.default_model.as_deref(), Some("GPT-5 Codex"));
        assert_eq!(values(&view.efforts), ["low", "medium", "high"]);
        assert_eq!(view.default_effort.as_deref(), Some("Medium"));
        assert_eq!(view.effort_off, None);
        let mini = PickerView::of(Some(codex), true, Some("gpt-5-mini"));
        assert_eq!(values(&mini.efforts), ["minimal", "low", "medium"]);
    }

    #[test]
    fn default_keeps_its_effort_levels_when_no_listed_model_is_the_default() {
        // Claude before the CLI reported its models, or Codex's own set: no
        // model is flagged, but the harness has a fixed set.
        let mut claude = entry(true, true);
        claude.models.iter_mut().for_each(|m| m.is_default = false);
        claude.effort_levels = vec!["low".into(), "high".into(), "max".into()];
        let view = PickerView::of(Some(&claude), true, None);
        assert_eq!(values(&view.efforts), ["low", "high", "max"]);
        assert_eq!(view.effort_off, None, "usable with Default selected");
        // A typed-in model with no listed levels gets the harness's set too.
        claude.models.clear();
        let view = PickerView::of(Some(&claude), true, Some("claude-next"));
        assert_eq!(values(&view.efforts), ["low", "high", "max"]);
    }

    #[test]
    fn a_daemon_that_lists_nothing_leaves_effort_off_with_the_reason_but_not_for_lack_of_support() {
        let list: Vec<HarnessInfo> = serde_json::from_str(
            r#"[{"kind":"claude","capabilities":{"model_select":true,"reasoning_effort":true}}]"#,
        )
        .unwrap();
        let catalog = HarnessCatalog::from_list(list, true);
        let claude = catalog
            .entry(&HarnessRef::new(HarnessKind::Claude))
            .unwrap();
        let view = PickerView::of(Some(claude), true, None);
        assert!(view.models.is_empty() && view.efforts.is_empty());
        assert!(
            view.effort_off
                .as_deref()
                .is_some_and(|r| r.contains("lists no thinking-effort levels")),
            "{:?}",
            view.effort_off
        );
        // A harness that really has no effort support says that instead.
        let no_effort = PickerView::of(Some(&entry(true, false)), true, None);
        assert_eq!(
            no_effort.effort_off.as_deref(),
            Some("Claude has no thinking-effort setting")
        );
    }
}

#[cfg(all(test, feature = "headless"))]
mod route_contract {
    use fleet_core::Capabilities;
    use fleet_core::capabilities::ModelInfo;
    use fleet_protocol::response::{RoutedCatalog, RoutedCatalogs};
    use fleet_protocol::{CreateSession, HarnessAgentInfo, HarnessInfo};
    use gpui::TestAppContext;

    use super::*;
    use crate::bridge::{DemoWorld, MAILBOX_CAPACITY, Mailbox};
    use crate::model::{ExpandDefaults, Model};

    fn check_start_before_refresh(cx: &mut TestAppContext, routed: bool) {
        let endpoint = EndpointId::new();
        let displayed_endpoint = routed.then_some(endpoint);
        let catalog = |default_endpoint| {
            HarnessCatalog::from_list(
                vec![HarnessInfo {
                    kind: HarnessKind::Acp,
                    agents: vec![HarnessAgentInfo {
                        select_options: Vec::new(),
                        unavailable_reason: None,
                        antigravity_preset: Some(fleet_core::endpoint::AntigravityPreset::Explicit),
                        id: "antigravity".into(),
                        display_name: "Antigravity".into(),
                        capabilities: Capabilities {
                            model_select: true,
                            ..Capabilities::default()
                        },
                        models: vec![ModelInfo::new("native-only", "Native")],
                        effort_levels: Vec::new(),
                        routed_catalogs: Some(RoutedCatalogs {
                            shared_models: false,
                            default_endpoint,
                            routes: vec![RoutedCatalog {
                                select_options: Vec::new(),
                                endpoint,
                                models: vec![ModelInfo::new("routed-only", "Routed")],
                                reasoning_effort: false,
                            }],
                        }),
                    }],
                    default_agent: None,
                    capabilities: Capabilities::default(),
                    models: Vec::new(),
                    effort_levels: Vec::new(),
                }],
                true,
            )
        };
        let snapshot = DemoWorld::new(4).snapshot();
        let worktree = snapshot.worktrees[0].worktree.id;
        let state = cx.new(|cx| {
            let mut state = AppState::new(
                cx,
                Mailbox::new(MAILBOX_CAPACITY),
                ExpandDefaults::default(),
                true,
            );
            state.model = Model::from_snapshot(snapshot, ExpandDefaults::default());
            state.conn = crate::bridge::ConnState::Connected(crate::bridge::demo_daemon_summary());
            state.harnesses = catalog(displayed_endpoint);
            state.new_session.harness = HarnessRef {
                kind: HarnessKind::Acp,
                agent: Some("antigravity".into()),
            };
            state
        });
        let picker = cx.new(|cx| NewSessionMenu::new(state.clone(), worktree, cx));
        let selected = if routed { "routed-only" } else { "native-only" };
        picker.update(cx, |picker, cx| {
            picker.model = Some(selected.into());
            picker.start(cx);
        });
        state.update(cx, |state, cx| {
            state.harnesses = catalog((!routed).then_some(endpoint));
            state.harnesses_rev += 1;
            cx.notify();
            let [Action::CreateSession(choice)] = state.sent.as_slice() else {
                panic!("expected a session request");
            };
            let request = CreateSession::from(choice.clone());
            assert_eq!(request.model.as_deref(), Some(selected));
            assert_eq!(
                (request.endpoint, request.no_endpoint),
                (displayed_endpoint, !routed),
                "the request must use the picker route, not the daemon default"
            );
        });
    }

    #[gpui::test]
    fn picker_route_keeps_the_validated_profile_before_refresh(cx: &mut TestAppContext) {
        check_start_before_refresh(cx, true);
    }

    #[gpui::test]
    fn picker_route_keeps_the_explicit_native_choice_before_refresh(cx: &mut TestAppContext) {
        check_start_before_refresh(cx, false);
    }
}
