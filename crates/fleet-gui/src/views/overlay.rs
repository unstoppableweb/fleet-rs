//! Floating surfaces: a tab's and a sidebar row's context menus, the
//! remove-session, remove-worktree, detach-worktree and remove-project
//! confirmations and the small forms (new worktree, open existing worktree).
//! The new-session picker is `new_session`, the add-project dialog
//! `add_project`.
//!
//! Each is an entity that emits [`DismissEvent`] when it is done; the
//! workspace places it, draws the scrim or the click-away layer behind it and
//! drops it on dismissal. A view that wants one sets
//! [`AppState::overlay`](crate::state::AppState::overlay).

use compact_str::CompactString;
use fleet_core::group::{GroupColor, MAX_GROUP_LABEL_CHARS};
use fleet_core::model::WorktreeState;
use fleet_core::{ProjectId, SessionId, WorktreeGroupId, WorktreeId};
use gpui::{
    AppContext as _, Context, DismissEvent, Entity, EventEmitter, FocusHandle, Focusable,
    InteractiveElement as _, IntoElement, ParentElement as _, Pixels, Point, Render,
    StatefulInteractiveElement as _, Styled as _, Subscription, Window, div, px,
};

use crate::actions::OVERLAY_CONTEXT;
use crate::bridge::Action;
use crate::model::NodeKey;
use crate::state::{AppState, OverlayRequest, PlanDismissal};
use crate::theme::{TextStyle as _, Theme};
use crate::ui::text_input::Cancel;
use crate::ui::{
    AsideRoom, AsideSide, Button, ButtonSize, ButtonVariant, Checkbox, ColorSwatch, Dialog, Field,
    IconName, MenuItem, MenuSurface, TextInput, TextInputEvent, menu_divider, menu_label, space,
};

use super::session_menu::MENU_EDGE;

/// Width of a tab's context menu.
pub(super) const MENU_WIDTH: f32 = 200.0;

pub(super) use super::new_session::NewSessionMenu;

pub(super) fn single_line(placeholder: &str, text: &str, cx: &mut gpui::App) -> Entity<TextInput> {
    cx.new(|cx| {
        let mut input = TextInput::single_line(cx);
        input.set_placeholder(placeholder.to_owned(), cx);
        input.set_text(text, cx);
        input
    })
}

// -- tab menu -----------------------------------------------------------------

/// A tab's context menu: rename, move, close, remove.
pub(super) struct TabMenu {
    state: Entity<AppState>,
    session: SessionId,
    focus: FocusHandle,
}

impl EventEmitter<DismissEvent> for TabMenu {}

impl Focusable for TabMenu {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl TabMenu {
    /// A menu for the tab of `session`.
    pub(super) fn new(
        state: Entity<AppState>,
        session: SessionId,
        cx: &mut Context<'_, Self>,
    ) -> Self {
        Self {
            state,
            session,
            focus: cx.focus_handle(),
        }
    }

    fn run(
        &mut self,
        cx: &mut Context<'_, Self>,
        f: impl FnOnce(&mut AppState, &mut Context<'_, AppState>),
    ) {
        self.state.update(cx, |s, cx| f(s, cx));
        cx.emit(DismissEvent);
    }
}

impl Render for TabMenu {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let id = self.session;
        let (first, last) = {
            let s = self.state.read(cx);
            let tabs: Vec<SessionId> = s
                .model
                .session(id)
                .and_then(|r| r.worktree)
                .map(|w| s.model.tabs(w).map(|t| t.id).collect())
                .unwrap_or_default();
            (tabs.first() == Some(&id), tabs.last() == Some(&id))
        };
        let menu = MenuSurface::new(MENU_WIDTH)
            .child(
                MenuItem::new("tab-rename", "Rename")
                    .icon(IconName::Pencil)
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.run(cx, |s, cx| {
                            s.select_session(id);
                            s.renaming = Some(id);
                            cx.notify();
                        });
                    })),
            )
            .child(
                MenuItem::new("tab-left", "Move left")
                    .icon(IconName::ChevronLeft)
                    .disabled(first)
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.run(cx, |s, cx| s.move_tab(id, -1, cx));
                    })),
            )
            .child(
                MenuItem::new("tab-right", "Move right")
                    .icon(IconName::ChevronRight)
                    .disabled(last)
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.run(cx, |s, cx| s.move_tab(id, 1, cx));
                    })),
            )
            .child(menu_divider(window, cx))
            .child(
                MenuItem::new("tab-close", "Close tab")
                    .icon(IconName::X)
                    .destructive()
                    .hint("Stops it")
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.run(cx, |s, cx| s.close_tab(id, cx));
                    })),
            )
            .child(remove_item("tab-remove", &self.state, id, cx));
        div()
            .key_context(OVERLAY_CONTEXT)
            .track_focus(&self.focus)
            .on_action(cx.listener(|_, _: &Cancel, _, cx| cx.emit(DismissEvent)))
            .child(menu)
    }
}

/// The "Remove…" row of a context menu: it closes the menu and opens the
/// session's removal confirmation.
fn remove_item<V: EventEmitter<DismissEvent>>(
    id: &'static str,
    state: &Entity<AppState>,
    session: SessionId,
    cx: &mut Context<'_, V>,
) -> MenuItem {
    let state = state.clone();
    MenuItem::new(id, "Remove\u{2026}")
        .icon(IconName::Trash2)
        .destructive()
        .on_click(cx.listener(move |_, _, _, cx| {
            // Closed first, so the confirmation is not dropped with the menu.
            cx.emit(DismissEvent);
            state.update(cx, |s, cx| s.request_remove(session, cx));
        }))
}

// -- sidebar row menu ---------------------------------------------------------

/// The groups that can be offered from a worktree row's context menu.
struct RowGroups {
    worktree: WorktreeId,
    project: Option<ProjectId>,
    current: Option<(WorktreeGroupId, bool)>,
    has_groups: bool,
}

struct RowGroupSubmenu {
    current: Option<(WorktreeGroupId, String, bool)>,
    groups: Vec<(WorktreeGroupId, String, GroupColor)>,
}

const GROUP_SUBMENU_WIDTH: f32 = 224.0;

/// Why a row menu's Pin is off: the daemon keeps no pins (no `pins` feature).
pub(super) const PINS_UNSUPPORTED: &str = "Pinning is not supported by this daemon.";

/// Maximum height of the group editor surface. Taller content can scroll
/// inside the viewport-sized limit.
pub(super) const GROUP_EDITOR_MAX_HEIGHT: f32 = 208.0;

/// Natural height of the short row menu: the moves (not on a pinned copy),
/// then the group, pin and remove actions the row has.
pub(super) fn row_menu_height(can_group: bool, key: NodeKey, window: &Window) -> f32 {
    let copy = key.in_pinned_section();
    let node = key.unpinned();
    let actions = [
        can_group && !copy && matches!(node, NodeKey::Worktree(_)),
        matches!(node, NodeKey::Worktree(_) | NodeKey::Session(_)),
        matches!(node, NodeKey::Session(_)),
    ]
    .into_iter()
    .filter(|&has| has)
    .count();
    let moves = if copy { 0 } else { 2 };
    let has_divider = moves > 0 && actions > 0;
    #[expect(
        clippy::cast_precision_loss,
        reason = "a handful of rows, well below f32's exact-integer limit"
    )]
    let row_count = (moves + actions) as f32;
    let divider_height = if has_divider {
        2. * crate::ui::MENU_DIVIDER_MARGIN + f32::from(crate::theme::hairline(window))
    } else {
        0.0
    };
    2. * crate::ui::MENU_PADDING + row_count * crate::ui::MENU_ROW_HEIGHT + divider_height
}

/// A sidebar row's context menu: Move up and Move down, group actions for
/// worktrees when the daemon supports them, Pin or Unpin on a worktree or
/// session, and Remove… on a session. A pinned-section copy has no moves and
/// no group actions.
pub(super) struct RowMenu {
    state: Entity<AppState>,
    key: NodeKey,
    at: Point<Pixels>,
    group_submenu_open: bool,
    focus: FocusHandle,
}

impl EventEmitter<DismissEvent> for RowMenu {}

impl Focusable for RowMenu {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl RowMenu {
    /// The menu for `key`.
    pub(super) fn new(
        state: Entity<AppState>,
        key: NodeKey,
        at: Point<Pixels>,
        cx: &mut Context<'_, Self>,
    ) -> Self {
        Self {
            state,
            key,
            at,
            group_submenu_open: false,
            focus: cx.focus_handle(),
        }
    }

    fn escape(&mut self, cx: &mut Context<'_, Self>) {
        if self.group_submenu_open {
            self.group_submenu_open = false;
            cx.notify();
        } else {
            cx.emit(DismissEvent);
        }
    }

    fn set_pinned(&mut self, pinned: bool, cx: &mut Context<'_, Self>) {
        let key = self.key;
        self.dismiss_then(cx, move |state, cx| state.set_pinned(key, pinned, cx));
    }

    fn move_row(&mut self, down: bool, cx: &mut Context<'_, Self>) {
        let key = self.key;
        self.state
            .update(cx, |state, cx| state.move_row(key, down, cx));
        cx.emit(DismissEvent);
    }

    /// The row, and whether the group submenu shows (tests).
    #[cfg(any(test, feature = "headless"))]
    pub(super) const fn shown(&self) -> (NodeKey, bool) {
        (self.key, self.group_submenu_open)
    }

    fn open_group_submenu(&mut self, cx: &mut Context<'_, Self>) {
        if !self.group_submenu_open {
            self.group_submenu_open = true;
            cx.notify();
        }
    }

    fn dismiss_then(
        &mut self,
        cx: &mut Context<'_, Self>,
        action: impl FnOnce(&mut AppState, &mut Context<'_, AppState>),
    ) {
        // A group editor opened by this action must survive the menu closing.
        cx.emit(DismissEvent);
        self.state.update(cx, action);
    }

    fn new_group(&mut self, worktree: WorktreeId, cx: &mut Context<'_, Self>) {
        let at = self.at;
        self.dismiss_then(cx, move |state, cx| state.new_group_for(worktree, at, cx));
    }

    fn edit_group(&mut self, group: WorktreeGroupId, cx: &mut Context<'_, Self>) {
        let at = self.at;
        self.dismiss_then(cx, move |state, cx| state.open_group_editor(group, at, cx));
    }

    fn choose_group(
        &mut self,
        worktree: WorktreeId,
        group: WorktreeGroupId,
        cx: &mut Context<'_, Self>,
    ) {
        self.dismiss_then(cx, move |state, cx| state.join_group(worktree, group, cx));
    }

    fn toggle_group(&mut self, group: WorktreeGroupId, cx: &mut Context<'_, Self>) {
        self.dismiss_then(cx, move |state, cx| state.toggle_group(group, cx));
    }

    fn leave_group(&mut self, worktree: WorktreeId, cx: &mut Context<'_, Self>) {
        self.dismiss_then(cx, move |state, cx| state.leave_group(worktree, cx));
    }
}

impl Render for RowMenu {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let key = self.key;
        let copy = key.in_pinned_section();
        let (up_enabled, down_enabled, row_groups, submenu_groups, pin) = {
            let state = self.state.read(cx);
            // `Some(pinned)` on a row that can be pinned; `None` for the
            // whole item when the daemon keeps no pins.
            let pin = matches!(key.unpinned(), NodeKey::Worktree(_) | NodeKey::Session(_))
                .then(|| state.can_pin().then(|| state.model.is_pinned(key)));
            let enabled = state.can_reorder() && state.model.can_reorder(key);
            let (previous, next) = state.model.reorder_neighbours(key).unwrap_or((None, None));
            let groups = match key {
                NodeKey::Worktree(worktree) if state.can_group_worktree(worktree) => {
                    let project = state
                        .model
                        .worktree(worktree)
                        .map(|node| node.worktree.project_id);
                    let current = state.model.group_of(worktree).and_then(|group| {
                        state.model.group(group).map(|group| {
                            (group.id, state.model.is_expanded(NodeKey::Group(group.id)))
                        })
                    });
                    let has_groups = project.is_some_and(|project| {
                        state.model.project_groups(project).next().is_some()
                    });
                    Some(RowGroups {
                        worktree,
                        project,
                        current,
                        has_groups,
                    })
                }
                _ => None,
            };
            let submenu_groups = if self.group_submenu_open {
                groups.as_ref().map(|groups| {
                    let current = groups.current.and_then(|(id, expanded)| {
                        state
                            .model
                            .group(id)
                            .map(|group| (id, group.label.as_str().to_owned(), expanded))
                    });
                    let current_id = current.as_ref().map(|(id, _, _)| *id);
                    let destinations = groups
                        .project
                        .into_iter()
                        .flat_map(|project| state.model.project_groups(project))
                        .filter(|group| Some(group.id) != current_id)
                        .map(|group| (group.id, group.label.as_str().to_owned(), group.color))
                        .collect();
                    RowGroupSubmenu {
                        current,
                        groups: destinations,
                    }
                })
            } else {
                None
            };
            (
                enabled && previous.is_some(),
                enabled && next.is_some(),
                groups,
                submenu_groups,
                pin,
            )
        };
        let t = *cx.global::<Theme>();
        let mut menu = MenuSurface::new(MENU_WIDTH);
        if !copy {
            menu = menu
                .child(
                    MenuItem::new("row-move-up", "Move up")
                        .icon(IconName::ArrowUp)
                        .disabled(!up_enabled)
                        .on_click(cx.listener(|this, _, _, cx| this.move_row(false, cx))),
                )
                .child(
                    MenuItem::new("row-move-down", "Move down")
                        .icon(IconName::ArrowDown)
                        .disabled(!down_enabled)
                        .on_click(cx.listener(|this, _, _, cx| this.move_row(true, cx))),
                );
            if row_groups.is_some() || pin.is_some() {
                menu = menu.child(menu_divider(window, cx));
            }
        }
        if let Some(groups) = &row_groups {
            if groups.current.is_some() || groups.has_groups {
                let trigger = if groups.current.is_some() {
                    MenuItem::new("row-group-menu", "Group")
                } else {
                    MenuItem::new("row-add-to-group", "Add to group")
                };
                menu = menu.child(
                    trigger
                        .icon(IconName::Folder)
                        .submenu()
                        .on_hover(cx.listener(|this, hovered, _, cx| {
                            if *hovered {
                                this.open_group_submenu(cx);
                            }
                        }))
                        .on_click(cx.listener(|this, _, _, cx| {
                            this.open_group_submenu(cx);
                        })),
                );
            } else {
                let worktree = groups.worktree;
                menu = menu.child(
                    MenuItem::new("row-add-to-new-group", "Add to new group")
                        .icon(IconName::Folder)
                        .on_click(cx.listener(move |this, _, _, cx| {
                            this.new_group(worktree, cx);
                        })),
                );
            }
        }
        menu = menu.children(pin.map(|pinned| {
            match pinned {
                // One quiet item, no retry: the daemon keeps no pins.
                None => MenuItem::new("row-pin", "Pin")
                    .icon(IconName::Pin)
                    .disabled(true)
                    .tooltip(PINS_UNSUPPORTED),
                Some(true) => MenuItem::new("row-pin", "Unpin")
                    .icon(IconName::PinOff)
                    .on_click(cx.listener(|this, _, _, cx| this.set_pinned(false, cx))),
                Some(false) => MenuItem::new("row-pin", "Pin")
                    .icon(IconName::Pin)
                    .on_click(cx.listener(|this, _, _, cx| this.set_pinned(true, cx))),
            }
        }));
        if let NodeKey::Session(session) = key.unpinned() {
            menu = menu.child(remove_item("row-remove", &self.state, session, cx));
        }

        if self.group_submenu_open
            && let (Some(groups), Some(submenu_groups)) = (&row_groups, &submenu_groups)
        {
            let row_height = |count: usize| {
                #[expect(
                    clippy::cast_precision_loss,
                    reason = "group counts are well below f32's exact-integer limit"
                )]
                let count = count as f32;
                count * crate::ui::MENU_ROW_HEIGHT
            };
            let divider_height =
                2. * crate::ui::MENU_DIVIDER_MARGIN + f32::from(crate::theme::hairline(window));
            let menu_height = row_menu_height(row_groups.is_some(), key, window);
            let destination_count = submenu_groups.groups.len();
            let has_current_group = submenu_groups.current.is_some();
            let fixed_submenu_height = 2. * crate::ui::MENU_PADDING
                + row_height(if has_current_group { 4 } else { 1 })
                + if has_current_group {
                    2. * 24. + divider_height
                } else {
                    24.
                };
            let viewport_height = window.viewport_size().height.as_f32();
            let destination_max_height =
                (viewport_height - 2. * MENU_EDGE - fixed_submenu_height).max(0.);
            let destination_height = row_height(destination_count).min(destination_max_height);
            let submenu_height = fixed_submenu_height + destination_height;
            let submenu_top =
                crate::ui::MENU_PADDING + 2. * crate::ui::MENU_ROW_HEIGHT + divider_height;

            let mut submenu = MenuSurface::new(GROUP_SUBMENU_WIDTH);
            if let Some((group, label, expanded)) = &submenu_groups.current {
                let group_id = *group;
                let expanded = *expanded;
                let worktree = groups.worktree;
                submenu = submenu
                    .child(
                        menu_label(label.clone(), cx)
                            // One line, as the placement assumes.
                            .truncate()
                            .id("row-group-current-header"),
                    )
                    .child(
                        MenuItem::new("row-group-edit", "Edit group…")
                            .icon(IconName::Pencil)
                            .on_click(cx.listener(move |this, _, _, cx| {
                                this.edit_group(group_id, cx);
                            })),
                    )
                    .child(
                        MenuItem::new(
                            "row-group-toggle",
                            if expanded {
                                "Collapse group"
                            } else {
                                "Expand group"
                            },
                        )
                        .icon(if expanded {
                            IconName::ChevronDown
                        } else {
                            IconName::ChevronRight
                        })
                        .on_click(cx.listener(move |this, _, _, cx| {
                            this.toggle_group(group_id, cx);
                        })),
                    )
                    .child(
                        MenuItem::new("row-group-leave", "Remove from group")
                            .icon(IconName::X)
                            .on_click(cx.listener(move |this, _, _, cx| {
                                this.leave_group(worktree, cx);
                            })),
                    )
                    .child(menu_divider(window, cx));
            }
            let worktree = groups.worktree;
            submenu = submenu
                .child(menu_label("Move to", cx).id("row-group-move-to-header"))
                .child(
                    div()
                        .id("row-group-destination-list")
                        .max_h(px(destination_max_height))
                        .overflow_y_scroll()
                        .children(submenu_groups.groups.iter().map(|(group, label, color)| {
                            let group_id = *group;
                            let label = label.clone();
                            let dot = div()
                                .flex_none()
                                .size(px(8.))
                                .rounded_full()
                                .bg(t.group_color(*color));
                            MenuItem::new(format!("row-group-destination-{group_id}"), label)
                                .leading(dot)
                                .on_click(cx.listener(move |this, _, _, cx| {
                                    this.choose_group(worktree, group_id, cx);
                                }))
                        })),
                );
            submenu = submenu.child(
                MenuItem::new("row-group-new", "New group")
                    .icon(IconName::Folder)
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.new_group(worktree, cx);
                    })),
            );

            let room = AsideRoom {
                menu_left: self.at.x.as_f32(),
                menu_right: self.at.x.as_f32() + MENU_WIDTH,
                menu_top: self.at.y.as_f32(),
                menu_bottom: self.at.y.as_f32() + menu_height,
                viewport_width: window.viewport_size().width.as_f32(),
                viewport_height,
            };
            let side = AsideSide::fit_right_first_for(
                room,
                GROUP_SUBMENU_WIDTH,
                submenu_height,
                submenu_top,
            );
            menu = menu.aside(
                div()
                    .id("row-group-submenu-panel")
                    .max_h(px((viewport_height - 2. * MENU_EDGE).max(0.)))
                    .overflow_y_scroll()
                    .child(submenu),
                side,
            );
        }
        div()
            .key_context(OVERLAY_CONTEXT)
            .track_focus(&self.focus)
            .on_action(cx.listener(|this, _: &Cancel, _, cx| this.escape(cx)))
            .child(menu)
    }
}

/// The group configure popover shown from a group header or row menu.
pub(super) struct GroupEditor {
    state: Entity<AppState>,
    group: WorktreeGroupId,
    name: Entity<TextInput>,
    model_label: String,
    submitted_label: String,
    label_dirty: bool,
    syncing_label: bool,
    closed: bool,
    focus: FocusHandle,
    subs: Vec<Subscription>,
}

impl EventEmitter<DismissEvent> for GroupEditor {}

impl Focusable for GroupEditor {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl GroupEditor {
    /// The configure popover for `group`.
    pub(super) fn new(
        state: &Entity<AppState>,
        group: WorktreeGroupId,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) -> Self {
        state.update(cx, |state, _| state.set_group_editing(Some(group)));
        let label = state
            .read(cx)
            .model
            .group(group)
            .map(|group| group.label.as_str().to_owned())
            .unwrap_or_default();
        let name = cx.new(|cx| {
            let mut input = TextInput::single_line(cx);
            input.set_text(&label, cx);
            input
        });
        let mut this = Self {
            state: state.clone(),
            group,
            name: name.clone(),
            model_label: label.clone(),
            submitted_label: label,
            label_dirty: false,
            syncing_label: false,
            closed: false,
            focus: cx.focus_handle(),
            subs: Vec::new(),
        };
        let input_events = cx.subscribe(&name, |this, _, event: &TextInputEvent, cx| match event {
            TextInputEvent::Changed => this.name_changed(cx),
            TextInputEvent::Submit => this.commit_label(cx),
            TextInputEvent::Cancel => this.cancel(cx),
        });
        let state_changes = cx.observe(state, |this, state, cx| {
            let label = state
                .read(cx)
                .model
                .group(this.group)
                .map(|group| group.label.as_str().to_owned());
            this.sync_from_model(label, cx);
        });
        let input_focus = name.focus_handle(cx);
        let blur = cx.on_focus_out(&input_focus, window, |this, _, _, cx| {
            this.commit_label(cx);
        });
        this.subs = vec![input_events, state_changes, blur];
        this
    }

    /// The group it configures.
    #[cfg(any(test, feature = "headless"))]
    pub(super) const fn group(&self) -> WorktreeGroupId {
        self.group
    }

    /// The field that receives focus when the popover opens.
    pub(super) fn first_focus(&self, cx: &gpui::App) -> FocusHandle {
        self.name.focus_handle(cx)
    }

    fn name_changed(&mut self, cx: &mut Context<'_, Self>) {
        if self.syncing_label {
            return;
        }
        let text = self.name.read(cx).text().to_owned();
        if text.chars().count() > MAX_GROUP_LABEL_CHARS {
            let clipped = text.chars().take(MAX_GROUP_LABEL_CHARS).collect::<String>();
            self.syncing_label = true;
            self.name
                .update(cx, |input, cx| input.set_text(&clipped, cx));
            self.syncing_label = false;
        }
        self.label_dirty = self.name.read(cx).text() != self.model_label;
        cx.notify();
    }

    fn sync_from_model(&mut self, label: Option<String>, cx: &mut Context<'_, Self>) {
        let Some(label) = label else {
            self.dismiss_without_commit(cx);
            return;
        };
        if label != self.model_label {
            self.model_label = label.clone();
            if !self.label_dirty {
                self.syncing_label = true;
                self.name.update(cx, |input, cx| input.set_text(&label, cx));
                self.syncing_label = false;
                self.submitted_label = label;
            }
        }
        cx.notify();
    }

    pub(super) fn commit_label(&mut self, cx: &mut Context<'_, Self>) {
        if self.closed {
            return;
        }
        let label = self.name.read(cx).text().to_owned();
        if label == self.submitted_label {
            self.label_dirty = false;
            return;
        }
        self.submitted_label.clone_from(&label);
        self.label_dirty = false;
        let group = self.group;
        self.state.update(cx, |state, cx| {
            state.update_group(group, Some(label), None, None, cx);
        });
    }

    fn cancel(&mut self, cx: &mut Context<'_, Self>) {
        if self.closed {
            return;
        }
        self.syncing_label = true;
        let label = self.model_label.clone();
        self.name.update(cx, |input, cx| input.set_text(&label, cx));
        self.syncing_label = false;
        self.label_dirty = false;
        self.dismiss_without_commit(cx);
    }

    fn mark_closed(&mut self, cx: &mut Context<'_, Self>) {
        if self.closed {
            return;
        }
        self.closed = true;
        self.state
            .update(cx, |state, _| state.set_group_editing(None));
    }

    /// The workspace is closing this editor after a click-away or overlay
    /// replacement, after it has committed the current field.
    pub(super) fn close_from_workspace(&mut self, cx: &mut Context<'_, Self>) {
        self.mark_closed(cx);
    }

    fn dismiss_without_commit(&mut self, cx: &mut Context<'_, Self>) {
        if !self.closed {
            self.mark_closed(cx);
            cx.emit(DismissEvent);
        }
    }

    fn ungroup(&mut self, cx: &mut Context<'_, Self>) {
        if self.closed {
            return;
        }
        self.commit_label(cx);
        let group = self.group;
        self.dismiss_without_commit(cx);
        self.state.update(cx, |state, cx| state.ungroup(group, cx));
    }
}

impl Render for GroupEditor {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let group_values = self
            .state
            .read(cx)
            .model
            .group(self.group)
            .map(|group| (group.color, group.retain));
        let Some((group_color, retain)) = group_values else {
            self.dismiss_without_commit(cx);
            return div().id("group-editor");
        };
        let t = *cx.global::<Theme>();
        let rename_error = self
            .state
            .read(cx)
            .group_rename_error(self.group)
            .map(str::to_owned);
        let mut menu = MenuSurface::new(256.)
            .child(
                div()
                    .id("group-name-field")
                    .px(px(space::BLOCK))
                    .pt(px(space::TIGHT))
                    .child(
                        Field::new(self.name.clone())
                            .label("Group name")
                            .error(rename_error)
                            .focused(self.name.focus_handle(cx).is_focused(window)),
                    ),
            )
            .child(
                menu_label("Color", cx)
                    .id("group-color-header")
                    .px(px(space::BLOCK)),
            );
        let swatches = div()
            .id("group-color-swatches")
            .flex()
            .flex_row()
            .gap(px(space::TIGHT))
            .px(px(space::BLOCK))
            .children(GroupColor::PALETTE.into_iter().map(|color| {
                let label = color.display_name();
                let color_id = format!("group-color-{}", color.name());
                let group_id = self.group;
                ColorSwatch::new(color_id, label, t.group_color(color), color == group_color)
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.state.update(cx, |state, cx| {
                            state.update_group(group_id, None, Some(color), None, cx);
                        });
                    }))
            }));
        menu = menu
            .child(swatches)
            .child(menu_divider(window, cx))
            .child(div().px(px(space::BLOCK)).child(
                Checkbox::new("group-remove-empty", "Remove group when empty", !retain).on_click(
                    cx.listener(move |this, _, _, cx| {
                        this.state.update(cx, |state, cx| {
                            state.update_group(this.group, None, None, Some(!retain), cx);
                        });
                    }),
                ),
            ))
            .child(menu_divider(window, cx))
            .child(
                div().px(px(space::BLOCK)).pb(px(space::TIGHT)).child(
                    Button::new("group-ungroup", "Ungroup")
                        .size(ButtonSize::Sm)
                        .variant(ButtonVariant::Secondary)
                        .on_click(cx.listener(|this, _, _, cx| this.ungroup(cx))),
                ),
            );
        div()
            .id("group-editor")
            .max_h(px((window.viewport_size().height.as_f32()
                - 2. * MENU_EDGE)
                .clamp(0., GROUP_EDITOR_MAX_HEIGHT)))
            .overflow_y_scroll()
            .key_context(OVERLAY_CONTEXT)
            .track_focus(&self.focus)
            .on_action(cx.listener(|this, _: &Cancel, _, cx| this.cancel(cx)))
            .child(menu)
    }
}

// -- projects menu ------------------------------------------------------------

/// Width of the sidebar "+" menu.
#[cfg(target_os = "macos")]
pub(super) const PROJECTS_MENU_WIDTH: f32 = 248.0;
/// Width of the sidebar "+" menu (wider off macOS for `Ctrl+Shift+...` hints).
#[cfg(not(target_os = "macos"))]
pub(super) const PROJECTS_MENU_WIDTH: f32 = 280.0;

/// The menu behind the sidebar's "+": the two ways projects arrive. Both stay
/// reachable however many projects exist.
pub(super) struct ProjectsMenu {
    state: Entity<AppState>,
    focus: FocusHandle,
}

impl EventEmitter<DismissEvent> for ProjectsMenu {}

impl Focusable for ProjectsMenu {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl ProjectsMenu {
    /// The menu over `state`.
    pub(super) fn new(state: Entity<AppState>, cx: &mut Context<'_, Self>) -> Self {
        Self {
            state,
            focus: cx.focus_handle(),
        }
    }

    /// Closes the menu and opens `next` (the workspace builds it).
    fn open(&mut self, next: OverlayRequest, cx: &mut Context<'_, Self>) {
        cx.emit(DismissEvent);
        self.state.update(cx, |s, cx| {
            s.overlay = Some(next);
            cx.notify();
        });
    }
}

impl Render for ProjectsMenu {
    fn render(&mut self, _: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let (add_hint, import_hint) = if cfg!(target_os = "macos") {
            ("\u{2318}\u{21e7}O", "\u{2318}\u{21e7}I")
        } else {
            ("Ctrl+Shift+O", "Ctrl+Shift+I")
        };
        let menu = MenuSurface::new(PROJECTS_MENU_WIDTH)
            .child(
                MenuItem::new("menu-add-project", "Add project\u{2026}")
                    .icon(IconName::Plus)
                    .hint(add_hint)
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.open(OverlayRequest::AddProject, cx);
                    })),
            )
            .child(
                MenuItem::new("menu-import-canopy", "Import from Canopy\u{2026}")
                    .icon(IconName::Folder)
                    .hint(import_hint)
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.open(OverlayRequest::ImportFromCanopy, cx);
                    })),
            );
        div()
            .key_context(OVERLAY_CONTEXT)
            .track_focus(&self.focus)
            .on_action(cx.listener(|_, _: &Cancel, _, cx| cx.emit(DismissEvent)))
            .child(menu)
    }
}

// -- remove worktree ----------------------------------------------------------

/// The remove-worktree confirmation, with a force option when needed, when
/// the checkout's status is uncertain, or after a removal without force.
pub(super) struct ConfirmRemoveWorktree {
    state: Entity<AppState>,
    worktree: WorktreeId,
    force: bool,
    focus: FocusHandle,
}

impl EventEmitter<DismissEvent> for ConfirmRemoveWorktree {}

impl Focusable for ConfirmRemoveWorktree {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl ConfirmRemoveWorktree {
    /// A confirmation for `worktree`.
    pub(super) fn new(
        state: Entity<AppState>,
        worktree: WorktreeId,
        cx: &mut Context<'_, Self>,
    ) -> Self {
        Self {
            state,
            worktree,
            force: false,
            focus: cx.focus_handle(),
        }
    }
}

impl Render for ConfirmRemoveWorktree {
    fn render(&mut self, _: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let id = self.worktree;
        let (branch, path, dirty, live, offer_force) = {
            let s = self.state.read(cx);
            match s.model.worktree(id) {
                Some(node) => (
                    node.worktree.branch.to_string(),
                    node.worktree.path.display().to_string(),
                    node.status.as_ref().is_some_and(|st| {
                        st.staged + st.unstaged + st.untracked + st.conflicted > 0
                    }),
                    s.model.worktree_counts(id).live,
                    node.status.is_none()
                        || s.removal_tried(id)
                        || matches!(node.worktree.state, WorktreeState::Failed { .. }),
                ),
                None => (id.to_string(), String::new(), false, 0, false),
            }
        };
        let needs_force = dirty || live > 0;
        let mut reasons = Vec::new();
        if dirty {
            reasons.push("it has uncommitted changes".to_owned());
        }
        if live > 0 {
            reasons.push(format!(
                "{live} live {}",
                if live == 1 { "session" } else { "sessions" }
            ));
        }
        let folder = div()
            .mono()
            .pt(px(space::TIGHT))
            .text_color(t.fg_tertiary)
            .child(path);
        let mut dialog = Dialog::new("Remove this worktree?").subtitle(branch).body(
            div()
                .type_xs()
                .text_color(t.fg_secondary)
                .child(
                    "The checkout is deleted from disk, also the files that Git ignores. \
                     Its sessions leave the sidebar and cannot continue. Fleet keeps their text, but deletes its copies of the files attached to them.",
                )
                .child(folder),
        );
        let show_force = needs_force || offer_force;
        if show_force {
            let (label, description) = if needs_force {
                (
                    "Remove it anyway",
                    format!("Needed because {}.", reasons.join(" and ")),
                )
            } else {
                (
                    "Remove without a check",
                    "Changes that are not committed are lost, and running sessions are stopped."
                        .to_owned(),
                )
            };
            dialog = dialog.body(
                Checkbox::new("force-remove", label, self.force)
                    .description(description)
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.force = !this.force;
                        cx.notify();
                    })),
            );
        }
        let blocked = needs_force && !self.force;
        let force = show_force && self.force;
        dialog = dialog
            .action(
                Button::new("cancel-remove", "Cancel")
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|_, _, _, cx| cx.emit(DismissEvent))),
            )
            .action(
                Button::new("confirm-remove", "Remove worktree")
                    .variant(ButtonVariant::Destructive)
                    .size(ButtonSize::Compact)
                    .disabled(blocked)
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.state.update(cx, |s, cx| {
                            s.act(
                                Action::RemoveWorktree {
                                    worktree: id,
                                    force,
                                },
                                cx,
                            );
                        });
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

// -- handoff over background work --------------------------------------------

/// The background-work warning before a harness handoff: only its accept
/// sends the handoff with `force` (stop the work); Cancel sends nothing.
pub(super) struct ConfirmHandoff {
    state: Entity<AppState>,
    focus: FocusHandle,
    /// The tokens of the list the last frame showed: the accept button of
    /// that frame carries them, and a click sends only those.
    rendered: Vec<Option<fleet_core::ItemId>>,
    /// The running tasks changed while the warning was open: it says so,
    /// and only a click on the newly drawn list counts.
    changed: bool,
}

impl EventEmitter<DismissEvent> for ConfirmHandoff {}

impl Focusable for ConfirmHandoff {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl ConfirmHandoff {
    /// The confirmation for the handoff staged in `state`.
    pub(super) fn new(state: Entity<AppState>, cx: &mut Context<'_, Self>) -> Self {
        Self {
            state,
            focus: cx.focus_handle(),
            rendered: Vec::new(),
            changed: false,
        }
    }

    /// Sends the staged handoff with `force`: the person accepted the list
    /// `clicked`, which the frame they clicked showed. A click from an older
    /// frame than the staged list sends nothing. If the session's work
    /// changed since, nothing is sent either: the new list is staged and the
    /// warning says so, for a new yes on the newly drawn list.
    fn accept(&mut self, clicked: &[Option<fleet_core::ItemId>], cx: &mut Context<'_, Self>) {
        let mut sent = false;
        let mut changed = false;
        self.state.update(cx, |s, cx| {
            let Some((session, _, shown)) = s.handoff_confirm.as_ref() else {
                return;
            };
            if tokens(shown) != clicked {
                return;
            }
            let now = s
                .model
                .session(*session)
                .map(|row| row.background.clone())
                .unwrap_or_default();
            if tokens(&now) != clicked {
                if let Some(staged) = s.handoff_confirm.as_mut() {
                    staged.2 = now;
                }
                changed = true;
                cx.notify();
                return;
            }
            if let Some((session, harness, shown)) = s.handoff_confirm.take() {
                sent = true;
                // The pending target picked again keeps its chosen model
                // and effort; only the consent to stop the work is new.
                let (model, effort) = s
                    .model
                    .session(session)
                    .and_then(|row| row.pending_handoff())
                    .filter(|p| p.harness == harness)
                    .map_or((fleet_core::Change::Keep, fleet_core::Change::Keep), |p| {
                        (
                            fleet_core::Change::of(p.model.clone()),
                            fleet_core::Change::of(p.reasoning_effort.clone()),
                        )
                    });
                // Exactly the tasks the warning showed, by token (a task
                // without one is not covered, so the daemon refuses).
                let covers = Some(shown.iter().filter_map(|t| t.token).collect());
                s.act(
                    Action::QueueHandoff {
                        session,
                        handoff: fleet_protocol::HandoffChange::Queue {
                            harness,
                            force: true,
                            covers,
                        },
                        model,
                        effort,
                    },
                    cx,
                );
            }
        });
        if changed {
            self.changed = true;
            cx.notify();
        }
        if sent {
            cx.emit(DismissEvent);
        }
    }

    /// What the warning says for the staged handoff.
    pub(super) fn body(&self, cx: &gpui::App) -> String {
        let s = self.state.read(cx);
        let body = s
            .handoff_confirm
            .as_ref()
            .map_or_else(String::new, |(_, harness, shown)| {
                handoff_warning(s.harnesses.label(harness), shown)
            });
        if self.changed {
            format!("The running tasks changed; review the list again. {body}")
        } else {
            body
        }
    }

    /// Presses the accept button of the last drawn frame (the headless
    /// harness).
    #[cfg(feature = "headless")]
    pub(super) fn press_accept(&mut self, cx: &mut Context<'_, Self>) {
        let clicked = self.rendered.clone();
        self.accept(&clicked, cx);
    }
}

/// The daemon's tokens of `tasks`, in a fixed order (a task without one
/// counts as such).
fn tokens(tasks: &[fleet_core::background::BackgroundTask]) -> Vec<Option<fleet_core::ItemId>> {
    let mut tokens: Vec<_> = tasks.iter().map(|t| t.token).collect();
    tokens.sort_unstable();
    tokens
}

/// The warning's words: what stops, as counts and a start time only.
fn handoff_warning(target: &str, background: &[fleet_core::background::BackgroundTask]) -> String {
    format!(
        "This stops the background work ({}) and hands the session to {target} with the next message from you or an agent.",
        crate::format::background_summary(background)
    )
}

impl Render for ConfirmHandoff {
    fn render(&mut self, _: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let body = self.body(cx);
        // This frame's list: its accept button sends exactly that.
        self.rendered = self
            .state
            .read(cx)
            .handoff_confirm
            .as_ref()
            .map(|(_, _, shown)| tokens(shown))
            .unwrap_or_default();
        let clicked = self.rendered.clone();
        let dialog = Dialog::new("Stop background work?")
            .body(div().type_xs().text_color(t.fg_secondary).child(body))
            .action(
                Button::new("cancel-handoff", "Cancel")
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.state.update(cx, |s, _| s.handoff_confirm = None);
                        cx.emit(DismissEvent);
                    })),
            )
            .action(
                Button::new("confirm-handoff", "Change harness")
                    .variant(ButtonVariant::Destructive)
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(move |this, _, _, cx| this.accept(&clicked, cx))),
            );
        div()
            .key_context(OVERLAY_CONTEXT)
            .track_focus(&self.focus)
            .on_action(cx.listener(|this, _: &Cancel, _, cx| {
                this.state.update(cx, |s, _| s.handoff_confirm = None);
                cx.emit(DismissEvent);
            }))
            .child(dialog)
    }
}

// -- remove session -----------------------------------------------------------

pub(super) struct ConfirmDismissPlan {
    state: Entity<AppState>,
    plan: PlanDismissal,
    focus: FocusHandle,
    _page: Subscription,
}

impl EventEmitter<DismissEvent> for ConfirmDismissPlan {}

impl Focusable for ConfirmDismissPlan {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl ConfirmDismissPlan {
    pub(super) fn new(
        state: Entity<AppState>,
        plan: PlanDismissal,
        cx: &mut Context<'_, Self>,
    ) -> Self {
        let page = cx.observe(&state, move |_, state, cx| {
            if state.read(cx).plan_dismissal(plan.session) != Some(plan) {
                cx.emit(DismissEvent);
            }
        });
        Self {
            state,
            plan,
            focus: cx.focus_handle(),
            _page: page,
        }
    }

    fn confirm(&self, cx: &mut Context<'_, Self>) {
        let plan = self.plan;
        self.state.update(cx, |state, cx| {
            if state.plan_dismissal(plan.session) == Some(plan)
                && let Some(slot) = state.session.as_mut()
                && slot.mark_answering(plan.request)
            {
                state.act(Action::DismissPlan(plan.session, plan.request), cx);
                cx.notify();
            }
        });
        cx.emit(DismissEvent);
    }
}

impl Render for ConfirmDismissPlan {
    fn render(&mut self, _: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let body = if self.plan.listed {
            "The plan stays in the transcript. The agent stays stopped and won’t receive your feedback."
        } else {
            "The plan couldn’t be loaded. The transcript won’t change and the agent stays stopped."
        };
        let dialog = Dialog::new("Dismiss this plan?")
            .body(
                div()
                    .type_xs()
                    .text_color(cx.global::<Theme>().fg_secondary)
                    .child(body),
            )
            .action(
                Button::new("cancel-dismiss-plan", "Cancel")
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|_, _, _, cx| cx.emit(DismissEvent))),
            )
            .action(
                Button::new("confirm-dismiss-plan", "Dismiss plan")
                    .variant(ButtonVariant::Primary)
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|this, _, _, cx| this.confirm(cx))),
            );
        div()
            .key_context(OVERLAY_CONTEXT)
            .on_action(cx.listener(|_, _: &Cancel, _, cx| cx.emit(DismissEvent)))
            .child(
                div()
                    .key_context("DismissPlan")
                    .track_focus(&self.focus)
                    .on_action(
                        cx.listener(|this, _: &crate::ui::text_input::Enter, _, cx| {
                            this.confirm(cx);
                        }),
                    )
                    .child(dialog),
            )
    }
}

/// The confirmation behind a session's "Remove…": it stops the session (and
/// its delegates) and hides it; history is kept.
pub(super) struct ConfirmRemoveSession {
    state: Entity<AppState>,
    session: SessionId,
    focus: FocusHandle,
}

impl EventEmitter<DismissEvent> for ConfirmRemoveSession {}

impl Focusable for ConfirmRemoveSession {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl ConfirmRemoveSession {
    /// A confirmation for `session`.
    pub(super) fn new(
        state: Entity<AppState>,
        session: SessionId,
        cx: &mut Context<'_, Self>,
    ) -> Self {
        Self {
            state,
            session,
            focus: cx.focus_handle(),
        }
    }
}

/// What removing a session with `delegates` below it does, in plain words.
fn remove_session_body(delegates: usize) -> String {
    let stops = match delegates {
        0 => "Stops its agent".to_owned(),
        1 => "Stops its agent and its delegate".to_owned(),
        n => format!("Stops its agent and its {n} delegates"),
    };
    format!("{stops}, then hides it from fleet. Its history is kept.")
}

impl Render for ConfirmRemoveSession {
    fn render(&mut self, _: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let id = self.session;
        let (title, delegates) = {
            let s = self.state.read(cx);
            (
                s.model
                    .session(id)
                    .map_or_else(|| id.to_string(), |row| row.title.to_string()),
                s.delegate_count(id),
            )
        };
        let dialog = Dialog::new("Remove session?")
            .subtitle(title)
            .body(
                div()
                    .type_xs()
                    .text_color(t.fg_secondary)
                    .child(remove_session_body(delegates))
                    .child(div().pt(px(space::TIGHT)).child("To bring it back, run"))
                    .child(
                        div()
                            .mono()
                            .text_color(t.fg_tertiary)
                            .child(format!("fleet session reopen {id}")),
                    ),
            )
            .action(
                Button::new("cancel-remove-session", "Cancel")
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|_, _, _, cx| cx.emit(DismissEvent))),
            )
            .action(
                Button::new("confirm-remove-session", "Remove session")
                    .variant(ButtonVariant::Destructive)
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.state.update(cx, |s, cx| s.remove_session(id, cx));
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

// -- detach attached worktree ---------------------------------------------------

/// The confirmation behind a failed project's "Remove": fleet forgets it;
/// nothing outside fleet changes.
pub(super) struct ConfirmRemoveProject {
    state: Entity<AppState>,
    project: ProjectId,
    focus: FocusHandle,
}

impl EventEmitter<DismissEvent> for ConfirmRemoveProject {}

impl Focusable for ConfirmRemoveProject {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl ConfirmRemoveProject {
    /// A confirmation for `project`.
    pub(super) fn new(
        state: Entity<AppState>,
        project: ProjectId,
        cx: &mut Context<'_, Self>,
    ) -> Self {
        Self {
            state,
            project,
            focus: cx.focus_handle(),
        }
    }
}

impl Render for ConfirmRemoveProject {
    fn render(&mut self, _: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let id = self.project;
        let name = self
            .state
            .read(cx)
            .model
            .project(id)
            .map_or_else(|| id.to_string(), |p| p.name.to_string());
        let dialog = Dialog::new("Remove this project?")
            .subtitle(name)
            .body(div().type_xs().text_color(t.fg_secondary).child(
                "Fleet stops tracking it and deletes its own mirror of the repository. Your \
                 repository is not changed; add the project again whenever you like.",
            ))
            .action(
                Button::new("cancel-remove-project", "Cancel")
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|_, _, _, cx| cx.emit(DismissEvent))),
            )
            .action(
                Button::new("confirm-remove-project", "Remove project")
                    .variant(ButtonVariant::Destructive)
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.state
                            .update(cx, |s, cx| s.act(Action::RemoveProject(id), cx));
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

/// The confirmation behind an attached worktree's "Detach": fleet stops
/// tracking it; nothing on disk changes.
pub(super) struct ConfirmDetachWorktree {
    state: Entity<AppState>,
    worktree: WorktreeId,
    force: bool,
    focus: FocusHandle,
}

impl EventEmitter<DismissEvent> for ConfirmDetachWorktree {}

impl Focusable for ConfirmDetachWorktree {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl ConfirmDetachWorktree {
    /// A confirmation for `worktree`.
    pub(super) fn new(
        state: Entity<AppState>,
        worktree: WorktreeId,
        cx: &mut Context<'_, Self>,
    ) -> Self {
        Self {
            state,
            worktree,
            force: false,
            focus: cx.focus_handle(),
        }
    }
}

impl Render for ConfirmDetachWorktree {
    fn render(&mut self, _: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let id = self.worktree;
        let (branch, path, live) = {
            let s = self.state.read(cx);
            match s.model.worktree(id) {
                Some(node) => (
                    node.worktree.branch.to_string(),
                    node.worktree.path.display().to_string(),
                    s.model.worktree_counts(id).live,
                ),
                None => (id.to_string(), String::new(), 0),
            }
        };
        let mut dialog = Dialog::new("Detach this worktree?").subtitle(branch).body(
            div()
                .type_xs()
                .text_color(t.fg_secondary)
                .child(
                    "Fleet stops tracking it. The checkout and your repository are not \
                         changed. Its sessions leave the sidebar and cannot continue. Fleet keeps their text, but deletes its copies of the files attached to them.",
                )
                .child(
                    div()
                        .mono()
                        .pt(px(space::TIGHT))
                        .text_color(t.fg_tertiary)
                        .child(path),
                ),
        );
        if live > 0 {
            dialog = dialog.body(
                Checkbox::new("force-detach", "Stop its sessions and detach", self.force)
                    .description(format!(
                        "Needed because {live} live {} {} running in it.",
                        if live == 1 { "session" } else { "sessions" },
                        if live == 1 { "is" } else { "are" },
                    ))
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.force = !this.force;
                        cx.notify();
                    })),
            );
        }
        let blocked = live > 0 && !self.force;
        let force = self.force;
        dialog = dialog
            .action(
                Button::new("cancel-detach", "Cancel")
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|_, _, _, cx| cx.emit(DismissEvent))),
            )
            .action(
                Button::new("confirm-detach", "Detach worktree")
                    .variant(ButtonVariant::Primary)
                    .size(ButtonSize::Compact)
                    .disabled(blocked)
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.state.update(cx, |s, cx| {
                            s.act(
                                Action::DetachWorktree {
                                    worktree: id,
                                    force,
                                },
                                cx,
                            );
                        });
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

// -- forms --------------------------------------------------------------------

/// Which form.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FormKind {
    /// A worktree of this project.
    NewWorktree(ProjectId),
    /// An existing worktree of this project's repository, by path.
    AttachWorktree(ProjectId),
}

struct FormField {
    label: &'static str,
    description: &'static str,
    input: Entity<TextInput>,
}

/// A small dialog of text fields.
pub(super) struct FormDialog {
    state: Entity<AppState>,
    kind: FormKind,
    fields: Vec<FormField>,
    focus: FocusHandle,
    _subs: Vec<Subscription>,
}

impl EventEmitter<DismissEvent> for FormDialog {}

impl Focusable for FormDialog {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl FormDialog {
    /// A form of `kind`.
    pub(super) fn new(state: Entity<AppState>, kind: FormKind, cx: &mut Context<'_, Self>) -> Self {
        let spec: &[(&str, &str, &str)] = match kind {
            FormKind::NewWorktree(_) => &[
                (
                    "Branch",
                    "Generated from a short name",
                    "A new branch is created for the worktree.",
                ),
                (
                    "Base ref",
                    "The project's default branch",
                    "Branch or commit the new branch starts from.",
                ),
            ],
            FormKind::AttachWorktree(_) => &[(
                "Worktree path",
                "/path/to/worktree",
                "The root of a worktree of this project's repository. Fleet tracks it in place and never deletes it.",
            )],
        };
        let mut fields = Vec::new();
        let mut subs = Vec::new();
        for (label, placeholder, description) in spec {
            let input = single_line(placeholder, "", cx);
            subs.push(
                cx.subscribe(&input, |this, _, event: &TextInputEvent, cx| match event {
                    TextInputEvent::Submit => this.submit(cx),
                    TextInputEvent::Cancel => cx.emit(DismissEvent),
                    TextInputEvent::Changed => cx.notify(),
                }),
            );
            fields.push(FormField {
                label,
                description,
                input,
            });
        }
        Self {
            state,
            kind,
            fields,
            focus: cx.focus_handle(),
            _subs: subs,
        }
    }

    /// The first field's focus handle, for the workspace to focus on open.
    #[must_use]
    pub(super) fn first_focus(&self, cx: &gpui::App) -> FocusHandle {
        self.fields
            .first()
            .map_or_else(|| self.focus.clone(), |f| f.input.focus_handle(cx))
    }

    fn value(&self, ix: usize, cx: &Context<'_, Self>) -> String {
        self.fields
            .get(ix)
            .map(|f| f.input.read(cx).text().trim().to_owned())
            .unwrap_or_default()
    }

    fn valid(&self, cx: &Context<'_, Self>) -> bool {
        match self.kind {
            FormKind::NewWorktree(_) => true,
            FormKind::AttachWorktree(_) => !self.value(0, cx).is_empty(),
        }
    }

    fn submit(&mut self, cx: &mut Context<'_, Self>) {
        if !self.valid(cx) {
            return;
        }
        let some = |s: String| (!s.is_empty()).then(|| CompactString::from(s));
        let action = match self.kind {
            FormKind::NewWorktree(project) => Action::CreateWorktree {
                project,
                branch: some(self.value(0, cx)),
                base_ref: some(self.value(1, cx)),
            },
            FormKind::AttachWorktree(project) => Action::AttachWorktree {
                project,
                path: self.value(0, cx),
            },
        };
        self.state.update(cx, |s, cx| s.act(action, cx));
        cx.emit(DismissEvent);
    }
}

impl Render for FormDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let (title, subtitle, confirm) = match self.kind {
            FormKind::NewWorktree(_) => (
                "New worktree",
                "Branch off the project into its own checkout.",
                "Create worktree",
            ),
            FormKind::AttachWorktree(_) => (
                "Open existing worktree",
                "Track a worktree you already have; nothing is moved or copied.",
                "Open worktree",
            ),
        };
        let valid = self.valid(cx);
        let mut dialog = Dialog::new(title).subtitle(subtitle);
        for f in &self.fields {
            let focused = f.input.focus_handle(cx).is_focused(window);
            dialog = dialog.body(
                Field::new(f.input.clone())
                    .label(f.label)
                    .description(f.description)
                    .mono()
                    .focused(focused),
            );
        }
        dialog = dialog
            .action(
                Button::new("cancel-form", "Cancel")
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|_, _, _, cx| cx.emit(DismissEvent))),
            )
            .action(
                Button::new("submit-form", confirm)
                    .variant(ButtonVariant::Primary)
                    .size(ButtonSize::Compact)
                    .disabled(!valid)
                    .on_click(cx.listener(|this, _, _, cx| this.submit(cx))),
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
    use super::remove_session_body;

    #[test]
    fn the_body_counts_the_delegates_it_stops() {
        assert_eq!(
            remove_session_body(0),
            "Stops its agent, then hides it from fleet. Its history is kept."
        );
        assert!(remove_session_body(1).starts_with("Stops its agent and its delegate, then"));
        assert!(remove_session_body(3).starts_with("Stops its agent and its 3 delegates"));
    }
}
