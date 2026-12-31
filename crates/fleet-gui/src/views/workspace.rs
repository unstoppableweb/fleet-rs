//! The root view: sidebar | detail, status bar, and window-level actions.

use gpui::{
    AnyView, AppContext as _, Bounds, Context, DismissEvent, Entity, Focusable as _,
    InteractiveElement as _, IntoElement, MouseButton, MouseDownEvent, MouseMoveEvent,
    MouseUpEvent, ParentElement as _, Pixels, Point, Render, Styled as _, Subscription, Window,
    canvas, deferred, div, point, prelude::FluentBuilder as _, px,
};

use crate::actions::{
    AddProject, CloseTab, CollapseAll, ExpandAll, FocusComposer, FocusSidebar, ImportFromCanopy,
    NewTab, NextSettingsSection, OpenSettings, PrevSettingsSection, ShowPlugins,
};
use crate::clock;
use crate::model::{NodeKey, PluginTarget};
use crate::perf::Perf;
use crate::state::{AppState, OverlayRequest};
use crate::theme::{TextStyle as _, Theme, ThemeMode, hairline, typography};
use crate::ui::{self, TAB_BAR_HEIGHT};
use crate::views::add_project::AddProjectDialog;
use crate::views::daemon_notice::{ConfirmRestartDaemon, daemon_notice};
use crate::views::endpoint_form::{ConfirmRemoveEndpoint, EndpointFormDialog};
use crate::views::import::ImportDialog;
use crate::views::mcp_form::{ConfirmRemoveMcpServer, McpFormDialog};
use crate::views::nav_filter::NavFilterMenu;
use crate::views::overlay::{
    ConfirmDetachWorktree, ConfirmHandoff, ConfirmRemoveProject, ConfirmRemoveSession,
    ConfirmRemoveWorktree, FormDialog, FormKind, GROUP_EDITOR_MAX_HEIGHT, GroupEditor,
    NewSessionMenu, PROJECTS_MENU_WIDTH, ProjectsMenu, RowMenu, TabMenu, row_menu_height,
};
use crate::views::plugin_forms::{ConfirmRemovePlugin, SourceDialog};
use crate::views::plugins::PluginsPanel;
use crate::views::scheduled::ScheduledEditDialog;
use crate::views::session_menu::{
    FocusAfter, MENU_EDGE, MENU_GAP, SESSION_MENU_WIDTH, SessionMenu,
};
use crate::views::settings_canopy::ConfirmCanopySignOut;
use crate::views::toasts::toast_stack;
use crate::views::{Detail, Sidebar, StatusBar};

/// One step in the add-project dialog, for the headless harness.
#[cfg(feature = "headless")]
#[derive(Debug, Clone, Copy)]
pub enum AddProjectStep<'a> {
    /// Type this into the field.
    Type(&'a str),
    /// The folder chooser answered with this path.
    Picked(&'a str),
    /// Press "Add project".
    Submit,
}

/// Where an overlay sits.
#[derive(Debug, Clone, Copy)]
enum Placement {
    /// Under the tab bar, against the window's right edge (the "+" menu).
    TabBarRight,
    /// Under the sidebar's header, against the sidebar's right edge (its "+").
    SidebarHeaderRight,
    /// Centred, over a scrim.
    Center,
    /// At a window position (a context menu).
    At(Point<Pixels>),
    /// Under a control, against its right edge (a header's `…` menu).
    UnderRight {
        /// The control's window bounds.
        anchor: Bounds<Pixels>,
        /// The overlay's width.
        width: f32,
    },
}

/// The overlay on screen.
struct Overlay {
    view: AnyView,
    placement: Placement,
    /// Where the keyboard was when the overlay opened, for one that hands it
    /// back when it closes (the session menu); `None` for the rest.
    restore: Option<gpui::FocusHandle>,
    _dismiss: Subscription,
}

impl std::fmt::Debug for Overlay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Overlay")
            .field("placement", &self.placement)
            .finish_non_exhaustive()
    }
}

const DEFAULT_SIDEBAR_WIDTH: f32 = 380.0;

fn clamp_overlay_y(y: Pixels, height: f32, viewport_height: Pixels) -> Pixels {
    let last_top = (viewport_height.as_f32() - height - MENU_EDGE).max(MENU_EDGE);
    px(y.as_f32().clamp(MENU_EDGE, last_top))
}

/// The window's root view.
#[derive(Debug)]
pub struct Workspace {
    state: Entity<AppState>,
    sidebar: Entity<Sidebar>,
    detail: Entity<Detail>,
    status_bar: Entity<StatusBar>,
    sidebar_width: Pixels,
    dragging: bool,
    overlay: Option<Overlay>,
    /// Where the keyboard was before the session menu handed it to the
    /// overlay it opened (Edit plugins): that overlay gives it back there.
    handoff: Option<gpui::FocusHandle>,
    /// Where the keyboard goes on the next frame: a tracked overlay closed
    /// that kept where it was (its dismissal has no window to focus with).
    refocus: Option<gpui::FocusHandle>,
    _subscriptions: Vec<Subscription>,
}

impl Workspace {
    /// Builds the view tree over `state` and focuses the sidebar.
    pub fn new(state: Entity<AppState>, window: &mut Window, cx: &mut Context<'_, Self>) -> Self {
        let sidebar = cx.new(|cx| Sidebar::new(state.clone(), cx));
        let detail = cx.new(|cx| Detail::new(state.clone(), cx));
        let status_bar = cx.new(|cx| StatusBar::new(state.clone(), cx));
        let focus = sidebar.read(cx).focus.clone();
        window.focus(&focus, cx);

        // Follow the OS appearance when the user asked for it.
        let appearance = window.observe_window_appearance(|window, cx| {
            let mode = cx.global::<Theme>().mode;
            if mode == ThemeMode::System {
                cx.set_global(Theme::resolve(mode, window.appearance()));
                cx.refresh_windows();
            }
        });

        // Views ask for an overlay through the state; build it here, where
        // there is a window to focus into.
        let overlays = cx.observe_in(&state, window, |this, state, window, cx| {
            state.update(cx, |s, cx| s.sync_refresh(window.is_visible(), false, cx));
            if let Some(request) = state.update(cx, |s, _| s.overlay.take()) {
                this.open_overlay(request, window, cx);
            }
            // A session the user chose wants its composer. Routed at the end of
            // this effect cycle: every state observer has opened the session by
            // then, and an overlay this change closes has gone.
            if state.read(cx).focus_composer.is_some() {
                cx.defer_in(window, Self::route_composer_focus);
            }
        });
        let activation = cx.observe_window_activation(window, |this, window, cx| {
            if window.is_window_active() {
                this.state
                    .update(cx, |s, cx| s.sync_refresh(window.is_visible(), true, cx));
            }
        });
        let visibility = cx.observe_window_visibility(window, |this, visible, _, cx| {
            this.state
                .update(cx, |s, cx| s.sync_refresh(visible.is_visible(), false, cx));
        });

        // When whatever had the keyboard leaves the tree (an overlay closed,
        // the open session's composer went away with its tab), nothing is
        // focused, and GPUI then routes every action and shortcut from the
        // window's root, where this view's handlers are not: the new-session
        // picker, `cmd-t` and the rest would silently do nothing. Give the
        // keyboard back to the closest surviving ancestor, else the sidebar.
        let sidebar_focus = focus.clone();
        let focus_lost = cx.on_focus_lost(window, move |_, window, cx| {
            let target = window
                .focus_lost_restore_target(cx)
                .unwrap_or_else(|| sidebar_focus.clone());
            window.focus(&target, cx);
        });

        Self {
            state,
            sidebar,
            detail,
            status_bar,
            sidebar_width: px(DEFAULT_SIDEBAR_WIDTH),
            dragging: false,
            overlay: None,
            handoff: None,
            refocus: None,
            _subscriptions: vec![appearance, overlays, focus_lost, activation, visibility],
        }
    }

    /// The sidebar's search field (the headless harness types into it).
    #[cfg(feature = "headless")]
    #[must_use]
    pub(crate) fn sidebar_search(&self, cx: &gpui::App) -> Entity<ui::TextInput> {
        self.sidebar.read(cx).search_input()
    }

    /// How far the sidebar's row list is scrolled (headless checks).
    #[cfg(feature = "headless")]
    #[must_use]
    pub(crate) fn sidebar_scroll_top(&self, cx: &gpui::App) -> f32 {
        self.sidebar.read(cx).scroll_top()
    }

    /// Where a sidebar drag of `key` would drop at `pointer` (headless
    /// checks).
    #[cfg(feature = "headless")]
    pub(crate) fn sidebar_drop_target(
        &self,
        key: crate::model::NodeKey,
        pointer: gpui::Point<gpui::Pixels>,
        cx: &mut gpui::App,
    ) -> Option<crate::model::DropTarget> {
        self.sidebar
            .update(cx, |s, cx| s.drop_target_for(key, pointer, cx))
    }

    /// The composer's text input (the headless harness types into it).
    #[must_use]
    pub fn composer_input(&self, cx: &gpui::App) -> Entity<ui::TextInput> {
        self.detail
            .read(cx)
            .session_view()
            .read(cx)
            .composer_input(cx)
    }

    /// The question card of the open session (headless checks).
    #[cfg(feature = "headless")]
    #[must_use]
    pub fn question_view(&self, cx: &gpui::App) -> Entity<super::QuestionView> {
        self.detail
            .read(cx)
            .session_view()
            .read(cx)
            .question_view()
            .clone()
    }

    /// The plan card's message field (the headless harness types into it).
    #[cfg(feature = "headless")]
    #[must_use]
    pub fn plan_feedback(&self, cx: &gpui::App) -> Entity<ui::TextInput> {
        self.detail
            .read(cx)
            .session_view()
            .read(cx)
            .plan_feedback()
            .clone()
    }

    /// "Show plan" on the plan card: scrolls the transcript to `item`
    /// (headless checks). `false` when it is not loaded.
    #[cfg(feature = "headless")]
    pub fn reveal_item(&self, item: fleet_core::ItemId, cx: &mut Context<'_, Self>) -> bool {
        let view = self.detail.read(cx).session_view().clone();
        view.update(cx, |v, cx| v.reveal_item(item, cx))
    }

    /// Whether `item`'s transcript row starts below the pinned user message
    /// (headless checks); `None` when it is not laid out.
    #[cfg(feature = "headless")]
    #[must_use]
    pub fn row_clear_of_pin(&self, item: fleet_core::ItemId, cx: &gpui::App) -> Option<bool> {
        self.detail
            .read(cx)
            .session_view()
            .read(cx)
            .row_clear_of_pin(item, cx)
    }

    /// Picks `option` on the plan card, as its button does (headless
    /// checks). `false` when no plan is waiting.
    #[cfg(feature = "headless")]
    pub fn answer_plan(&self, option: &str, cx: &mut Context<'_, Self>) -> bool {
        let view = self.detail.read(cx).session_view().clone();
        view.update(cx, |v, cx| v.answer_plan(option, cx))
    }

    /// The composer's attachment tray: names, and why something was left out
    /// (headless checks).
    #[cfg(feature = "headless")]
    #[must_use]
    pub fn composer_tray(&self, cx: &gpui::App) -> (Vec<String>, Option<String>) {
        self.detail
            .read(cx)
            .session_view()
            .read(cx)
            .composer_tray(cx)
    }

    /// The worktree page's label field, while it is open (the headless
    /// harness types into it).
    #[must_use]
    pub fn label_input(&self, cx: &gpui::App) -> Option<Entity<ui::TextInput>> {
        self.detail.read(cx).label_input().cloned()
    }

    /// The open limit field of Settings > Limits, if any.
    #[must_use]
    pub fn limit_input(&self, cx: &gpui::App) -> Option<Entity<ui::TextInput>> {
        self.detail.read(cx).limit_input().cloned()
    }

    /// Focuses the composer (the headless harness shows its caret).
    pub fn focus_composer(&self, window: &mut Window, cx: &mut Context<'_, Self>) {
        self.detail.update(cx, |d, cx| d.focus_composer(window, cx));
    }

    /// Gives the keyboard to the composer of the session the user chose, when
    /// that composer takes text. Nothing takes it from an open overlay (a
    /// dialog, a menu) or from a title or label being edited, and a session
    /// that is no longer selected gets nothing: the request is dropped.
    fn route_composer_focus(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) {
        let Some(session) = self.state.update(cx, |s, _| s.focus_composer.take()) else {
            return;
        };
        let state = self.state.read(cx);
        let selected = state.model.selection() == Some(NodeKey::Session(session));
        let editing = state.renaming.is_some() || state.labelling.is_some();
        if !selected || editing || self.overlay.is_some() {
            return;
        }
        let takes_text = self
            .detail
            .read(cx)
            .session_view()
            .read(cx)
            .composer_takes_text(session, cx);
        if takes_text {
            self.focus_composer(window, cx);
        }
    }

    /// Whether the open transcript is following its tail.
    #[must_use]
    pub fn following_tail(&self, cx: &gpui::App) -> bool {
        self.detail
            .read(cx)
            .session_view()
            .read(cx)
            .list()
            .is_following_tail()
    }

    /// The session actions menu as drawn, while it is the open overlay: its
    /// rows and the keyboard's row (headless checks).
    #[cfg(any(test, feature = "headless"))]
    #[must_use]
    pub(crate) fn session_menu_probe(
        &self,
        cx: &gpui::App,
    ) -> Option<super::session_menu::MenuProbe> {
        let menu = self
            .overlay
            .as_ref()?
            .view
            .clone()
            .downcast::<SessionMenu>()
            .ok()?;
        Some(menu.read(cx).probe(cx))
    }

    /// Sets the sidebar's width, as a drag of its edge would (headless shots
    /// of a narrow window).
    #[cfg(feature = "headless")]
    pub fn set_sidebar_width(&mut self, width: f32, window: &Window, cx: &mut Context<'_, Self>) {
        self.sidebar_width = ui::sidebar_width_for(px(width), window.viewport_size().width);
        cx.notify();
    }

    /// Closes the overlay, as Escape does.
    pub fn close_overlay(&mut self, cx: &mut Context<'_, Self>) {
        self.close_group_editor(cx);
        self.dismiss(cx);
    }

    /// Whether an overlay is open (the headless harness checks).
    #[must_use]
    pub const fn has_overlay(&self) -> bool {
        self.overlay.is_some()
    }

    /// The group whose configure popover is open (tests).
    #[cfg(any(test, feature = "headless"))]
    #[must_use]
    pub fn group_editor_open(&self, cx: &gpui::App) -> Option<fleet_core::WorktreeGroupId> {
        let view = self
            .overlay
            .as_ref()?
            .view
            .clone()
            .downcast::<GroupEditor>()
            .ok()?;
        Some(view.read(cx).group())
    }

    /// The row whose context menu is open, and whether its group submenu
    /// shows (tests).
    #[cfg(any(test, feature = "headless"))]
    #[must_use]
    pub fn row_menu_open(&self, cx: &gpui::App) -> Option<(NodeKey, bool)> {
        let view = self
            .overlay
            .as_ref()?
            .view
            .clone()
            .downcast::<RowMenu>()
            .ok()?;
        Some(view.read(cx).shown())
    }

    /// Whether the open overlay is the removal confirmation (tests).
    #[cfg(any(test, feature = "headless"))]
    #[must_use]
    pub fn remove_confirmation_open(&self) -> bool {
        self.overlay
            .as_ref()
            .is_some_and(|o| o.view.clone().downcast::<ConfirmRemoveSession>().is_ok())
    }

    fn open_overlay(
        &mut self,
        request: OverlayRequest,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) {
        let state = self.state.clone();
        let (view, placement, focus): (AnyView, Placement, gpui::FocusHandle) = match request {
            OverlayRequest::NewSession(worktree) => {
                let e = cx.new(|cx| NewSessionMenu::new(state, worktree, cx));
                let focus = e.focus_handle(cx);
                self.track(&e, cx);
                (e.into(), Placement::TabBarRight, focus)
            }
            OverlayRequest::ProjectsMenu => {
                let e = cx.new(|cx| ProjectsMenu::new(state, cx));
                let focus = e.focus_handle(cx);
                self.track(&e, cx);
                (e.into(), Placement::SidebarHeaderRight, focus)
            }
            OverlayRequest::NavFilter { at } => {
                // The Filter button (or the field) had the keyboard: Escape,
                // Clear filters and a click away give it back.
                let restore = window.focused(cx);
                let e = cx.new(|cx| NavFilterMenu::new(state, at, window, cx));
                let focus = e.focus_handle(cx);
                let sub =
                    cx.subscribe_in(&e, window, |this, menu, _: &DismissEvent, window, cx| {
                        this.close_overlay_with(menu.read(cx).focus_after(), window, cx);
                    });
                self.overlay = Some(Overlay {
                    view: e.clone().into(),
                    placement: Placement::Center,
                    restore,
                    _dismiss: sub,
                });
                (e.into(), Placement::At(at), focus)
            }
            OverlayRequest::TabMenu { session, at } => {
                let e = cx.new(|cx| TabMenu::new(state, session, cx));
                let focus = e.focus_handle(cx);
                self.track(&e, cx);
                (e.into(), Placement::At(at), focus)
            }
            OverlayRequest::SessionMenu { session, anchor } => {
                // The header buttons this menu replaced never took the
                // keyboard; the menu must, so it hands it back on closing.
                let restore = window.focused(cx);
                let e = cx.new(|cx| SessionMenu::new(state, session, anchor, window, cx));
                let focus = e.focus_handle(cx);
                let sub =
                    cx.subscribe_in(&e, window, |this, menu, _: &DismissEvent, window, cx| {
                        let after = menu.read(cx).focus_after();
                        this.close_overlay_with(after, window, cx);
                    });
                self.overlay = Some(Overlay {
                    view: e.clone().into(),
                    placement: Placement::Center,
                    restore,
                    _dismiss: sub,
                });
                (
                    e.into(),
                    Placement::UnderRight {
                        anchor,
                        width: SESSION_MENU_WIDTH,
                    },
                    focus,
                )
            }
            OverlayRequest::OpenIn { worktree, anchor } => {
                let restore = window.focused(cx);
                let e = cx
                    .new(|cx| super::open_in::OpenInMenu::new(state, worktree, anchor, window, cx));
                let focus = e.focus_handle(cx);
                let sub =
                    cx.subscribe_in(&e, window, |this, menu, _: &DismissEvent, window, cx| {
                        this.close_overlay_with(menu.read(cx).focus_after(), window, cx);
                    });
                self.overlay = Some(Overlay {
                    view: e.clone().into(),
                    placement: Placement::Center,
                    restore,
                    _dismiss: sub,
                });
                (
                    e.into(),
                    Placement::UnderRight {
                        anchor,
                        width: super::open_in::MENU_WIDTH,
                    },
                    focus,
                )
            }
            OverlayRequest::GroupEditor { group, at } => {
                let at = point(
                    at.x,
                    clamp_overlay_y(at.y, GROUP_EDITOR_MAX_HEIGHT, window.viewport_size().height),
                );
                let e = cx.new(|cx| GroupEditor::new(&state, group, window, cx));
                let focus = e.read(cx).first_focus(cx);
                self.track(&e, cx);
                (e.into(), Placement::At(at), focus)
            }
            OverlayRequest::RowMenu { key, at } => {
                let height = row_menu_height(state.read(cx).can_group(), key, window);
                let at = point(
                    at.x,
                    clamp_overlay_y(at.y, height, window.viewport_size().height),
                );
                let e = cx.new(|cx| RowMenu::new(state, key, at, cx));
                let focus = e.focus_handle(cx);
                self.track(&e, cx);
                (e.into(), Placement::At(at), focus)
            }
            OverlayRequest::RemoveWorktree(worktree) => {
                let e = cx.new(|cx| ConfirmRemoveWorktree::new(state, worktree, cx));
                let focus = e.focus_handle(cx);
                self.track(&e, cx);
                (e.into(), Placement::Center, focus)
            }
            OverlayRequest::ConfirmHandoff => {
                let e = cx.new(|cx| ConfirmHandoff::new(state, cx));
                let focus = e.focus_handle(cx);
                self.track(&e, cx);
                (e.into(), Placement::Center, focus)
            }
            OverlayRequest::ConfirmDismissPlan(plan) => {
                let e = cx.new(|cx| super::overlay::ConfirmDismissPlan::new(state, plan, cx));
                let focus = e.focus_handle(cx);
                self.track(&e, cx);
                (e.into(), Placement::Center, focus)
            }
            OverlayRequest::ConfirmRemoveSession { session } => {
                let e = cx.new(|cx| ConfirmRemoveSession::new(state, session, cx));
                let focus = e.focus_handle(cx);
                self.track(&e, cx);
                (e.into(), Placement::Center, focus)
            }
            OverlayRequest::RestartDaemon => {
                let e = cx.new(|cx| ConfirmRestartDaemon::new(state, cx));
                let focus = e.focus_handle(cx);
                self.track(&e, cx);
                (e.into(), Placement::Center, focus)
            }
            OverlayRequest::CanopySignOut => {
                let e = cx.new(|cx| ConfirmCanopySignOut::new(state, cx));
                let focus = e.focus_handle(cx);
                self.track(&e, cx);
                (e.into(), Placement::Center, focus)
            }
            OverlayRequest::EndpointForm => {
                let e = cx.new(|cx| EndpointFormDialog::new(&state, cx));
                let focus = e.read(cx).first_focus(cx);
                self.track(&e, cx);
                (e.into(), Placement::Center, focus)
            }
            OverlayRequest::EditScheduled(id) => {
                let e = cx.new(|cx| ScheduledEditDialog::new(state, id, cx));
                let focus = e.read(cx).first_focus(cx);
                self.track(&e, cx);
                (e.into(), Placement::Center, focus)
            }
            OverlayRequest::McpServerForm => {
                let e = cx.new(|cx| McpFormDialog::new(&state, cx));
                let focus = e.read(cx).first_focus(cx);
                self.track(&e, cx);
                (e.into(), Placement::Center, focus)
            }
            OverlayRequest::RemoveMcpServer => {
                let e = cx.new(|cx| ConfirmRemoveMcpServer::new(state, cx));
                let focus = e.focus_handle(cx);
                self.track(&e, cx);
                (e.into(), Placement::Center, focus)
            }
            OverlayRequest::RemoveEndpoint => {
                let e = cx.new(|cx| ConfirmRemoveEndpoint::new(state, cx));
                let focus = e.focus_handle(cx);
                self.track(&e, cx);
                (e.into(), Placement::Center, focus)
            }
            OverlayRequest::RemoveProject(project) => {
                let e = cx.new(|cx| ConfirmRemoveProject::new(state, project, cx));
                let focus = e.focus_handle(cx);
                self.track(&e, cx);
                (e.into(), Placement::Center, focus)
            }
            OverlayRequest::DetachWorktree(worktree) => {
                let e = cx.new(|cx| ConfirmDetachWorktree::new(state, worktree, cx));
                let focus = e.focus_handle(cx);
                self.track(&e, cx);
                (e.into(), Placement::Center, focus)
            }
            OverlayRequest::SessionPlugins(session) => {
                self.plugins_panel(PluginTarget::Session(session), cx)
            }
            OverlayRequest::ProjectPlugins(project) => {
                self.plugins_panel(PluginTarget::Project(project), cx)
            }
            OverlayRequest::ImportFromCanopy => {
                let e = cx.new(|cx| ImportDialog::new(state, cx));
                let focus = e.focus_handle(cx);
                self.track(&e, cx);
                (e.into(), Placement::Center, focus)
            }
            OverlayRequest::AddPlugin => self.source_dialog(false, cx),
            OverlayRequest::AddMarketplace => self.source_dialog(true, cx),
            OverlayRequest::RemovePlugin => {
                let e = cx.new(|cx| ConfirmRemovePlugin::new(state, cx));
                let focus = e.focus_handle(cx);
                self.track(&e, cx);
                (e.into(), Placement::Center, focus)
            }
            OverlayRequest::AttachWorktree(project) => {
                self.form(FormKind::AttachWorktree(project), cx)
            }
            OverlayRequest::NewWorktree(project) => self.form(FormKind::NewWorktree(project), cx),
            OverlayRequest::AddProject => {
                let e = cx.new(|cx| AddProjectDialog::new(state, cx));
                let focus = e.read(cx).first_focus(cx);
                self.track(&e, cx);
                (e.into(), Placement::Center, focus)
            }
        };
        window.focus(&focus, cx);
        if let Some(overlay) = &mut self.overlay {
            overlay.view = view;
            overlay.placement = placement;
        }
        cx.notify();
    }

    fn plugins_panel(
        &mut self,
        target: PluginTarget,
        cx: &mut Context<'_, Self>,
    ) -> (AnyView, Placement, gpui::FocusHandle) {
        let state = self.state.clone();
        let e = cx.new(|cx| PluginsPanel::new(state, target, cx));
        let focus = e.focus_handle(cx);
        self.track(&e, cx);
        (e.into(), Placement::Center, focus)
    }

    fn source_dialog(
        &mut self,
        marketplace: bool,
        cx: &mut Context<'_, Self>,
    ) -> (AnyView, Placement, gpui::FocusHandle) {
        let state = self.state.clone();
        let e = cx.new(|cx| SourceDialog::new(state, marketplace, cx));
        let focus = e.read(cx).first_focus(cx);
        self.track(&e, cx);
        (e.into(), Placement::Center, focus)
    }

    /// The add-plugin or add-marketplace dialog on screen, if one is.
    #[cfg(feature = "headless")]
    fn open_source_dialog(&self) -> Option<Entity<SourceDialog>> {
        self.overlay
            .as_ref()
            .and_then(|o| o.view.clone().downcast::<SourceDialog>().ok())
    }

    /// Fills the open add dialog's fields (the headless harness).
    #[cfg(feature = "headless")]
    pub fn fill_source_dialog(
        &mut self,
        form: &crate::model::SourceForm,
        cx: &mut Context<'_, Self>,
    ) {
        if let Some(dialog) = self.open_source_dialog() {
            dialog.update(cx, |d, cx| d.fill(form, cx));
        }
    }

    /// Presses the open add dialog's primary button (the headless harness).
    #[cfg(feature = "headless")]
    pub fn press_source_primary(&mut self, cx: &mut Context<'_, Self>) {
        if let Some(dialog) = self.open_source_dialog() {
            dialog.update(cx, SourceDialog::press_primary);
        }
    }

    /// Presses the open add dialog's Browse button (the headless harness).
    #[cfg(feature = "headless")]
    pub fn press_source_browse(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) {
        if let Some(dialog) = self.open_source_dialog() {
            dialog.update(cx, |d, cx| d.browse_now(window, cx));
        }
    }

    /// The endpoint form on screen, if one is.
    #[cfg(feature = "headless")]
    fn open_endpoint_dialog(&self) -> Option<Entity<EndpointFormDialog>> {
        self.overlay
            .as_ref()
            .and_then(|o| o.view.clone().downcast::<EndpointFormDialog>().ok())
    }

    /// Fills the open endpoint form as if typed (the headless harness).
    #[cfg(feature = "headless")]
    pub fn fill_endpoint_form(
        &mut self,
        name: &str,
        url: &str,
        secret: &str,
        cx: &mut Context<'_, Self>,
    ) -> bool {
        self.open_endpoint_dialog()
            .map(|d| d.update(cx, |d, cx| d.fill(name, url, secret, cx)))
            .is_some()
    }

    /// Adds and fills a model-map row of the open endpoint form (the
    /// headless harness).
    #[cfg(feature = "headless")]
    pub fn map_endpoint_model(&mut self, from: &str, to: &str, cx: &mut Context<'_, Self>) {
        if let Some(d) = self.open_endpoint_dialog() {
            d.update(cx, |d, cx| d.map_model(from, to, cx));
        }
    }

    /// Presses **Save** (or **Save and test**) of the open endpoint form (the
    /// headless harness).
    #[cfg(feature = "headless")]
    pub fn press_endpoint_save(&mut self, then_test: bool, cx: &mut Context<'_, Self>) {
        if let Some(d) = self.open_endpoint_dialog() {
            d.update(cx, |d, cx| d.press_save(then_test, cx));
        }
    }

    /// What the open endpoint form's credential field holds (the headless
    /// harness).
    #[cfg(feature = "headless")]
    pub fn endpoint_secret_text(&self, cx: &gpui::App) -> Option<String> {
        self.open_endpoint_dialog()
            .map(|d| d.read(cx).secret_input_text(cx))
    }

    /// Every problem of the open endpoint form (the headless harness).
    #[cfg(feature = "headless")]
    pub fn endpoint_problems(&self, cx: &gpui::App) -> Option<crate::model::FormErrors> {
        self.open_endpoint_dialog().map(|d| d.read(cx).problems())
    }

    /// Whether the background-work warning before a handoff is open (the
    /// headless harness).
    #[cfg(feature = "headless")]
    #[must_use]
    pub fn handoff_confirm_open(&self) -> bool {
        self.overlay
            .as_ref()
            .is_some_and(|o| o.view.clone().downcast::<ConfirmHandoff>().is_ok())
    }

    /// The open background-work warning's text (the headless harness).
    #[cfg(feature = "headless")]
    #[must_use]
    pub fn handoff_confirm_text(&self, cx: &gpui::App) -> Option<String> {
        self.overlay
            .as_ref()
            .and_then(|o| o.view.clone().downcast::<ConfirmHandoff>().ok())
            .map(|dialog| dialog.read(cx).body(cx))
    }

    /// Presses **Change harness** in the open background-work warning (the
    /// headless harness).
    #[cfg(feature = "headless")]
    pub fn accept_handoff(&mut self, cx: &mut Context<'_, Self>) {
        let dialog = self
            .overlay
            .as_ref()
            .and_then(|o| o.view.clone().downcast::<ConfirmHandoff>().ok());
        if let Some(dialog) = dialog {
            dialog.update(cx, ConfirmHandoff::press_accept);
        }
    }

    /// Presses **Remove profile** in the open confirmation (the headless
    /// harness).
    #[cfg(feature = "headless")]
    pub fn confirm_endpoint_removal(&mut self, cx: &mut Context<'_, Self>) {
        let dialog = self
            .overlay
            .as_ref()
            .and_then(|o| o.view.clone().downcast::<ConfirmRemoveEndpoint>().ok());
        if let Some(dialog) = dialog {
            dialog.update(cx, ConfirmRemoveEndpoint::press_confirm);
        }
    }

    /// The plugins ticked in the open marketplace dialog's preview.
    #[cfg(feature = "headless")]
    pub fn source_dialog_ticked(&self, cx: &gpui::App) -> Option<Vec<compact_str::CompactString>> {
        self.open_source_dialog().and_then(|d| d.read(cx).ticked())
    }

    /// Unticks a plugin in the open marketplace dialog (the headless harness).
    #[cfg(feature = "headless")]
    pub fn untick_source_plugin(&mut self, plugin: &str, cx: &mut Context<'_, Self>) {
        if let Some(dialog) = self.open_source_dialog() {
            dialog.update(cx, |d, cx| d.untick(plugin, cx));
        }
    }

    /// Expands a plugin in the open plugins panel (the headless harness).
    #[cfg(feature = "headless")]
    pub fn expand_plugin(&mut self, plugin: &str, cx: &mut Context<'_, Self>) {
        let panel = self
            .overlay
            .as_ref()
            .and_then(|o| o.view.clone().downcast::<PluginsPanel>().ok());
        if let Some(panel) = panel {
            panel.update(cx, |p, cx| p.expand(plugin, cx));
        }
    }

    /// Opens the `which` ("model" or "effort") dropdown of the open
    /// new-session picker (the headless harness).
    #[cfg(feature = "headless")]
    pub fn open_picker_menu(
        &mut self,
        which: &str,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) {
        let picker = self
            .overlay
            .as_ref()
            .and_then(|o| o.view.clone().downcast::<NewSessionMenu>().ok());
        if let Some(picker) = picker {
            picker.update(cx, |p, cx| p.open_menu(which, window, cx));
        }
    }

    /// The session view (the headless harness scrolls its list).
    #[cfg(any(test, feature = "headless"))]
    #[must_use]
    pub fn session_view(&self, cx: &gpui::App) -> Entity<crate::views::SessionView> {
        self.detail.read(cx).session_view().clone()
    }

    /// Opens or closes the session page's background drawer (the headless
    /// harness).
    #[cfg(feature = "headless")]
    pub fn set_background_open(&mut self, open: bool, cx: &mut Context<'_, Self>) {
        let view = self.detail.read(cx).session_view().clone();
        view.update(cx, |v, cx| v.set_background_open(open, cx));
    }

    /// Flips the disclosure of a transcript row (the headless harness).
    #[cfg(feature = "headless")]
    pub fn toggle_transcript_item(&mut self, item: fleet_core::ItemId, cx: &mut Context<'_, Self>) {
        let view = self.detail.read(cx).session_view().clone();
        view.update(cx, |v, cx| v.toggle_item(item, cx));
    }

    /// Opens the `which` dropdown of the composer footer (the headless
    /// harness).
    #[cfg(feature = "headless")]
    pub fn open_composer_menu(
        &mut self,
        which: &str,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) {
        let controls = self
            .detail
            .read(cx)
            .session_view()
            .read(cx)
            .composer_controls(cx);
        controls.update(cx, |c, cx| c.open_menu(which, window, cx));
    }

    /// Whether the `which` ("model" or "effort") menu of the composer footer
    /// is open (the headless harness).
    #[cfg(feature = "headless")]
    #[must_use]
    pub fn composer_menu_open(&self, which: &str, cx: &gpui::App) -> bool {
        self.detail
            .read(cx)
            .session_view()
            .read(cx)
            .composer_controls(cx)
            .read(cx)
            .menu_open(which, cx)
    }

    /// Whether a typeahead list is open over the composer's input (the
    /// headless harness).
    #[cfg(feature = "headless")]
    #[must_use]
    pub fn typeahead_open(&self, cx: &gpui::App) -> bool {
        self.composer_input(cx).read(cx).is_typeahead_open()
    }

    /// The reason the open add-project dialog shows, if it shows one (the
    /// headless harness).
    #[cfg(feature = "headless")]
    #[must_use]
    pub fn add_project_error(&self, cx: &gpui::App) -> Option<String> {
        let dialog = self
            .overlay
            .as_ref()
            .and_then(|o| o.view.clone().downcast::<AddProjectDialog>().ok())?;
        dialog.read(cx).shown_error().map(str::to_owned)
    }

    /// Types a folder into the open import dialog's "Look in another folder"
    /// field (`Some`), or presses Look here (`None`) (the headless harness).
    #[cfg(feature = "headless")]
    pub fn drive_import_lookup(&mut self, text: Option<&str>, cx: &mut Context<'_, Self>) {
        let dialog = self
            .overlay
            .as_ref()
            .and_then(|o| o.view.clone().downcast::<ImportDialog>().ok());
        if let Some(dialog) = dialog {
            dialog.update(cx, |d, cx| match text {
                Some(text) => d.type_path(text, cx),
                None => d.press_look_here(cx),
            });
        }
    }

    /// The reason the open import dialog shows under its folder field for a
    /// folder it refused to send (the headless harness).
    #[cfg(feature = "headless")]
    #[must_use]
    pub fn import_path_error(&self, cx: &gpui::App) -> Option<String> {
        let dialog = self
            .overlay
            .as_ref()
            .and_then(|o| o.view.clone().downcast::<ImportDialog>().ok())?;
        dialog.read(cx).shown_path_error().map(str::to_owned)
    }

    /// Drives the open add-project dialog (the headless harness).
    #[cfg(feature = "headless")]
    pub fn drive_add_project(&mut self, step: AddProjectStep<'_>, cx: &mut Context<'_, Self>) {
        let dialog = self
            .overlay
            .as_ref()
            .and_then(|o| o.view.clone().downcast::<AddProjectDialog>().ok());
        if let Some(dialog) = dialog {
            dialog.update(cx, |d, cx| match step {
                AddProjectStep::Type(text) => d.type_text(text, cx),
                AddProjectStep::Picked(path) => d.picked(&[path.into()], cx),
                AddProjectStep::Submit => d.press_submit(cx),
            });
        }
    }

    fn form(
        &mut self,
        kind: FormKind,
        cx: &mut Context<'_, Self>,
    ) -> (AnyView, Placement, gpui::FocusHandle) {
        let state = self.state.clone();
        let e = cx.new(|cx| FormDialog::new(state, kind, cx));
        let focus = e.read(cx).first_focus(cx);
        self.track(&e, cx);
        (e.into(), Placement::Center, focus)
    }

    /// Starts watching an overlay entity for its dismissal.
    fn track<V: gpui::EventEmitter<DismissEvent> + gpui::Render + 'static>(
        &mut self,
        entity: &Entity<V>,
        cx: &mut Context<'_, Self>,
    ) {
        let sub = cx.subscribe(entity, |this, _, _: &DismissEvent, cx| this.dismiss(cx));
        self.overlay = Some(Overlay {
            view: gpui::AnyView::from(entity.clone()),
            placement: Placement::Center,
            // Opened by the session menu (Edit plugins): the keyboard goes
            // back where it was before the menu when this closes.
            restore: self.handoff.take(),
            _dismiss: sub,
        });
    }

    fn dismiss(&mut self, cx: &mut Context<'_, Self>) {
        if let Some(overlay) = self.overlay.take() {
            self.refocus = overlay.restore;
            let focus = self.sidebar.read(cx).focus.clone();
            cx.defer(move |cx| {
                // The sidebar takes focus back unless something else (a
                // freshly created session's composer) already claimed it.
                let _ = focus;
                let _ = cx;
            });
            cx.notify();
        }
    }

    fn close_group_editor(&self, cx: &mut Context<'_, Self>) {
        let Some(editor) = self
            .overlay
            .as_ref()
            .and_then(|overlay| overlay.view.clone().downcast::<GroupEditor>().ok())
        else {
            return;
        };
        editor.update(cx, GroupEditor::close_from_workspace);
    }

    /// Closes the overlay and sends the keyboard where `after` says: back
    /// where it was when the overlay opened (if the overlay kept that), on to
    /// the next overlay, or nowhere.
    fn close_overlay_with(
        &mut self,
        after: FocusAfter,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) {
        self.close_group_editor(cx);
        if let Some(overlay) = self.overlay.take() {
            match after {
                FocusAfter::Restore => {
                    if let Some(focus) = overlay.restore {
                        window.focus(&focus, cx);
                    }
                }
                FocusAfter::HandOff => self.handoff = overlay.restore,
                FocusAfter::Leave => {}
            }
            cx.notify();
        }
    }

    fn overlay_layer(
        &self,
        sidebar_width: Pixels,
        cx: &mut Context<'_, Self>,
    ) -> Option<impl IntoElement + use<>> {
        let overlay = self.overlay.as_ref()?;
        let t = *cx.global::<Theme>();
        // A click away closes the overlay and, for a menu that took the
        // keyboard from somewhere, gives it back.
        let close = cx.listener(|this, _: &MouseDownEvent, window, cx| {
            this.commit_group_editor(cx);
            this.close_overlay_with(FocusAfter::Restore, window, cx);
        });
        let close_secondary = cx.listener(|this, _: &MouseDownEvent, window, cx| {
            this.commit_group_editor(cx);
            this.close_overlay_with(FocusAfter::Restore, window, cx);
        });
        let modal = matches!(overlay.placement, Placement::Center);
        let content = div()
            .on_mouse_down(MouseButton::Left, |_, _, cx| cx.stop_propagation())
            .on_mouse_down(MouseButton::Right, |_, _, cx| cx.stop_propagation())
            .child(overlay.view.clone());
        let positioned = match overlay.placement {
            Placement::TabBarRight => div()
                .absolute()
                .top(px(TAB_BAR_HEIGHT - 2.))
                .right(px(8.))
                .child(content),
            Placement::SidebarHeaderRight => div()
                .absolute()
                .top(px(TAB_BAR_HEIGHT - 2.))
                .left((sidebar_width - px(PROJECTS_MENU_WIDTH + 8.)).max(px(8.)))
                .child(content),
            Placement::At(at) => div().absolute().left(at.x).top(at.y).child(content),
            Placement::UnderRight { anchor, width } => div()
                .absolute()
                .left((anchor.right() - px(width)).max(px(MENU_EDGE)))
                .top(anchor.bottom() + px(MENU_GAP))
                .child(content),
            Placement::Center => div().child(content),
        };
        Some(deferred(
            div()
                .id("overlay")
                .absolute()
                .inset_0()
                .occlude()
                .when(modal, |d| {
                    d.bg(t.overlay_scrim).flex().items_center().justify_center()
                })
                .on_mouse_down(MouseButton::Left, close)
                .on_mouse_down(MouseButton::Right, close_secondary)
                .child(positioned),
        ))
    }

    /// A click-away closes the group editor after it commits the current name.
    fn commit_group_editor(&mut self, cx: &mut Context<'_, Self>) {
        let Some(editor) = self
            .overlay
            .as_ref()
            .and_then(|overlay| overlay.view.clone().downcast::<GroupEditor>().ok())
        else {
            return;
        };
        editor.update(cx, GroupEditor::commit_label);
    }
}

impl Render for Workspace {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        cx.global::<Perf>().frame_begin();
        if let Some(focus) = self.refocus.take() {
            window.focus(&focus, cx);
        }
        let theme = *cx.global::<Theme>();
        let dragging = self.dragging;
        let sidebar_width = ui::sidebar_width_for(self.sidebar_width, window.viewport_size().width);

        div()
            .id("workspace")
            .key_context("Workspace")
            .size_full()
            .flex()
            .flex_col()
            .bg(theme.bg_base)
            .text_color(theme.fg_primary)
            .font_family(typography::SANS)
            .type_xs()
            .on_action(cx.listener(|this, _: &FocusSidebar, window, cx| {
                let focus = this.sidebar.read(cx).focus.clone();
                window.focus(&focus, cx);
            }))
            .on_action(cx.listener(|this, _: &NewTab, _, cx| {
                this.state.update(cx, AppState::request_new_session);
            }))
            .on_action(cx.listener(|this, _: &CloseTab, _, cx| {
                let active = this.state.read(cx).model.active_tab();
                if let Some(id) = active {
                    this.state.update(cx, |s, cx| s.close_tab(id, cx));
                }
            }))
            .on_action(cx.listener(|this, _: &AddProject, _, cx| {
                this.state.update(cx, |s, cx| {
                    s.overlay = Some(OverlayRequest::AddProject);
                    cx.notify();
                });
            }))
            .on_action(cx.listener(|this, _: &ImportFromCanopy, _, cx| {
                this.state.update(cx, |s, cx| {
                    s.overlay = Some(OverlayRequest::ImportFromCanopy);
                    cx.notify();
                });
            }))
            .on_action(cx.listener(|this, _: &FocusComposer, window, cx| {
                this.detail.update(cx, |d, cx| d.focus_composer(window, cx));
            }))
            .on_action(cx.listener(|this, _: &ShowPlugins, _, cx| {
                this.state.update(cx, |s, cx| s.open_plugins_page(None, cx));
            }))
            .on_action(cx.listener(|this, _: &OpenSettings, _, cx| {
                this.state
                    .update(cx, |s, cx| s.open_settings_page(None, cx));
            }))
            .on_action(cx.listener(|this, _: &NextSettingsSection, _, cx| {
                this.state
                    .update(cx, |s, cx| s.step_settings_section(1, cx));
            }))
            .on_action(cx.listener(|this, _: &PrevSettingsSection, _, cx| {
                this.state
                    .update(cx, |s, cx| s.step_settings_section(-1, cx));
            }))
            .on_action(cx.listener(|this, _: &ExpandAll, _, cx| {
                this.state.update(cx, |s, cx| {
                    s.model.expand_all();
                    cx.notify();
                });
            }))
            .on_action(cx.listener(|this, _: &CollapseAll, _, cx| {
                this.state.update(cx, |s, cx| {
                    s.model.collapse_all();
                    cx.notify();
                });
            }))
            .on_mouse_move(cx.listener(|this, ev: &MouseMoveEvent, window, cx| {
                if this.dragging && ev.dragging() {
                    this.sidebar_width =
                        ui::sidebar_width_for(ev.position.x, window.viewport_size().width);
                    cx.notify();
                }
            }))
            .on_mouse_up(
                MouseButton::Left,
                cx.listener(|this, _: &MouseUpEvent, _, cx| {
                    if this.dragging {
                        this.dragging = false;
                        cx.notify();
                    }
                }),
            )
            .children(daemon_notice(&self.state, cx))
            .child(
                div()
                    .flex_1()
                    .min_h_0()
                    .w_full()
                    .flex()
                    .flex_row()
                    .child(
                        div()
                            .flex_none()
                            .w(sidebar_width)
                            .h_full()
                            .child(self.sidebar.clone()),
                    )
                    .child(
                        ui::handle(&theme, dragging, hairline(window)).on_mouse_down(
                            MouseButton::Left,
                            cx.listener(|this, _: &MouseDownEvent, _, cx| {
                                this.dragging = true;
                                cx.notify();
                            }),
                        ),
                    )
                    .child(
                        div()
                            .relative()
                            .flex_1()
                            .min_w_0()
                            .h_full()
                            .child(self.detail.clone())
                            .children(toast_stack(&self.state, cx)),
                    ),
            )
            .child(self.status_bar.clone())
            .children(self.overlay_layer(sidebar_width, cx))
            // Zero-size probe: its paint runs last, so it marks the end of the
            // frame's CPU work for the frame-time statistics, and every view
            // has rendered: the clock schedules the one wake its time-relative
            // text asked for.
            .child(
                canvas(
                    |_, _, _| (),
                    |_, (), window, cx| {
                        cx.global::<Perf>().frame_end();
                        clock::frame_end(window, cx);
                    },
                )
                .absolute()
                .size_0(),
            )
    }
}
