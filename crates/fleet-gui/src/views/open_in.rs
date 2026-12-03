//! Canopy's worktree Open in split control and installed-application menu.

use std::cell::Cell;
use std::rc::Rc;

use fleet_core::WorktreeId;
use gpui::{
    App, Bounds, ClipboardItem, Context, DismissEvent, Entity, EventEmitter, FocusHandle,
    Focusable, InteractiveElement as _, IntoElement, ParentElement as _, Pixels, Render,
    StatefulInteractiveElement as _, Styled as _, Subscription, Window, canvas, div, img, px,
};

use super::session_menu::FocusAfter;
use crate::actions::OVERLAY_CONTEXT;
use crate::model::NodeKey;
use crate::open_in::Target;
use crate::state::AppState;
use crate::ui::text_input::Cancel;
use crate::ui::{
    Button, IconName, IconSize, MENU_CONTEXT, MenuChoose, MenuDown, MenuItem, MenuSurface, MenuUp,
    SplitButton, menu_divider, menu_label, menu_step,
};

pub(super) const MENU_WIDTH: f32 = 220.;

fn app_icon(target: &Target) -> impl IntoElement + use<> {
    div().flex_none().size(px(IconSize::Md.px())).children(
        target
            .icon
            .as_ref()
            .map(|icon| img(icon.clone()).size(px(IconSize::Md.px()))),
    )
}

/// The primary opens the remembered app; the chevron always opens the picker.
pub(super) fn button(
    state: &Entity<AppState>,
    worktree: WorktreeId,
    cx: &App,
) -> impl IntoElement + use<> {
    let app = state.read(cx);
    let preferred = app
        .open_in
        .preferred(app.settings.prefs.prefs().last_open_app.as_deref());
    let anchor = Rc::new(Cell::new(Bounds::default()));
    let for_primary = Rc::clone(&anchor);
    let for_menu = Rc::clone(&anchor);
    let primary_state = state.clone();
    let menu_state = state.clone();
    let label = preferred.map_or_else(
        || "Open in…".to_owned(),
        |app| format!("Open in {}", app.name),
    );
    let mut primary = Button::new("worktree-open-app", "Open in")
        .aria_label(label.clone())
        .tooltip(Some(label))
        .disabled(app.open_in.launching)
        .on_click(move |_, _, cx| {
            primary_state.update(cx, |s, cx| {
                s.open_worktree_in(worktree, None, for_primary.get(), cx);
            });
        });
    if let Some(target) = preferred {
        primary = primary.leading(app_icon(target));
    }
    let menu = Button::icon_only("worktree-open-menu", IconName::ChevronDown)
        .aria_label("Choose application")
        .tooltip(Some("Choose application"))
        .on_click(move |_, _, cx| {
            menu_state.update(cx, |s, cx| s.open_in_menu(worktree, for_menu.get(), cx));
        });
    div()
        .flex_none()
        .relative()
        .child(SplitButton::new(primary, menu))
        .child(
            canvas(move |bounds, _, _| anchor.set(bounds), |_, (), _, _| {})
                .absolute()
                .size_full(),
        )
}

/// Discovery may replace or reorder targets while the menu is open. Keep the
/// user's action by identity, including Copy path independently of app count.
#[derive(Clone, Copy, PartialEq, Eq)]
enum MenuChoice {
    App(&'static str),
    CopyPath,
}

impl MenuChoice {
    fn index(self, targets: &[Target]) -> Option<usize> {
        match self {
            Self::App(id) => targets.iter().position(|target| target.id == id),
            Self::CopyPath => Some(targets.len()),
        }
    }

    fn at(ix: usize, targets: &[Target]) -> Option<Self> {
        if ix == targets.len() {
            Some(Self::CopyPath)
        } else {
            targets.get(ix).map(|target| Self::App(target.id))
        }
    }
}

pub(super) struct OpenInMenu {
    state: Entity<AppState>,
    worktree: WorktreeId,
    anchor: Bounds<Pixels>,
    focus: FocusHandle,
    highlight: Option<MenuChoice>,
    scroll: gpui::ScrollHandle,
    focus_after: FocusAfter,
    closed: bool,
    _subs: [Subscription; 2],
}

impl EventEmitter<DismissEvent> for OpenInMenu {}
impl Focusable for OpenInMenu {
    fn focus_handle(&self, _: &App) -> FocusHandle {
        self.focus.clone()
    }
}

impl OpenInMenu {
    pub(super) fn new(
        state: Entity<AppState>,
        worktree: WorktreeId,
        anchor: Bounds<Pixels>,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) -> Self {
        let focus = cx.focus_handle();
        let page = cx.observe(&state, |this: &mut Self, state, cx| {
            let state = state.read(cx);
            if state.model.selection() != Some(NodeKey::Worktree(this.worktree))
                || state.settings_page_open()
                || state.plugins_page_open()
            {
                this.close(FocusAfter::Leave, cx);
            } else {
                cx.notify();
            }
        });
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
            worktree,
            anchor,
            focus,
            highlight: None,
            scroll: gpui::ScrollHandle::new(),
            focus_after: FocusAfter::Restore,
            closed: false,
            _subs: [page, blur],
        }
    }

    pub(super) const fn focus_after(&self) -> FocusAfter {
        self.focus_after
    }

    fn close(&mut self, after: FocusAfter, cx: &mut Context<'_, Self>) {
        if self.closed {
            return;
        }
        self.closed = true;
        self.focus_after = after;
        cx.emit(DismissEvent);
    }

    fn hover(&mut self, choice: MenuChoice, on: bool, cx: &mut Context<'_, Self>) {
        self.highlight = if on {
            Some(choice)
        } else {
            self.highlight.filter(|h| *h != choice)
        };
        cx.notify();
    }

    fn step(&mut self, delta: isize, cx: &mut Context<'_, Self>) {
        let targets = &self.state.read(cx).open_in.targets;
        let current = self.highlight.and_then(|choice| choice.index(targets));
        let next = menu_step(current, delta, &vec![true; targets.len() + 1]);
        self.highlight = next.and_then(|ix| MenuChoice::at(ix, targets));
        if let Some(ix) = next.filter(|ix| *ix < targets.len()) {
            self.scroll.scroll_to_item(ix);
        }
        cx.notify();
    }

    fn choose(&mut self, choice: MenuChoice, cx: &mut Context<'_, Self>) {
        let app = self.state.read(cx);
        match choice {
            MenuChoice::App(id) => {
                if !app.open_in.targets.iter().any(|target| target.id == id) {
                    self.highlight = None;
                    cx.notify();
                    return;
                }
                self.state.update(cx, |s, cx| {
                    s.open_worktree_in(self.worktree, Some(id), self.anchor, cx);
                });
            }
            MenuChoice::CopyPath => {
                if let Some(node) = app.model.worktree(self.worktree) {
                    cx.write_to_clipboard(ClipboardItem::new_string(
                        node.worktree.path.display().to_string(),
                    ));
                }
            }
        }
        self.close(FocusAfter::Restore, cx);
    }
}

impl Render for OpenInMenu {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let app = self.state.read(cx);
        let mut menu = MenuSurface::new(MENU_WIDTH);
        if app.open_in.loading {
            menu = menu.child(menu_label("Detecting applications…", cx));
        } else if app.open_in.targets.is_empty() {
            menu = menu.child(menu_label("No applications found", cx));
        }
        let mut rows = div()
            .id("open-app-list")
            .flex()
            .flex_col()
            .max_h((window.viewport_size().height - self.anchor.bottom() - px(84.)).max(px(56.)))
            .overflow_y_scroll()
            .track_scroll(&self.scroll);
        for target in &app.open_in.targets {
            let choice = MenuChoice::App(target.id);
            rows = rows.child(
                MenuItem::new(target.id, target.name)
                    .leading(app_icon(target))
                    .selected(
                        app.settings.prefs.prefs().last_open_app.as_deref() == Some(target.id),
                    )
                    .host_highlight()
                    .on_hover(cx.listener(move |this, on, _, cx| this.hover(choice, *on, cx)))
                    .highlighted(self.highlight == Some(choice))
                    .disabled(app.open_in.launching)
                    .on_click(cx.listener(move |this, _, _, cx| this.choose(choice, cx))),
            );
        }
        let copy = MenuChoice::CopyPath;
        menu = menu.child(rows).child(menu_divider(window, cx)).child(
            MenuItem::new("open-copy-path", "Copy path")
                .host_highlight()
                .on_hover(cx.listener(move |this, on, _, cx| this.hover(copy, *on, cx)))
                .highlighted(self.highlight == Some(copy))
                .on_click(cx.listener(move |this, _, _, cx| this.choose(copy, cx))),
        );
        div()
            .debug_selector(|| "worktree-open-picker".into())
            .key_context(OVERLAY_CONTEXT)
            .on_action(cx.listener(|this, _: &Cancel, _, cx| this.close(FocusAfter::Restore, cx)))
            .child(
                div()
                    .key_context(MENU_CONTEXT)
                    .track_focus(&self.focus)
                    .on_action(cx.listener(|this, _: &MenuUp, _, cx| this.step(-1, cx)))
                    .on_action(cx.listener(|this, _: &MenuDown, _, cx| this.step(1, cx)))
                    .on_action(cx.listener(|this, _: &MenuChoose, _, cx| {
                        if let Some(choice) = this.highlight {
                            this.choose(choice, cx);
                        }
                    }))
                    .child(menu),
            )
    }
}
