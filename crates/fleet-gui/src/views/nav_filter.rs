//! The sidebar's Filter menu (Canopy's `FilterMenuButton`): one row per
//! filter, each opening its values beside the menu (one open at a time). A
//! filter that is on says how many values it keeps. Clear filters ends the
//! menu while any is on. Values toggle and the menu stays open.
//!
//! The keyboard works like the session menu's (the shared `Menu` actions):
//! Up and Down move over the filters, Enter opens one and moves into its
//! values, where Up, Down and Enter toggle them; Escape goes back to the
//! filters, then closes the menu.

use gpui::{
    Context, DismissEvent, Entity, EventEmitter, FocusHandle, Focusable, InteractiveElement as _,
    IntoElement, ParentElement as _, Pixels, Point, Render, SharedString,
    StatefulInteractiveElement as _, Styled as _, Subscription, Window, div, px,
};

use crate::actions::OVERLAY_CONTEXT;
use crate::model::NavFilter;
use crate::model::nav_filter::NavOptions;
use crate::state::AppState;
use crate::ui::text_input::Cancel;
use crate::ui::{
    AsideRoom, AsideSide, GlyphState, HarnessMark, IconName, MENU_CONTEXT, MENU_PADDING,
    MENU_ROW_HEIGHT, MenuChoose, MenuDown, MenuItem, MenuSurface, MenuUp, StatusGlyph,
    menu_divider, menu_step,
};

use super::session_menu::{FocusAfter, MENU_EDGE};

/// Width of the Filter menu.
pub(crate) const NAV_FILTER_MENU_WIDTH: f32 = 224.0;
/// Width of a filter's values.
const VALUES_WIDTH: f32 = 240.0;

/// The filters, in menu order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Section {
    Project,
    Status,
    Harness,
    Model,
    PullRequest,
    Group,
}

const SECTIONS: [(Section, &str, IconName); 6] = [
    (Section::Project, "Project", IconName::Repo),
    (Section::Status, "Status", IconName::CircleDashed),
    (Section::Harness, "Harness", IconName::Bot),
    (Section::Model, "Model", IconName::Brain),
    (
        Section::PullRequest,
        "Pull request",
        IconName::GitPullRequest,
    ),
    (Section::Group, "Worktree group", IconName::Folder),
];

/// The Filter menu.
pub(crate) struct NavFilterMenu {
    state: Entity<AppState>,
    at: Point<Pixels>,
    open: Option<Section>,
    /// The lit filter row (the last one is Clear filters, while any is on).
    highlight: Option<usize>,
    /// The lit value while the keyboard is in the open filter's values.
    value: Option<usize>,
    /// Counted when the menu opens and after each change, never per frame.
    options: NavOptions,
    focus: FocusHandle,
    /// The open filter's values, scrolled to keep the lit one in view.
    values_scroll: gpui::ScrollHandle,
    /// Where the keyboard goes when the menu closes.
    focus_after: FocusAfter,
    /// Whether the menu has had the keyboard (it gets it after it opens).
    had_focus: bool,
    /// The menu asked to close (it asks once).
    closed: bool,
    /// Closes the menu when the window loses the user's attention. GPUI
    /// reports no focus-out inside an inactive window, so a move within the
    /// window (`cmd-1`) is caught at render instead.
    _blur: Subscription,
}

impl EventEmitter<DismissEvent> for NavFilterMenu {}

impl Focusable for NavFilterMenu {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl NavFilterMenu {
    /// The menu, its top-left corner at `at`.
    pub(crate) fn new(
        state: Entity<AppState>,
        at: Point<Pixels>,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) -> Self {
        let options = state.read(cx).model.nav_options();
        let focus = cx.focus_handle();
        let blur = cx.on_focus_out(&focus, window, |this: &mut Self, _, window, cx| {
            // The keyboard went somewhere else: it stays there. The window
            // lost the user's attention: it comes back to the button.
            let after = if window.is_window_active() {
                FocusAfter::Leave
            } else {
                FocusAfter::Restore
            };
            this.close(after, cx);
        });
        Self {
            state,
            at,
            open: None,
            highlight: None,
            value: None,
            options,
            focus,
            values_scroll: gpui::ScrollHandle::new(),
            focus_after: FocusAfter::Restore,
            had_focus: false,
            closed: false,
            _blur: blur,
        }
    }

    /// Where the keyboard goes when the menu closes.
    pub(super) const fn focus_after(&self) -> FocusAfter {
        self.focus_after
    }

    /// Asks the workspace to close the menu, once, saying where the
    /// keyboard goes.
    fn close(&mut self, after: FocusAfter, cx: &mut Context<'_, Self>) {
        if !self.closed {
            self.closed = true;
            self.focus_after = after;
            cx.emit(DismissEvent);
        }
    }

    /// Escape: out of the values first, then the menu closes.
    fn escape(&mut self, cx: &mut Context<'_, Self>) {
        if self.open.is_some() {
            self.open = None;
            self.value = None;
            cx.notify();
        } else {
            self.close(FocusAfter::Restore, cx);
        }
    }

    /// The pointer opens a filter's values (the keyboard stays on the
    /// filters until Enter).
    fn show(&mut self, ix: usize, cx: &mut Context<'_, Self>) {
        let section = SECTIONS[ix].0;
        if self.open != Some(section) || self.highlight != Some(ix) {
            self.open = Some(section);
            self.highlight = Some(ix);
            self.value = None;
            cx.notify();
        }
    }

    fn any_on(&self, cx: &gpui::App) -> bool {
        self.state.read(cx).model.nav_filter().active_count() > 0
    }

    /// Up or Down: over the values while the keyboard is in them, else over
    /// the filters (and Clear filters).
    fn step(&mut self, delta: isize, cx: &mut Context<'_, Self>) {
        if let (Some(section), Some(_)) = (self.open, self.value) {
            let n = self.value_count(section);
            self.value = menu_step(self.value, delta, &vec![true; n]);
            if let Some(v) = self.value {
                self.values_scroll.scroll_to_item(v);
            }
        } else {
            let n = SECTIONS.len() + usize::from(self.any_on(cx));
            self.highlight = menu_step(self.highlight, delta, &vec![true; n]);
        }
        cx.notify();
    }

    /// Enter: toggle the lit value, open the lit filter, or clear.
    fn choose(&mut self, cx: &mut Context<'_, Self>) {
        if let (Some(section), Some(v)) = (self.open, self.value) {
            self.toggle_value(section, v, cx);
            return;
        }
        match self.highlight {
            Some(ix) if ix < SECTIONS.len() => {
                let section = SECTIONS[ix].0;
                self.open = Some(section);
                self.value = (self.value_count(section) > 0).then_some(0);
                self.values_scroll.scroll_to_item(0);
                cx.notify();
            }
            Some(_) => self.clear(cx),
            None => {}
        }
    }

    fn clear(&mut self, cx: &mut Context<'_, Self>) {
        self.change(cx, NavFilter::clear_filters);
        self.close(FocusAfter::Restore, cx);
    }

    fn change(&mut self, cx: &mut Context<'_, Self>, f: impl FnOnce(&mut NavFilter)) {
        let options = self.state.update(cx, |state, cx| {
            state.model.update_nav_filter(f);
            cx.notify();
            state.model.nav_options()
        });
        self.options = options;
        cx.notify();
    }

    fn value_count(&self, section: Section) -> usize {
        let o = &self.options;
        match section {
            Section::Project => o.projects.len(),
            Section::Status => o.states.len(),
            Section::Harness => o.harnesses.len(),
            Section::Model => o.models.len(),
            Section::PullRequest => o.pull_request.len(),
            Section::Group => o.groups.len(),
        }
    }

    /// Turns the `i`th value of `section` on or off (pointer and keyboard).
    fn toggle_value(&mut self, section: Section, i: usize, cx: &mut Context<'_, Self>) {
        let o = &self.options;
        match section {
            Section::Project => {
                if let Some(&(p, ..)) = o.projects.get(i) {
                    self.change(cx, |f| NavFilter::toggle(&mut f.projects, p));
                }
            }
            Section::Status => {
                if let Some(&(k, _)) = o.states.get(i) {
                    self.change(cx, |f| NavFilter::toggle(&mut f.states, k));
                }
            }
            Section::Harness => {
                if let Some((h, _)) = o.harnesses.get(i) {
                    let h = h.clone();
                    self.change(cx, |f| NavFilter::toggle(&mut f.harnesses, h));
                }
            }
            Section::Model => {
                if let Some((m, _)) = o.models.get(i) {
                    let m = m.clone();
                    self.change(cx, |f| NavFilter::toggle(&mut f.models, m));
                }
            }
            Section::PullRequest => {
                if let Some(&(has, _)) = o.pull_request.get(i) {
                    self.change(cx, |f| NavFilter::toggle(&mut f.pull_request, has));
                }
            }
            Section::Group => {
                if let Some(&(g, _)) = o.groups.get(i) {
                    self.change(cx, |f| NavFilter::toggle(&mut f.groups, g));
                }
            }
        }
    }

    /// How many values `section` keeps.
    fn on(filter: &NavFilter, section: Section) -> usize {
        match section {
            Section::Project => filter.projects.len(),
            Section::Status => filter.states.len(),
            Section::Harness => filter.harnesses.len(),
            Section::Model => filter.models.len(),
            Section::PullRequest => filter.pull_request.len(),
            Section::Group => filter.groups.len(),
        }
    }

    /// The values of `section` as menu rows: label, leading mark, checked.
    fn values(&self, section: Section, cx: &mut Context<'_, Self>) -> Vec<MenuItem> {
        let model = &self.state.read(cx).model;
        let filter = model.nav_filter().sets();
        let o = &self.options;
        let rows: Vec<(SharedString, Option<gpui::AnyElement>, usize, bool)> = match section {
            Section::Project => o
                .projects
                .iter()
                .map(|(p, name, n)| {
                    (
                        name.to_string().into(),
                        None,
                        *n,
                        filter.projects.contains(p),
                    )
                })
                .collect(),
            Section::Status => o
                .states
                .iter()
                .map(|&(k, n)| {
                    let glyph = StatusGlyph::new(GlyphState::from(k)).into_any_element();
                    (
                        state_label(k).into(),
                        Some(glyph),
                        n,
                        filter.states.contains(&k),
                    )
                })
                .collect(),
            Section::Harness => o
                .harnesses
                .iter()
                .map(|(h, n)| {
                    let mark = HarnessMark::new(h).into_any_element();
                    (
                        HarnessMark::harness_name(h),
                        Some(mark),
                        *n,
                        filter.harnesses.contains(h),
                    )
                })
                .collect(),
            Section::Model => o
                .models
                .iter()
                .map(|(m, n)| {
                    (
                        m.to_string().into(),
                        None,
                        *n,
                        filter.models.contains(m.as_str()),
                    )
                })
                .collect(),
            Section::PullRequest => o
                .pull_request
                .iter()
                .map(|&(has, n)| {
                    let label = if has {
                        "Has pull request"
                    } else {
                        "No pull request"
                    };
                    (label.into(), None, n, filter.pull_request.contains(&has))
                })
                .collect(),
            Section::Group => o
                .groups
                .iter()
                .map(|&(g, n)| {
                    let label: SharedString = g.and_then(|g| model.group(g)).map_or_else(
                        || "In no group".into(),
                        |group| group.label.as_str().to_owned().into(),
                    );
                    (label, None, n, filter.groups.contains(&g))
                })
                .collect(),
        };
        rows.into_iter()
            .enumerate()
            .map(|(i, (label, leading, n, checked))| {
                let hint = if section == Section::Status
                    && o.states[i].0 == crate::model::StateKind::AwaitingApproval
                    && o.other_attention > 0
                {
                    format!("{n} + {} other", o.other_attention)
                } else {
                    n.to_string()
                };
                let mut item = MenuItem::new(("nav-filter-value", i), label)
                    .hint(hint)
                    .selected(checked)
                    .highlighted(self.value == Some(i))
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.toggle_value(section, i, cx);
                    }));
                if let Some(leading) = leading {
                    item = item.leading(leading);
                }
                item
            })
            .collect()
    }
}

/// The Status filter's words for a state.
const fn state_label(kind: crate::model::StateKind) -> &'static str {
    use crate::model::StateKind;
    match kind {
        StateKind::Starting | StateKind::Running => "Running",
        StateKind::Idle => "Idle",
        StateKind::Parked => "Parked",
        StateKind::AwaitingApproval => "Needs you",
        StateKind::Failed => "Failed",
        StateKind::Stopped => "Stopped",
    }
}

impl Render for NavFilterMenu {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        // The keyboard went elsewhere in the window (`cmd-1`): close and
        // leave it there. A move redraws the window, so this needs no timer.
        if self.focus.contains_focused(window, cx) {
            self.had_focus = true;
        } else if self.had_focus {
            self.close(FocusAfter::Leave, cx);
        }
        let filter = self.state.read(cx).model.nav_filter().clone();
        let mut menu = MenuSurface::new(NAV_FILTER_MENU_WIDTH);
        for (ix, (section, title, icon)) in SECTIONS.into_iter().enumerate() {
            let n = Self::on(&filter, section);
            let mut item = MenuItem::new(("nav-filter-section", ix), title)
                .icon(icon)
                .submenu()
                .highlighted(self.highlight == Some(ix) || self.open == Some(section) || n > 0)
                .on_hover(cx.listener(move |this, hovered, _, cx| {
                    if *hovered {
                        this.show(ix, cx);
                    }
                }))
                .on_click(cx.listener(move |this, _, _, cx| this.show(ix, cx)));
            if n > 0 {
                item = item.hint(format!("{n} on"));
            }
            menu = menu.child(item);
        }
        if filter.active_count() > 0 {
            menu = menu.child(menu_divider(window, cx)).child(
                MenuItem::new("nav-filter-clear", "Clear filters")
                    .icon(IconName::X)
                    .highlighted(self.highlight == Some(SECTIONS.len()))
                    .on_click(cx.listener(|this, _, _, cx| this.clear(cx))),
            );
        }
        if let Some(section) = self.open {
            let rows = self.values(section, cx);
            let viewport = window.viewport_size();
            let index = SECTIONS.iter().position(|s| s.0 == section).unwrap_or(0);
            #[expect(
                clippy::cast_precision_loss,
                reason = "a menu's rows and sections are far below f32's exact-integer limit"
            )]
            let (count, index, sections) = (rows.len() as f32, index as f32, SECTIONS.len() as f32);
            // The values scroll inside the window (8px from each edge).
            let list_max = (viewport.height.as_f32() - 2. * (MENU_EDGE + MENU_PADDING)).max(0.);
            let height = 2. * MENU_PADDING + (count * MENU_ROW_HEIGHT).min(list_max);
            let menu_height = 2. * MENU_PADDING + sections * MENU_ROW_HEIGHT;
            let room = AsideRoom {
                menu_left: self.at.x.as_f32(),
                menu_right: self.at.x.as_f32() + NAV_FILTER_MENU_WIDTH,
                menu_top: self.at.y.as_f32(),
                menu_bottom: self.at.y.as_f32() + menu_height,
                viewport_width: viewport.width.as_f32(),
                viewport_height: viewport.height.as_f32(),
            };
            let top = index * MENU_ROW_HEIGHT;
            let side = AsideSide::fit_right_first_for(room, VALUES_WIDTH, height, top);
            menu = menu.aside(
                MenuSurface::new(VALUES_WIDTH).child(
                    div()
                        .id("nav-filter-values")
                        .flex()
                        .flex_col()
                        .max_h(px(list_max))
                        .overflow_y_scroll()
                        .track_scroll(&self.values_scroll)
                        .children(rows),
                ),
                side,
            );
        }
        div()
            .key_context(OVERLAY_CONTEXT)
            .on_action(cx.listener(|this, _: &Cancel, _, cx| this.escape(cx)))
            .child(
                div()
                    .key_context(MENU_CONTEXT)
                    .track_focus(&self.focus)
                    .on_action(cx.listener(|this, _: &MenuUp, _, cx| this.step(-1, cx)))
                    .on_action(cx.listener(|this, _: &MenuDown, _, cx| this.step(1, cx)))
                    .on_action(cx.listener(|this, _: &MenuChoose, _, cx| this.choose(cx)))
                    .child(menu),
            )
    }
}
