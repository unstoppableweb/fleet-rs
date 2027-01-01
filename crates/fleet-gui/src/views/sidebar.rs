//! The virtualized project / worktree / session tree.
//!
//! One `uniform_list` over [`Model::rows`]. There is no entity per row: the
//! list asks for the visible index range, and each visible row is built from
//! the model on the spot (a handful of hash lookups), so cost per frame is
//! O(visible rows) regardless of how many thousands exist.

use std::ops::Range;
use std::time::Duration;

mod tips;

use fleet_core::model::{PrepareStep, ProjectState, WorktreeState};
use fleet_core::{SessionId, WorktreeGroupId, WorktreeId};
use gpui::{
    AnyElement, App, AppContext as _, Bounds, ClickEvent, Context, DragMoveEvent, Entity,
    FocusHandle, Focusable as _, HighlightStyle, InteractiveElement as _, IntoElement,
    KeyDownEvent, MouseButton, MouseDownEvent, MouseUpEvent, ParentElement as _, Pixels, Point,
    Render, Role, ScrollStrategy, SharedString, StatefulInteractiveElement as _, Styled as _,
    StyledText, Subscription, Task, UniformListDecoration, UniformListScrollHandle, Window, div,
    point, px, uniform_list,
};

use crate::actions::{
    Activate, CollapseOrParent, ExpandOrChild, FocusNavFilter, MoveRowDown, MoveRowUp,
    NAV_FILTER_CONTEXT, NAV_SEARCH_CONTEXT, OpenNavFilter, PageDown, PageUp, SIDEBAR_CONTEXT,
    SelectFirst, SelectLast, SelectNext, SelectPrev,
};
use crate::bridge::Action;
use crate::model::nav_filter::{NO_PARENT, sticky_cap, sticky_stack};
use crate::model::{
    DiffMark, DropTarget, Model, NodeKey, PrInk, PrMark, Row, SessionRow, queued_label,
};
use crate::state::{AppState, OverlayRequest};
use crate::theme::Theme;
use crate::theme::{Hairline as _, TextStyle as _, hairline, radius, typography};
use crate::ui::{
    Badge, Button, ButtonSize, ButtonVariant, Count, CountTone, EmptyState, GlyphState,
    HarnessMark, Icon, IconName, IconSize, ListRow, ROW_HEIGHT, SEARCH_FIELD_HEIGHT, SearchField,
    SearchFieldButton, StatusGlyph, TAB_BAR_HEIGHT, TextInput, TextInputEvent, Tooltip, trailing,
};
use crate::views::nav_filter::NAV_FILTER_MENU_WIDTH;
use crate::{clock, format};

use tips::{Changes, RowTip, Scope};

/// Rows moved by PageUp/PageDown.
const PAGE: isize = 20;

/// Most ancestor rows pinned at the top of the list while it scrolls.
const STICKY_ROWS: usize = 4;

/// The search row: the field and 8px around it.
const SEARCH_ROW_HEIGHT: f32 = SEARCH_FIELD_HEIGHT + 16.0;
/// Where the row list starts, from the top of the sidebar.
#[cfg(feature = "headless")]
pub(crate) const LIST_TOP: f32 = TAB_BAR_HEIGHT + SEARCH_ROW_HEIGHT;

/// The label of the row that folds a session's idle delegates.
const IDLE_GROUP_LABEL: &str = "Idle Agents";
/// The section of sessions with no project or worktree, by directory.
const OTHER_SESSIONS_LABEL: &str = "Other Sessions";

/// Width of the harness mark's slot in a session row's left gutter, kept empty
/// on the idle group's row so its label lines up with the titles.
const HARNESS_MARK_SLOT: f32 = 14.0;

/// The pointer remains in the scroll zone while it is within one and a half
/// rows of either list edge.
const AUTOSCROLL_EDGE: f32 = ROW_HEIGHT * 1.5;
/// Maximum scroll distance per auto-scroll tick.
const AUTOSCROLL_MAX_STEP: f32 = 12.0;
/// Auto-scroll ticks run only while a drag can move the list at an edge.
const AUTOSCROLL_TICK: Duration = Duration::from_millis(16);

/// A sidebar row being dragged.
#[derive(Debug, Clone, Copy)]
struct RowDrag {
    key: NodeKey,
}

/// Which row supplies the timestamp for a lazily built origin tooltip.
#[derive(Debug, Clone, Copy)]
enum OriginRow {
    Worktree(WorktreeId),
    Session(SessionId),
}

/// The current pointer and valid insertion point of a sidebar drag.
#[derive(Debug, Clone, Copy)]
struct DragState {
    key: NodeKey,
    target: Option<DropTarget>,
    pointer: Point<Pixels>,
}

struct RowEnvironment<'a> {
    model: &'a Model,
    /// One device pixel (the pinned section's divider).
    hairline: Pixels,
    can_reorder: bool,
    state: &'a Entity<AppState>,
    scroll: &'a UniformListScrollHandle,
    theme: &'a Theme,
    cx: &'a Context<'a, Sidebar>,
}

/// The sidebar view.
#[derive(Debug)]
pub struct Sidebar {
    state: Entity<AppState>,
    scroll: UniformListScrollHandle,
    drag: Option<DragState>,
    auto_scroll: Option<Task<()>>,
    /// Focus target for keyboard navigation.
    pub focus: FocusHandle,
    /// The search field's text (the model owns the query it sets).
    search: Entity<TextInput>,
    /// The Filter button's keyboard focus (Tab from the field).
    filter_focus: FocusHandle,
    /// The filter the list was last scrolled to the top for.
    nav_epoch: u64,
    _observe: Subscription,
    _search: Subscription,
}

impl Sidebar {
    /// Creates the sidebar over `state`.
    pub fn new(state: Entity<AppState>, cx: &mut Context<'_, Self>) -> Self {
        let observe = cx.observe(&state, |this, state, cx| {
            let reveal = state.update(cx, |s, _| {
                if std::mem::take(&mut s.reveal) {
                    s.model.selected_ix()
                } else {
                    None
                }
            });
            // Also out from under the pinned rows (a tab chosen elsewhere).
            if let Some(ix) = reveal {
                this.reveal_row(ix, cx);
            }
            // A new query or filter shows its results from the top.
            let epoch = state.read(cx).model.nav_epoch();
            if epoch != this.nav_epoch {
                this.nav_epoch = epoch;
                this.scroll.scroll_to_item(0, ScrollStrategy::Top);
            }
            // Any change of a group's collapsed state (a chevron, a reveal,
            // a keyboard toggle) is saved to gui.json; a no-op otherwise.
            state.update(cx, AppState::sync_group_prefs);
            cx.notify();
        });
        let search = cx.new(|cx| {
            let mut input = TextInput::single_line(cx);
            input.set_placeholder("Search sessions", cx);
            input
        });
        let search_events = cx.subscribe(&search, |this, input, event: &TextInputEvent, cx| {
            match event {
                TextInputEvent::Changed => {
                    let query = input.read(cx).text().to_owned();
                    this.state.update(cx, |s, cx| {
                        s.model.update_nav_filter(|f| f.query = query);
                        cx.notify();
                    });
                }
                // Escape empties the query (the field keeps the keyboard).
                TextInputEvent::Cancel => input.update(cx, TextInput::clear),
                TextInputEvent::Submit => {}
            }
        });
        Self {
            state,
            scroll: UniformListScrollHandle::new(),
            drag: None,
            auto_scroll: None,
            focus: cx.focus_handle(),
            filter_focus: cx.focus_handle(),
            search,
            nav_epoch: 0,
            _observe: observe,
            _search: search_events,
        }
    }

    /// The search field's input (the headless harness types into it).
    #[cfg(feature = "headless")]
    pub(crate) fn search_input(&self) -> Entity<TextInput> {
        self.search.clone()
    }

    /// How far the row list is scrolled, in pixels (headless checks).
    #[cfg(feature = "headless")]
    pub(crate) fn scroll_top(&self) -> f32 {
        -self.scroll.0.borrow().base_handle.offset().y.as_f32()
    }

    /// Where a drag of `key` would drop at `pointer` (headless checks).
    #[cfg(feature = "headless")]
    pub(crate) fn drop_target_for(
        &self,
        key: NodeKey,
        pointer: Point<Pixels>,
        cx: &Context<'_, Self>,
    ) -> Option<DropTarget> {
        self.drop_target_at(key, pointer, cx)
    }

    /// The cached PR tooltip, also used by the headless sidebar preview.
    pub(crate) fn cached_pull_request_tooltip(mark: &PrMark) -> Tooltip {
        tips::pull_request_tooltip(mark)
    }

    /// Runs a selection change on the model and scrolls the result into view.
    fn navigate(
        &mut self,
        cx: &mut Context<'_, Self>,
        f: impl FnOnce(&mut Model) -> Option<usize>,
    ) {
        let ix = self.state.update(cx, |state, cx| {
            let ix = f(&mut state.model);
            cx.notify();
            ix
        });
        if let Some(ix) = ix {
            self.reveal_row(ix, cx);
        }
    }

    /// Scrolls `ix` into view. A row above the view, or under the rows
    /// pinned over it, is brought just below its own pinned ancestors.
    fn reveal_row(&self, ix: usize, cx: &Context<'_, Self>) {
        let levels = pinned_levels(
            self.state.read(cx).model.row_parents(),
            ix,
            self.sticky_limit(),
        );
        let offset = self.scroll.0.borrow().base_handle.offset();
        #[expect(
            clippy::cast_precision_loss,
            reason = "sidebar row indices are far below f32's exact-integer limit"
        )]
        let (top, below, pinned) = (
            ix as f32 * ROW_HEIGHT,
            ix.saturating_sub(levels) as f32 * ROW_HEIGHT,
            levels as f32 * ROW_HEIGHT,
        );
        if top < -offset.y.as_f32() + pinned {
            self.scroll
                .0
                .borrow()
                .base_handle
                .set_offset(point(offset.x, px(-below)));
        } else {
            self.scroll.scroll_to_item(ix, ScrollStrategy::Nearest);
        }
    }

    /// Opens the Filter menu under the search field, against its end.
    fn open_filter_menu(&mut self, cx: &mut Context<'_, Self>) {
        let bounds = self.list_bounds();
        let at = point(
            (bounds.right() - px(NAV_FILTER_MENU_WIDTH + 8.)).max(px(8.)),
            bounds.top(),
        );
        self.state.update(cx, |s, cx| {
            s.overlay = Some(OverlayRequest::NavFilter { at });
            cx.notify();
        });
    }

    /// The search field and its Filter button, under the header.
    fn search_row(&self, window: &Window, cx: &Context<'_, Self>) -> impl IntoElement {
        let model = &self.state.read(cx).model;
        let filter = model.nav_filter();
        let on = u32::try_from(filter.active_count()).unwrap_or(u32::MAX);
        let has_query = !filter.query.is_empty();
        let count = model.nav_counts().map(|(m, n)| format!("{m} of {n}"));
        let label = if on > 0 {
            format!("Filters: {on} on")
        } else {
            "Filter".to_owned()
        };
        let mut field = SearchField::new(self.search.clone())
            .focused(self.search.focus_handle(cx).is_focused(window))
            .count(count)
            .end(
                div()
                    .key_context(NAV_FILTER_CONTEXT)
                    .track_focus(&self.filter_focus)
                    .on_action(cx.listener(|this, _: &OpenNavFilter, _, cx| {
                        this.open_filter_menu(cx);
                    }))
                    .child(
                        SearchFieldButton::new("nav-filter", IconName::ListFilter, label)
                            .active(on)
                            .focused(self.filter_focus.is_focused(window))
                            .on_click(cx.listener(|this, _, _, cx| this.open_filter_menu(cx))),
                    ),
            );
        if has_query {
            field = field.on_clear(cx.listener(|this, _, window, cx| {
                this.search.update(cx, TextInput::clear);
                window.focus(&this.search.focus_handle(cx), cx);
            }));
        }
        div()
            .key_context(NAV_SEARCH_CONTEXT)
            .on_action(cx.listener(|this, _: &FocusNavFilter, window, cx| {
                window.focus(&this.filter_focus, cx);
                cx.notify();
            }))
            .flex_none()
            .h(px(SEARCH_ROW_HEIGHT))
            .p(px(8.))
            .child(field)
    }

    /// The rows pinned over the list: drawn by [`StickyRows`] at paint from
    /// the scroll offset, opaque, the outermost on top.
    fn sticky_rows(
        &mut self,
        offset: Point<Pixels>,
        row_height: Pixels,
        cap: usize,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) -> AnyElement {
        let theme = *cx.global::<Theme>();
        let state = self.state.read(cx);
        let model = &state.model;
        let scroll = -offset.y.as_f32();
        let rows = model.rows();
        let stack = sticky_stack(rows, model.row_parents(), scroll, row_height.as_f32(), cap);
        let Some(last) = stack.len().checked_sub(1) else {
            return div().into_any_element();
        };
        let env = RowEnvironment {
            model,
            hairline: hairline(window),
            can_reorder: state.can_reorder(),
            state: &self.state,
            scroll: &self.scroll,
            theme: &theme,
            cx,
        };
        let selected_ix = model.selected_ix();
        let height = stack
            .iter()
            .map(|p| p.top + row_height.as_f32())
            .fold(0.0, f32::max);
        let pinned: Vec<AnyElement> = stack
            .iter()
            .enumerate()
            .rev()
            .map(|(k, p)| {
                let mut slot = div()
                    .absolute()
                    .top(px(p.top))
                    .left_0()
                    .right_0()
                    .h(row_height)
                    .bg(theme.bg_primary);
                if k == last {
                    slot = slot.hairline_b(env.hairline).border_color(theme.line_base);
                }
                slot.child(render_row(
                    rows[p.ix],
                    p.ix,
                    selected_ix == Some(p.ix),
                    &env,
                ))
                .into_any_element()
            })
            .collect();
        div()
            .size_full()
            .child(
                div()
                    .id("sidebar-sticky")
                    .absolute()
                    .top(px(scroll))
                    .left_0()
                    .right_0()
                    .h(px(height))
                    // Clicks land on the pinned rows; the wheel still
                    // scrolls the list under them.
                    .block_mouse_except_scroll()
                    .children(pinned),
            )
            .into_any_element()
    }

    fn row_clicked(
        &mut self,
        ix: usize,
        event: &ClickEvent,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) {
        window.focus(&self.focus, cx);
        let double = event.click_count() >= 2;
        self.navigate(cx, |m| {
            let selected = m.select_ix(ix);
            if double && let Some(key) = m.selected_key() {
                m.toggle(key);
            }
            selected
        });
        self.focus_selected_composer(cx);
    }

    fn group_header_clicked(
        &mut self,
        ix: usize,
        group: WorktreeGroupId,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) {
        window.focus(&self.focus, cx);
        let bounds = self.list_bounds();
        let offset = self.scroll.0.borrow().base_handle.offset();
        // A header pinned at the top is drawn where it is pinned, not where
        // its own (scrolled away) row is.
        let top = {
            let model = &self.state.read(cx).model;
            sticky_stack(
                model.rows(),
                model.row_parents(),
                -offset.y.as_f32(),
                ROW_HEIGHT,
                self.sticky_limit(),
            )
            .iter()
            .find(|p| p.ix == ix)
            .map_or_else(|| row_top(ix, offset.y), |p| px(p.top))
        };
        let at = point(
            bounds.left() + px(ListRow::content_inset(0)),
            bounds.top() + top + px(ROW_HEIGHT),
        );
        self.state.update(cx, |state, cx| {
            state.model.select_ix(ix);
            state.open_group_editor(group, at, cx);
        });
    }

    /// Asks for the selected session's composer to take the keyboard once
    /// shown (a plain choice of a row: a click, Enter, space).
    fn focus_selected_composer(&self, cx: &mut Context<'_, Self>) {
        self.state.update(cx, |state, cx| {
            state.focus_selected_composer();
            cx.notify();
        });
    }

    fn chevron_clicked(&mut self, key: NodeKey, window: &mut Window, cx: &mut Context<'_, Self>) {
        window.focus(&self.focus, cx);
        if let NodeKey::Group(group) = key
            && !self.state.read(cx).model.filtering()
        {
            self.state
                .update(cx, |state, cx| state.toggle_group(group, cx));
            return;
        }
        self.navigate(cx, |m| {
            m.toggle(key);
            m.selection().and_then(|_| m.selected_ix())
        });
    }

    fn row_drag_moved(
        &mut self,
        event: &DragMoveEvent<RowDrag>,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) {
        let key = event.drag(cx).key;
        let pointer = event.event.position;
        if self.drag.is_none_or(|drag| drag.key != key) {
            self.auto_scroll = None;
            self.drag = Some(DragState {
                key,
                target: None,
                pointer,
            });
            window.focus(&self.focus, cx);
        }

        let target = self.drop_target_at(key, pointer, cx);
        let target_changed = self.drag.is_some_and(|drag| drag.target != target);
        if let Some(drag) = &mut self.drag {
            drag.pointer = pointer;
            drag.target = target;
        }
        self.sync_auto_scroll(pointer, cx);
        if target_changed {
            cx.notify();
        }
    }

    fn row_drag_released(&mut self, position: Point<Pixels>, cx: &mut Context<'_, Self>) {
        let Some(drag) = self.drag.take() else {
            return;
        };
        self.auto_scroll = None;
        // Recomputed at the release point: a wheel scroll during the drag
        // moves the rows under a still pointer without a drag-move event.
        if let Some(target) = self.drop_target_at(drag.key, position, cx) {
            self.state.update(cx, |state, cx| {
                state.request_drop(drag.key, target, cx);
            });
        }
        cx.notify();
    }

    fn drop_target_at(
        &self,
        key: NodeKey,
        pointer: Point<Pixels>,
        cx: &Context<'_, Self>,
    ) -> Option<DropTarget> {
        let bounds = self.list_bounds();
        if !bounds.contains(&pointer) {
            return None;
        }
        let offset = self.scroll.0.borrow().base_handle.offset();
        // Nothing drops on or under the pinned rows: the rows they cover are
        // not where the pointer is.
        if (pointer.y - bounds.top()).as_f32() < self.sticky_bottom(offset.y, cx) {
            return None;
        }
        let state = self.state.read(cx);
        let rows = state.model.rows();
        let boundary = row_boundary(pointer.y, bounds.top(), offset.y, rows.len());
        if let Some((ix, within)) = row_at(pointer.y, bounds.top(), offset.y, rows.len())
            && (ROW_HEIGHT * 0.25..=ROW_HEIGHT * 0.75).contains(&within)
            && let Some(target) = state.model.join_target(key, ix)
        {
            Some(target)
        } else {
            state.model.drop_target(key, boundary)
        }
    }

    /// Where the pinned rows end, from the top of the list (0 with none).
    fn sticky_bottom(&self, offset_y: Pixels, cx: &Context<'_, Self>) -> f32 {
        let model = &self.state.read(cx).model;
        sticky_stack(
            model.rows(),
            model.row_parents(),
            -offset_y.as_f32(),
            ROW_HEIGHT,
            self.sticky_limit(),
        )
        .iter()
        .map(|p| p.top + ROW_HEIGHT)
        .fold(0.0, f32::max)
    }

    /// How many rows may pin over the list as it is now (see `sticky_cap`).
    fn sticky_limit(&self) -> usize {
        sticky_cap(
            self.list_bounds().size.height.as_f32(),
            ROW_HEIGHT,
            STICKY_ROWS,
        )
    }

    fn list_bounds(&self) -> gpui::Bounds<Pixels> {
        self.scroll.0.borrow().base_handle.bounds()
    }

    fn sync_auto_scroll(&mut self, pointer: Point<Pixels>, cx: &mut Context<'_, Self>) {
        let bounds = self.list_bounds();
        let offset = self.scroll.0.borrow().base_handle.offset();
        let max_offset = self.scroll.0.borrow().base_handle.max_offset();
        let Some(delta) = auto_scroll_delta(
            pointer.y.as_f32(),
            bounds.top().as_f32(),
            bounds.bottom().as_f32(),
        ) else {
            self.auto_scroll = None;
            return;
        };
        let next = clamped_scroll_offset(offset.y, max_offset.y, delta);
        if next == offset.y {
            self.auto_scroll = None;
            return;
        }
        if self.auto_scroll.is_none() {
            self.auto_scroll = Some(cx.spawn(async move |this, cx| {
                loop {
                    cx.background_executor().timer(AUTOSCROLL_TICK).await;
                    let keep_scrolling =
                        this.update(cx, Sidebar::auto_scroll_tick).unwrap_or(false);
                    if !keep_scrolling {
                        break;
                    }
                }
            }));
        }
    }

    fn auto_scroll_tick(&mut self, cx: &mut Context<'_, Self>) -> bool {
        let Some(drag) = self.drag else {
            self.auto_scroll = None;
            return false;
        };
        let bounds = self.list_bounds();
        let (offset, max_offset) = {
            let state = self.scroll.0.borrow();
            (state.base_handle.offset(), state.base_handle.max_offset())
        };
        let Some(delta) = auto_scroll_delta(
            drag.pointer.y.as_f32(),
            bounds.top().as_f32(),
            bounds.bottom().as_f32(),
        ) else {
            self.auto_scroll = None;
            return false;
        };
        let next = clamped_scroll_offset(offset.y, max_offset.y, delta);
        if next == offset.y {
            self.auto_scroll = None;
            return false;
        }

        self.scroll
            .0
            .borrow()
            .base_handle
            .set_offset(point(offset.x, next));
        let target = self.drop_target_at(drag.key, drag.pointer, cx);
        let target_changed = self.drag.is_some_and(|drag| drag.target != target);
        if let Some(drag) = &mut self.drag {
            drag.target = target;
        }
        // The offset changes every tick while scrolling; a changed target also
        // moves the insertion line to the newly exposed boundary.
        if target_changed || next != offset.y {
            cx.notify();
        }
        true
    }

    fn open_row_menu(&mut self, key: NodeKey, at: Point<Pixels>, cx: &mut Context<'_, Self>) {
        self.state.update(cx, |state, cx| {
            if state.row_menu_available(key) {
                state.overlay = Some(OverlayRequest::RowMenu { key, at });
                cx.notify();
            }
        });
    }

    fn render_rows(
        &mut self,
        range: Range<usize>,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) -> Vec<AnyElement> {
        let theme = *cx.global::<Theme>();
        let state = self.state.read(cx);
        let model = &state.model;
        let can_reorder = state.can_reorder();
        let selected_ix = model.selected_ix();
        let rows = model.rows();
        let environment = RowEnvironment {
            model,
            hairline: hairline(window),
            can_reorder,
            state: &self.state,
            scroll: &self.scroll,
            theme: &theme,
            cx,
        };
        let end = range.end.min(rows.len());
        let mut out = Vec::with_capacity(end.saturating_sub(range.start));
        for (ix, &row) in rows.iter().enumerate().take(end).skip(range.start) {
            let element = render_row(row, ix, selected_ix == Some(ix), &environment);
            out.push(element);
        }
        out
    }
}

fn render_row(row: Row, ix: usize, selected: bool, env: &RowEnvironment<'_>) -> AnyElement {
    let model = env.model;
    let theme = env.theme;
    let cx = env.cx;
    let group = row.group.and_then(|id| model.group(id));
    let mut base = ListRow::new(ix).depth(row.indent()).selected(selected);
    if let Some(group) = group {
        base = base.rail(theme.group_color(group.color));
    }
    base = base.on_click(cx.listener(move |this, event: &ClickEvent, window, cx| {
        this.row_clicked(ix, event, window, cx);
    }));
    let key = row.key;
    if env.can_reorder && model.can_reorder(key) {
        let drag_state = env.state.clone();
        let drag_scroll = env.scroll.clone();
        base = base.on_drag(RowDrag { key }, move |drag, _, _, cx| {
            let (icon, title) = row_preview(&drag_state.read(cx).model, drag.key);
            let ink = match drag.key {
                NodeKey::Worktree(id) => drag_state
                    .read(cx)
                    .model
                    .worktree(id)
                    .and_then(|node| node.pr_mark.as_ref().map(|mark| mark.ink)),
                _ => None,
            };
            let width = drag_scroll.0.borrow().base_handle.bounds().size.width;
            cx.new(|_| RowDragPreview {
                icon,
                ink,
                title,
                width: (width - px(12.)).max(px(200.)),
            })
        });
    }
    // Every session row has Remove; other rows only have the moves.
    if env.state.read(cx).row_menu_available(key) {
        base = base.on_secondary_click(cx.listener(move |this, event: &MouseDownEvent, _, cx| {
            this.open_row_menu(key, event.position, cx);
            cx.stop_propagation();
        }));
    }
    // A pinned copy shows its node; expansion and counts stay the copy's.
    let shown = key.unpinned();
    match shown {
        NodeKey::Project(id) => {
            let Some(project) = model.project(id) else {
                return base.into_any_element();
            };
            let failure = row_action_error(shown, ix, env);
            let name = div().flex_1().min_w_0().truncate().medium().child(matched(
                SharedString::from(project.name.to_string()),
                model.nav_hits(shown),
            ));
            // A mirror that is not made yet: the row says so, and what it is
            // doing, instead of counts that are all zero.
            match &project.state {
                ProjectState::Ready => {}
                ProjectState::Preparing { step, .. } => {
                    return base
                        .child(chevron(model, row.key, theme, cx))
                        // Still, like every sidebar row (docs/design/motion.md):
                        // the dashed circle waits, the green dot is being
                        // made; the project's page is where a spinner turns.
                        .child(StatusGlyph::new(preparing_glyph(*step)))
                        .child(name)
                        .child(trailing(preparing_text(*step), cx))
                        .children(failure)
                        .into_any_element();
                }
                ProjectState::Failed { .. } => {
                    return base
                        .child(chevron(model, row.key, theme, cx))
                        .child(Icon::new(IconName::CircleX).color(theme.fg_destructive_strong))
                        .child(name)
                        .child(trailing("Failed", cx))
                        .child(retry_button(id, ix, cx))
                        .children(failure)
                        .into_any_element();
                }
                // A state from a newer daemon: shown, nothing to do with it.
                ProjectState::Unknown => {
                    return base
                        .child(chevron(model, row.key, theme, cx))
                        .child(Icon::new(IconName::Repo).color(theme.fg_tertiary))
                        .child(name)
                        .child(trailing("Unknown", cx))
                        .children(failure)
                        .into_any_element();
                }
            }
            let counts = model.project_counts(id);
            let worktrees = u32::try_from(model.project_worktree_count(id)).unwrap_or(u32::MAX);
            base.child(chevron(model, row.key, theme, cx))
                .child(Icon::new(IconName::Repo).color(theme.fg_tertiary))
                .child(name)
                .children(
                    (!model.is_expanded(row.key))
                        .then(|| background_inside(Some(counts.background), theme))
                        .flatten()
                        .map(|mark| {
                            background_mark(
                                ix,
                                RowTip::Background {
                                    scope: Scope::Project,
                                    sessions: counts.background,
                                },
                                mark,
                            )
                        }),
                )
                .children(attention(counts.attention).map(|count| {
                    explained(
                        ("row-attention", ix),
                        RowTip::Attention {
                            scope: Scope::Project,
                            sessions: counts.attention,
                        },
                    )
                    .child(count)
                }))
                .child(
                    explained(
                        ("project-totals", ix),
                        RowTip::ProjectTotals {
                            worktrees,
                            live: counts.live,
                        },
                    )
                    .child(trailing(
                        format!("{worktrees} wt · {} live", counts.live),
                        cx,
                    )),
                )
                .children(failure)
                .into_any_element()
        }
        NodeKey::Worktree(id) => {
            let Some(node) = model.worktree(id) else {
                return base.into_any_element();
            };
            let failure = row_action_error(shown, ix, env);
            let counts = model.worktree_counts(id);
            // In the pinned section only pinned sessions carry the pin.
            let pinned = model.is_pinned(shown) && !key.in_pinned_section();
            let origin = model
                .worktree_creator(id)
                .map(|parent| (parent, OriginRow::Worktree(id)));
            if let Some(mark) = row_gutter(ix, pinned, origin, env) {
                base = base.gutter(mark);
            }
            let mut r = base
                .child(chevron(model, row.key, theme, cx))
                .child(worktree_glyph(node, ix, theme))
                .child(worktree_title(node, ix, model.nav_hits(shown)))
                .children(node.diff_mark.as_ref().map(|mark| diff_stat(mark, theme)));
            if let Some(label) = match &node.worktree.state {
                WorktreeState::Creating { .. } => Some("Setting up…"),
                WorktreeState::Failed { .. } => Some("Failed"),
                WorktreeState::Removing { .. } => Some("Removing…"),
                WorktreeState::Archived => Some("Archived"),
                WorktreeState::Ready => None,
            } {
                r = r.child(
                    div()
                        .id(("worktree-state", ix))
                        .tooltip(Tooltip::text(
                            node.session_disabled_reason().unwrap_or(label).to_owned(),
                        ))
                        .child(trailing(label, cx)),
                );
            }
            // Yours, not fleet's: it is never deleted, only detached.
            if node.worktree.origin.is_attached() {
                r = r.child(
                    explained(("worktree-attached", ix), RowTip::Attached)
                        .child(Badge::new("attached").muted(true)),
                );
            }
            if let Some(status) = &node.status {
                if status.ahead > 0 {
                    r = r.child(
                        tracked(("worktree-ahead", ix), RowTip::Ahead(status.ahead), id, env)
                            .child(divergence(IconName::ArrowUp, status.ahead, theme)),
                    );
                }
                if status.behind > 0 {
                    r = r.child(
                        tracked(
                            ("worktree-behind", ix),
                            RowTip::Behind(status.behind),
                            id,
                            env,
                        )
                        .child(divergence(
                            IconName::ArrowDown,
                            status.behind,
                            theme,
                        )),
                    );
                }
                if status.is_dirty() {
                    r = r.child(
                        explained(("worktree-dirty", ix), RowTip::Changes(Changes::of(status)))
                            .role(Role::Image)
                            .aria_label(tips::CHANGES_TITLE)
                            .child(
                                Icon::new(IconName::DiffModified)
                                    .size(IconSize::Xs)
                                    .color(theme.fg_warning),
                            ),
                    );
                }
            }
            if !model.is_expanded(row.key)
                && let Some(mark) = background_inside(Some(counts.background), theme)
            {
                r = r.child(background_mark(
                    ix,
                    RowTip::Background {
                        scope: Scope::Worktree,
                        sessions: counts.background,
                    },
                    mark,
                ));
            }
            if counts.live > 0 {
                r = r.child(
                    explained(("row-live", ix), RowTip::Live(counts.live))
                        .child(trailing(format!("{} live", counts.live), cx)),
                );
            }
            r.children(attention(counts.attention).map(|count| {
                explained(
                    ("row-attention", ix),
                    RowTip::Attention {
                        scope: Scope::Worktree,
                        sessions: counts.attention,
                    },
                )
                .child(count)
            }))
            .children(failure)
            .into_any_element()
        }
        NodeKey::Session(id) => {
            let Some(session) = model.session(id) else {
                return base.into_any_element();
            };
            let kind = session.kind();
            let ended = kind.is_ended();
            // Work inside a collapsed tree must not hide: its delegates' (or
            // theirs) background tasks show on the parent. A session's own
            // work is its glyph (`Waiting`), not a second mark.
            let below = !model.is_expanded(row.key)
                && model.child_count(row.key) > 0
                && !session.is_busy()
                && !model.is_waiting(session)
                && model.has_background_below(id);
            // Left gutter: state, then the harness that runs it. Right gutter:
            // how many delegates it has, nothing otherwise.
            let delegates = u32::try_from(model.child_count(row.key)).unwrap_or(u32::MAX);
            // A delegate whose next turn waits for admission (its session is
            // parked or idle meanwhile) is queued, and the tooltip says on
            // what. A session that is working keeps its own state, and one
            // with a plan for the person to review keeps `NeedsYou`: the
            // person's attention outranks the wait. (Queued does replace an
            // idle "last turn stopped early": the next run is what is under way.)
            let queued = model.waiting_on(id).filter(|_| {
                !session.is_busy()
                    && GlyphState::for_session(model, session) != GlyphState::NeedsYou
            });
            let glyph = match queued {
                Some(wait) => queued_glyph(("session-state", ix), wait).into_any_element(),
                None => session_glyph(model, session, ix).into_any_element(),
            };
            let origin = model
                .creator_mark(id)
                .map(|parent| (parent, OriginRow::Session(id)));
            if let Some(mark) = row_gutter(ix, model.is_pinned(shown), origin, env) {
                base = base.gutter(mark);
            }
            base.child(chevron(model, row.key, theme, cx))
                .child(glyph)
                .child(
                    HarnessMark::new(&session.harness)
                        .ended(ended)
                        .labelled(("session-harness", ix)),
                )
                .child(session_title(
                    SharedString::from(session.title.to_string()),
                    model.nav_hits(shown),
                    ended,
                    selected,
                    theme,
                ))
                .children(
                    below
                        .then(|| background_inside(None, theme))
                        .flatten()
                        .map(|mark| background_mark(ix, RowTip::BackgroundBelow, mark)),
                )
                .children(silence_mark(model, row.key, ix, theme))
                .children((delegates > 0).then(|| {
                    // Always the row's last mark, and a single digit is
                    // narrow: its target also takes the row's end padding.
                    explained(("session-delegates", ix), RowTip::Delegates(delegates))
                        .pr(px(MARK_HIT_END))
                        .mr(px(-MARK_HIT_END))
                        .child(Count::new(delegates))
                }))
                .into_any_element()
        }
        // The delegates whose whole subtree is idle, folded into one row at the
        // children's own indent: chevron, the quiet idle dot (red when a failed
        // session is folded in, named by a tooltip so the colour is not the
        // only signal), the harness mark's slot left empty (a group has no
        // harness) so the label lines up with the session titles, and how many
        // delegates it holds.
        NodeKey::IdleGroup(_) => {
            let failed = model.failed_in_group_row(row.key);
            let glyph = if failed == 0 {
                StatusGlyph::new(GlyphState::Idle)
            } else {
                StatusGlyph::new(GlyphState::IdleFailed).labelled_as(
                    ("idle-group-failed", ix),
                    format!("Includes {failed} failed"),
                )
            };
            base.child(chevron(model, row.key, theme, cx))
                .child(glyph)
                .child(div().flex_none().w(px(HARNESS_MARK_SLOT)))
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .truncate()
                        .text_color(theme.fg_tertiary)
                        .child(IDLE_GROUP_LABEL),
                )
                .children(silence_mark(model, row.key, ix, theme))
                .child(Count::new(
                    u32::try_from(model.child_count(row.key)).unwrap_or(u32::MAX),
                ))
                .into_any_element()
        }
        // A delegation waiting for admission before it has a session: the
        // session row's anatomy with the dashed circle (named, with what it
        // waits for, by its tooltip), the harness slot empty (no agent runs
        // yet) and the task the parent gave it, quiet. It has no delegates
        // and no actions; its session row replaces it when it starts.
        NodeKey::Queued(child) => {
            let Some(q) = model.queued_delegate(child) else {
                return base.into_any_element();
            };
            base.child(chevron(model, row.key, theme, cx))
                .child(queued_glyph(("queued-state", ix), q.wait))
                .child(div().flex_none().w(px(HARNESS_MARK_SLOT)))
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .truncate()
                        .text_color(theme.fg_secondary)
                        .child(SharedString::from(q.title.to_string())),
                )
                .into_any_element()
        }
        NodeKey::Unassigned => base
            .child(chevron(model, row.key, theme, cx))
            .child(Icon::new(IconName::Folder).color(theme.fg_tertiary))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .truncate()
                    .text_color(theme.fg_secondary)
                    .child(OTHER_SESSIONS_LABEL),
            )
            .child(trailing(model.child_count(row.key).to_string(), cx))
            .into_any_element(),
        NodeKey::Group(id) => {
            let Some(group) = group else {
                return base.into_any_element();
            };
            base = base.on_click(cx.listener(move |this, _: &ClickEvent, window, cx| {
                this.group_header_clicked(ix, id, window, cx);
            }));
            base.child(chevron(model, row.key, theme, cx))
                .child(
                    div()
                        .flex_none()
                        .size(px(10.))
                        .rounded(px(3.))
                        .bg(theme.group_color(group.color)),
                )
                .child(div().flex_1().min_w_0().truncate().child(matched(
                    SharedString::from(group.label.to_string()),
                    model.nav_hits(shown),
                )))
                .child(Count::new(
                    u32::try_from(model.child_count(row.key)).unwrap_or(u32::MAX),
                ))
                .into_any_element()
        }
        NodeKey::GroupEmpty(_) => base
            .inert(true)
            .child(chevron(model, row.key, theme, cx))
            .child(div().flex_none().w(px(14.)))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .truncate()
                    .text_color(theme.fg_tertiary)
                    .child("Nothing in this group."),
            )
            .into_any_element(),
        NodeKey::Directory(id) => {
            let (Some(label), Some(path)) = (model.directory_label(id), model.directory_path(id))
            else {
                return base.into_any_element();
            };
            base.child(chevron(model, row.key, theme, cx))
                .child(Icon::new(IconName::Folder).color(theme.fg_tertiary))
                .child(
                    div()
                        .id(("directory-title", ix))
                        .flex_1()
                        .min_w_0()
                        .truncate()
                        .mono()
                        .text_color(theme.fg_secondary)
                        .tooltip(Tooltip::text(path.display().to_string()))
                        .child(matched(label.clone(), model.nav_hits(shown))),
                )
                .child(trailing(model.child_count(row.key).to_string(), cx))
                .into_any_element()
        }
        // The pinned section's "Other Sessions": a place's unpinned sessions,
        // laid out like the "Idle Agents" row without its dot.
        NodeKey::PinnedOthers(_) => base
            .child(chevron(model, row.key, theme, cx))
            .child(div().flex_none().w(px(HARNESS_MARK_SLOT)))
            .child(div().flex_none().w(px(HARNESS_MARK_SLOT)))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .truncate()
                    .text_color(theme.fg_tertiary)
                    .child(OTHER_SESSIONS_LABEL),
            )
            .child(Count::new(
                u32::try_from(model.child_count(row.key)).unwrap_or(u32::MAX),
            ))
            .into_any_element(),
        NodeKey::PinDivider => ListRow::new(ix)
            .inert(true)
            .child(div().flex_1().h(env.hairline).bg(theme.line_base))
            .into_any_element(),
        // `shown` is never a copy.
        NodeKey::Pinned(_) => base.into_any_element(),
    }
}

/// The sticky parent rows, a decoration of the row list.
struct StickyRows(Entity<Sidebar>);

impl UniformListDecoration for StickyRows {
    fn compute(
        &self,
        _visible: Range<usize>,
        bounds: Bounds<Pixels>,
        scroll_offset: Point<Pixels>,
        item_height: Pixels,
        _item_count: usize,
        window: &mut Window,
        cx: &mut App,
    ) -> AnyElement {
        let cap = sticky_cap(
            bounds.size.height.as_f32(),
            item_height.as_f32(),
            STICKY_ROWS,
        );
        self.0.update(cx, |sidebar, cx| {
            sidebar.sticky_rows(scroll_offset, item_height, cap, window, cx)
        })
    }
}

/// How many ancestors of row `ix` the sticky stack can pin over it.
fn pinned_levels(parents: &[u32], ix: usize, cap: usize) -> usize {
    let mut levels = 0;
    let mut at = ix;
    while levels < cap {
        let Some(parent) = parents
            .get(at)
            .filter(|&&p| p != NO_PARENT)
            .and_then(|&p| usize::try_from(p).ok())
        else {
            break;
        };
        levels += 1;
        at = parent;
    }
    levels
}

/// A row's label with the characters a search matched in bold (the weight
/// the transcript uses for bold).
fn matched(text: SharedString, hits: Option<&[Range<usize>]>) -> AnyElement {
    let Some(ranges) = hits.filter(|r| !r.is_empty()) else {
        return text.into_any_element();
    };
    let bold = HighlightStyle {
        font_weight: Some(typography::MEDIUM),
        ..HighlightStyle::default()
    };
    StyledText::new(text)
        .with_highlights(ranges.iter().map(|r| (r.clone(), bold)))
        .into_any_element()
}

/// Session titles choose their own ink independently of the enclosing `ListRow`.
fn session_title(
    title: SharedString,
    hits: Option<&[Range<usize>]>,
    ended: bool,
    selected: bool,
    theme: &Theme,
) -> gpui::Div {
    div()
        .flex_1()
        .min_w_0()
        .truncate()
        .text_color(if ended {
            theme.fg_tertiary
        } else if selected {
            theme.fg_primary
        } else {
            theme.fg_secondary
        })
        .child(matched(title, hits))
}

fn row_preview(model: &Model, key: NodeKey) -> (IconName, SharedString) {
    match key {
        NodeKey::Project(id) => model.project(id).map_or_else(
            || (IconName::Repo, SharedString::from("Project")),
            |project| (IconName::Repo, SharedString::from(project.name.to_string())),
        ),
        NodeKey::Worktree(id) => model.worktree(id).map_or_else(
            || (IconName::GitBranch, SharedString::from("Worktree")),
            |worktree| {
                (
                    worktree
                        .pr_mark
                        .as_ref()
                        .map_or(IconName::GitBranch, |mark| mark.icon),
                    SharedString::from(worktree.title().to_owned()),
                )
            },
        ),
        NodeKey::Session(id) => model.session(id).map_or_else(
            || (IconName::Bot, SharedString::from("Session")),
            |session| (IconName::Bot, SharedString::from(session.title.to_string())),
        ),
        NodeKey::Queued(child) => model.queued_delegate(child).map_or_else(
            || (IconName::Bot, SharedString::from("Queued delegate")),
            |q| (IconName::Bot, SharedString::from(q.title.to_string())),
        ),
        NodeKey::Group(id) => model.group(id).map_or_else(
            || (IconName::Folder, SharedString::from("Group")),
            |group| {
                (
                    IconName::Folder,
                    SharedString::from(group.label.to_string()),
                )
            },
        ),
        NodeKey::Unassigned
        | NodeKey::Directory(_)
        | NodeKey::IdleGroup(_)
        | NodeKey::GroupEmpty(_)
        | NodeKey::Pinned(_)
        | NodeKey::PinnedOthers(_)
        | NodeKey::PinDivider => (IconName::Bot, SharedString::from("Sidebar row")),
    }
}

/// The compact row that follows the pointer during a sidebar drag.
struct RowDragPreview {
    icon: IconName,
    ink: Option<PrInk>,
    title: SharedString,
    width: Pixels,
}

impl Render for RowDragPreview {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let theme = *cx.global::<Theme>();
        div()
            .w(self.width)
            .h(px(ROW_HEIGHT))
            .flex()
            .flex_row()
            .items_center()
            .gap(px(8.))
            .px(px(8.))
            .rounded(px(radius::ROW))
            .hairline(hairline(window))
            .border_color(theme.line_base)
            .bg(theme.bg_secondary)
            .type_xs()
            .text_color(theme.fg_primary)
            .child(
                Icon::new(self.icon).color(
                    self.ink
                        .map_or(theme.fg_tertiary, |ink| pr_ink(ink, &theme)),
                ),
            )
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .truncate()
                    .child(self.title.clone()),
            )
    }
}

fn row_boundary(pointer_y: Pixels, bounds_top: Pixels, offset_y: Pixels, rows: usize) -> usize {
    let content_y = (pointer_y - bounds_top - offset_y).as_f32();
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss,
        reason = "the boundary is rounded, clamped non-negative, and sidebar row counts are small"
    )]
    {
        (content_y / ROW_HEIGHT).round().clamp(0.0, rows as f32) as usize
    }
}

fn row_at(
    pointer_y: Pixels,
    bounds_top: Pixels,
    offset_y: Pixels,
    rows: usize,
) -> Option<(usize, f32)> {
    let content_y = (pointer_y - bounds_top - offset_y).as_f32();
    if content_y < 0.0 {
        return None;
    }
    #[expect(
        clippy::cast_precision_loss,
        reason = "sidebar row counts are small enough to represent exactly as f32"
    )]
    let row_count = rows as f32;
    let row = (content_y / ROW_HEIGHT).floor();
    if row >= row_count {
        return None;
    }
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "the row index is non-negative, in bounds, and sidebar row counts are small"
    )]
    let ix = row as usize;
    Some((ix, content_y - row * ROW_HEIGHT))
}

fn insertion_line_top(boundary: usize, offset_y: Pixels) -> Pixels {
    #[expect(
        clippy::cast_precision_loss,
        reason = "visible sidebar row boundaries are far below f32's exact-integer limit"
    )]
    let content_y = boundary as f32 * ROW_HEIGHT;
    px(content_y + offset_y.as_f32() - 1.0)
}

fn row_top(row: usize, offset_y: Pixels) -> Pixels {
    #[expect(
        clippy::cast_precision_loss,
        reason = "visible sidebar row indices are far below f32's exact-integer limit"
    )]
    let row = row as f32;
    px(row * ROW_HEIGHT + offset_y.as_f32())
}

fn auto_scroll_delta(pointer_y: f32, top: f32, bottom: f32) -> Option<f32> {
    if pointer_y < top || pointer_y > bottom {
        return None;
    }
    let from_top = pointer_y - top;
    let from_bottom = bottom - pointer_y;
    if from_top <= from_bottom && from_top < AUTOSCROLL_EDGE {
        Some(AUTOSCROLL_MAX_STEP * (1.0 - from_top / AUTOSCROLL_EDGE))
    } else if from_bottom < AUTOSCROLL_EDGE {
        Some(-AUTOSCROLL_MAX_STEP * (1.0 - from_bottom / AUTOSCROLL_EDGE))
    } else {
        None
    }
}

fn clamped_scroll_offset(current: Pixels, max_offset: Pixels, delta: f32) -> Pixels {
    (current + px(delta)).clamp(-max_offset, px(0.))
}

/// What the row of a preparing project says.
pub(super) const fn preparing_text(step: PrepareStep) -> &'static str {
    match step {
        PrepareStep::Queued => "Queued",
        PrepareStep::Cloning | PrepareStep::Seeding | PrepareStep::Other => "Preparing\u{2026}",
    }
}

/// The glyph of a project's row while its mirror is made: the dashed circle
/// while it waits for a place in the queue, the running glyph once it is
/// being cloned or seeded. Neither turns in the list.
pub(super) const fn preparing_glyph(step: PrepareStep) -> GlyphState {
    match step {
        PrepareStep::Queued => GlyphState::Queued,
        PrepareStep::Cloning | PrepareStep::Seeding | PrepareStep::Other => GlyphState::Running,
    }
}

fn worktree_glyph(node: &crate::model::WorktreeNode, ix: usize, theme: &Theme) -> AnyElement {
    let Some(mark) = &node.pr_mark else {
        return Icon::new(IconName::GitBranch)
            .color(theme.fg_tertiary)
            .into_any_element();
    };

    let cached = mark.clone();
    explained_pull_request(("worktree-pull-request", ix), mark, cached, theme).into_any_element()
}

fn explained_pull_request(
    id: (&'static str, usize),
    mark: &PrMark,
    cached: PrMark,
    theme: &Theme,
) -> gpui::Stateful<gpui::Div> {
    hit_target(id)
        .role(Role::Image)
        .aria_label(mark.accessible_label.clone())
        .tooltip(move |window, cx| {
            Sidebar::cached_pull_request_tooltip(&cached).builder()(window, cx)
        })
        .child(Icon::new(mark.icon).color(pr_ink(mark.ink, theme)))
}

pub(super) fn pr_ink(ink: PrInk, theme: &Theme) -> gpui::Hsla {
    match ink {
        PrInk::Success => theme.fg_success_strong,
        PrInk::Draft => theme.fg_secondary,
        PrInk::Warning => theme.fg_warning_strong,
        PrInk::Special => theme.fg_special_strong,
        PrInk::Destructive => theme.fg_destructive_strong,
    }
}

/// A worktree row's title: its label (a name, in the interface font) with
/// the branch in the tooltip, else the branch itself (an identifier, mono).
fn worktree_title(
    node: &crate::model::WorktreeNode,
    ix: usize,
    hits: Option<&[Range<usize>]>,
) -> AnyElement {
    let title = div()
        .id(("worktree-title", ix))
        .flex_1()
        .min_w_0()
        .truncate();
    match node.secondary_branch() {
        Some(branch) => title
            .tooltip(Tooltip::text(branch.to_owned()))
            .child(matched(SharedString::from(node.title().to_owned()), hits))
            .into_any_element(),
        None => title
            .mono()
            .child(matched(SharedString::from(node.title().to_owned()), hits))
            .into_any_element(),
    }
}

/// The retry control at the end of a failed project's row: a quiet icon
/// button (it swallows its click, so the row is not also selected).
fn retry_button(
    project: fleet_core::ProjectId,
    ix: usize,
    cx: &Context<'_, Sidebar>,
) -> gpui::Stateful<gpui::Div> {
    div()
        .id(("retry-project-tip", ix))
        .flex_none()
        .tooltip(Tooltip::text("Try again"))
        .child(
            Button::icon_only(("retry-project", ix), IconName::RotateCcw)
                .variant(ButtonVariant::GhostQuiet)
                .size(ButtonSize::Compact)
                .on_click(cx.listener(move |this, _, _, cx| {
                    this.state
                        .update(cx, |s, cx| s.act(Action::RetryProject(project), cx));
                })),
        )
}

/// Background work inside a collapsed row: a quiet clock, and for a project or
/// worktree (`Some(sessions)`) how many sessions have some. `None` count draws
/// the clock alone (a session's delegates); nothing when `sessions` is zero.
fn background_inside(sessions: Option<u32>, theme: &Theme) -> Option<gpui::Div> {
    if sessions == Some(0) {
        return None;
    }
    Some(
        div()
            .flex_none()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(2.))
            .child(
                Icon::new(IconName::Clock)
                    .size(IconSize::Xs)
                    .color(theme.fg_tertiary),
            )
            .children(sessions.map(Count::new)),
    )
}

/// "Waiting on you": an orange capsule count, only when something waits.
fn attention(count: u32) -> Option<Count> {
    (count > 0).then(|| Count::new(count).on_icon(CountTone::Attention))
}

/// An ahead or behind count: a small arrow and the number.
fn divergence(arrow: IconName, n: u32, theme: &Theme) -> gpui::Div {
    div()
        .flex_none()
        .flex()
        .flex_row()
        .items_center()
        .type_2xs()
        .text_color(theme.fg_tertiary)
        .child(Icon::new(arrow).size(IconSize::Xs).color(theme.fg_tertiary))
        .child(SharedString::from(n.to_string()))
}

/// The row's diff stat: lines added and removed, committed plus
/// uncommitted, as the model formatted them when the status arrived.
fn diff_stat(mark: &DiffMark, theme: &Theme) -> gpui::Div {
    div()
        .flex_none()
        .flex()
        .flex_row()
        .items_center()
        .gap(px(4.))
        .type_2xs()
        .tabular()
        .whitespace_nowrap()
        .children(
            mark.added
                .clone()
                .map(|added| div().text_color(theme.fg_success_strong).child(added)),
        )
        .children(
            mark.removed
                .clone()
                .map(|removed| div().text_color(theme.fg_destructive_strong).child(removed)),
        )
}

/// How far a row mark's hit target reaches past the mark on each side: across,
/// half the row's 6px gap (the neighbouring mark does the same, so targets
/// never overlap); up and down, 6px, so a 12px glyph is 24px tall to the
/// pointer and the tallest mark (an 18px badge) stays inside the 32px row.
const MARK_HIT_X: f32 = 3.0;
const MARK_HIT_Y: f32 = 6.0;
/// How far the last mark of a row reaches to its right: the row's whole end
/// padding (`ListRow`'s 6px inset), where no other mark sits.
const MARK_HIT_END: f32 = 6.0;

/// Whether the origin glyph of a row created by `parent` is quiet: the
/// creator has ended, or is not loaded (closed, so not running).
fn creator_ended(model: &crate::model::Model, parent: SessionId) -> bool {
    model
        .session(parent)
        .is_none_or(|session| session.kind().is_ended())
}

/// The far-left gutter mark of a worktree or session row: the pin when it
/// is pinned (`pinned`), else the origin mark when another session created
/// it (`origin`). A pinned row that has an origin too shows the pin, with
/// both in its tooltip, and its click still goes to the creator.
fn row_gutter(
    ix: usize,
    pinned: bool,
    origin: Option<(SessionId, OriginRow)>,
    env: &RowEnvironment<'_>,
) -> Option<gpui::Stateful<gpui::Div>> {
    if !pinned {
        let (parent, source) = origin?;
        return Some(origin_gutter(
            ix,
            parent,
            creator_ended(env.model, parent),
            source,
            env,
        ));
    }
    let state = env.state.downgrade();
    let mark = hit_target(("pin-gutter", ix))
        .tooltip(move |_, cx| {
            let origin = origin.map(|(_, source)| match state.upgrade() {
                Some(state) => origin_tip(state.read(cx), source, cx),
                None => Tooltip::plain(CREATED_BY_ANOTHER),
            });
            tips::pin_tooltip(origin, cx)
        })
        .child(
            Icon::new(IconName::Pin)
                .size(IconSize::Xs)
                .color(env.theme.fg_tertiary),
        );
    Some(match origin {
        Some((parent, _)) => mark
            .role(Role::Button)
            .aria_label("Pinned. Created by another session")
            .on_mouse_down(MouseButton::Left, go_to_creator(parent, env)),
        None => mark.role(Role::Image).aria_label(tips::PINNED),
    })
}

/// The origin mark's accessible label, and its tooltip without a row.
const CREATED_BY_ANOTHER: &str = "Created by another session";

/// A side-origin mark. Its tooltip reads its parent and timestamp on hover;
/// its click selects the parent through the sidebar's normal navigation path.
fn origin_gutter(
    ix: usize,
    parent: SessionId,
    ended: bool,
    source: OriginRow,
    env: &RowEnvironment<'_>,
) -> gpui::Stateful<gpui::Div> {
    let state = env.state.downgrade();
    let ink = if ended {
        env.theme.fg_quaternary
    } else {
        env.theme.fg_tertiary
    };
    hit_target(("origin-gutter", ix))
        .role(Role::Button)
        .aria_label(CREATED_BY_ANOTHER)
        .tooltip(move |window, cx| {
            let tip = match state.upgrade() {
                Some(state) => origin_tip(state.read(cx), source, cx),
                None => Tooltip::plain(CREATED_BY_ANOTHER),
            };
            tip.builder()(window, cx)
        })
        .on_mouse_down(MouseButton::Left, go_to_creator(parent, env))
        .child(Icon::new(IconName::Bot).size(IconSize::Xs).color(ink))
}

/// What the origin mark of `source` explains: its creator and when.
fn origin_tip(app: &AppState, source: OriginRow, cx: &gpui::App) -> Tooltip {
    let (parent, created_at) = match source {
        OriginRow::Worktree(id) => (
            app.model.worktree_creator(id),
            app.model.worktree(id).map(|node| node.worktree.created_at),
        ),
        OriginRow::Session(id) => (
            app.model.creator_mark(id),
            app.model.session(id).map(|session| session.created_at),
        ),
    };
    match (parent, created_at) {
        (Some(parent), Some(created_at)) => {
            let age = format::ago(created_at, clock::now(cx));
            tips::origin_tooltip(app.model.session(parent), &age)
        }
        _ => Tooltip::plain(CREATED_BY_ANOTHER),
    }
}

/// The click of an origin mark: select the creator, keeping the keyboard in
/// the sidebar, and keep the row's own click and drag out of it.
fn go_to_creator(
    parent: SessionId,
    env: &RowEnvironment<'_>,
) -> impl Fn(&MouseDownEvent, &mut Window, &mut gpui::App) + 'static {
    env.cx.listener(move |this, _, window, cx| {
        window.focus(&this.focus, cx);
        this.state.update(cx, |state, cx| {
            state.go_to_session(parent, cx);
            cx.notify();
        });
        cx.stop_propagation();
    })
}

/// A row mark's wrapper: the hit target and the rich tooltip `tip`. The
/// padding is taken back by a negative margin, so the row lays out exactly as
/// it does with the bare mark. The tooltip closure holds only `tip` (a few
/// integers); the words are made only when shown. GPUI's tooltip registration
/// (one hitbox plus a few listeners) is paid per visible mark per frame.
fn explained(id: (&'static str, usize), tip: RowTip) -> gpui::Stateful<gpui::Div> {
    hit_target(id).tooltip(move |window, cx| tip.tooltip(None).builder()(window, cx))
}

/// [`explained`] for the ahead and behind marks, whose tooltip names the
/// branch's upstream: it is read from the model when the tooltip is built, so
/// the row holds a weak handle and the worktree's id, never the name.
fn tracked(
    id: (&'static str, usize),
    tip: RowTip,
    worktree: fleet_core::WorktreeId,
    env: &RowEnvironment<'_>,
) -> gpui::Stateful<gpui::Div> {
    let state = env.state.downgrade();
    hit_target(id).tooltip(move |window, cx| {
        let state = state.upgrade();
        let upstream = state
            .as_ref()
            .and_then(|s| s.read(cx).model.worktree(worktree))
            .and_then(|node| node.status.as_ref())
            .and_then(|status| status.upstream.as_deref());
        tip.tooltip(upstream).builder()(window, cx)
    })
}

/// A sidebar refusal stays discoverable without navigating away from the
/// user's current page. Selecting this row opens its dismissible notice.
fn row_action_error(
    key: NodeKey,
    ix: usize,
    env: &RowEnvironment<'_>,
) -> Option<gpui::Stateful<gpui::Div>> {
    let message = env.state.read(env.cx).row_error(key)?;
    Some(
        hit_target(("row-action-error", ix))
            .role(Role::Image)
            .aria_label("Action failed")
            .tooltip(Tooltip::rich(
                "Action failed",
                format!("{message} Select this row to read or dismiss the failure."),
            ))
            .child(
                Icon::new(IconName::CircleAlert)
                    .size(IconSize::Xs)
                    .color(env.theme.fg_destructive),
            ),
    )
}

/// The dashed `Queued` glyph of a waiting delegate, with the rich tooltip
/// that says what it waits for, named for assistive tech.
fn queued_glyph(
    id: (&'static str, usize),
    wait: fleet_core::model::DelegationWait,
) -> gpui::Stateful<gpui::Div> {
    explained(id, RowTip::Queued(wait))
        .role(Role::Image)
        .aria_label(queued_label(wait))
        .child(StatusGlyph::new(GlyphState::Queued))
}

/// The background-work clock (and its count), named for assistive tech.
fn background_mark(ix: usize, tip: RowTip, mark: gpui::Div) -> gpui::Stateful<gpui::Div> {
    explained(("row-background", ix), tip)
        .role(Role::Image)
        .aria_label(tips::BACKGROUND_TITLE)
        .child(mark)
}

/// The mark of a delegate that shows no sign of work, named for assistive tech.
fn silence_mark(
    model: &Model,
    key: NodeKey,
    ix: usize,
    theme: &Theme,
) -> Option<gpui::Stateful<gpui::Div>> {
    let icon = Icon::new(IconName::TriangleAlert).size(IconSize::Xs);
    model.shows_silence(key).then(|| {
        explained(("row-silence", ix), RowTip::Silence)
            .role(Role::Image)
            .aria_label(tips::SILENCE_TITLE)
            .child(icon.color(theme.fg_warning))
    })
}

fn hit_target(id: (&'static str, usize)) -> gpui::Stateful<gpui::Div> {
    div()
        .id(id)
        .flex_none()
        .flex()
        .items_center()
        .px(px(MARK_HIT_X))
        .mx(px(-MARK_HIT_X))
        .py(px(MARK_HIT_Y))
        .my(px(-MARK_HIT_Y))
}

/// The expand/collapse affordance of a container row: one 16px slot, always
/// reserved, so titles line up whether or not a row has children.
/// A session row's state glyph. An idle session whose last turn failed or
/// stopped at a limit is the quiet idle dot in the failed ink (`IdleFailed`),
/// named as such for people who cannot tell the colors apart.
fn session_glyph(model: &Model, session: &SessionRow, ix: usize) -> StatusGlyph {
    let state = GlyphState::for_session(model, session);
    let glyph = StatusGlyph::new(state);
    let id = ("session-state", ix);
    if state == GlyphState::IdleFailed {
        glyph.labelled_as(id, "Idle, last turn stopped early")
    } else {
        glyph.labelled(id)
    }
}

fn chevron(
    model: &Model,
    key: NodeKey,
    theme: &Theme,
    cx: &Context<'_, Sidebar>,
) -> gpui::Stateful<gpui::Div> {
    let has_children = if model.filtering() {
        model.nav_has_kids(key)
    } else {
        model.child_count(key) > 0 || matches!(key, NodeKey::Group(_))
    };
    let slot = div()
        .id(("chevron", chevron_id(key)))
        .flex_none()
        .w(px(16.))
        .h(px(20.))
        .flex()
        .items_center()
        .justify_center();
    if !has_children {
        return slot;
    }
    let glyph = if model.is_expanded(key) {
        IconName::ChevronDown
    } else {
        IconName::ChevronRight
    };
    slot.on_mouse_down(
        MouseButton::Left,
        cx.listener(move |this, _, window, cx| {
            this.chevron_clicked(key, window, cx);
            cx.stop_propagation();
        }),
    )
    .child(
        Icon::new(glyph)
            .size(IconSize::Xs)
            .color(theme.fg_quaternary),
    )
}

/// A stable small integer for an element id (only needs to be unique among
/// the visible rows' chevrons; collisions are harmless).
fn chevron_id(key: NodeKey) -> usize {
    use std::hash::BuildHasher as _;
    let hash = crate::model::IdBuild::default().hash_one(key);
    usize::try_from(hash & 0xffff_ffff).unwrap_or(0)
}

impl Render for Sidebar {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let theme = *cx.global::<Theme>();
        let state = self.state.read(cx);
        let n = state.model.rows().len();
        let filtering = state.model.filtering();
        if self.drag.is_some() && !cx.has_active_drag() {
            self.drag = None;
            self.auto_scroll = None;
        }
        // Worked out at render, like the drop at release: a wheel scroll
        // moves the rows under a still pointer without a drag-move event.
        let drag_feedback = self.drag.and_then(|drag| {
            self.drop_target_at(drag.key, drag.pointer, cx)
                .map(|target| {
                    let offset = self.scroll.0.borrow().base_handle.offset();
                    let theme = *cx.global::<Theme>();
                    if target.join {
                        div()
                            .absolute()
                            .top(row_top(target.boundary, offset.y))
                            .left(px(6.))
                            .right(px(6.))
                            .h(px(ROW_HEIGHT))
                            .rounded(px(radius::ROW))
                            .hairline(hairline(window))
                            .border_color(theme.line_focus)
                            .into_any_element()
                    } else {
                        div()
                            .absolute()
                            .top(insertion_line_top(target.boundary, offset.y))
                            .left(px(ListRow::content_inset(target.depth)))
                            .right(px(6.))
                            .h(px(2.))
                            .rounded(px(1.))
                            .bg(theme.line_focus)
                            .into_any_element()
                    }
                })
        });

        div()
            .id("sidebar")
            .size_full()
            .flex()
            .flex_col()
            .bg(theme.bg_depth)
            .child(
                div()
                    .flex_none()
                    .h(px(TAB_BAR_HEIGHT))
                    .pl(px(14.))
                    .pr(px(6.))
                    .flex()
                    .items_center()
                    .justify_between()
                    .hairline_b(hairline(window))
                    .border_color(theme.line_base)
                    .type_xs()
                    .medium()
                    .text_color(theme.fg_secondary)
                    .child("Projects")
                    .child(Self::projects_menu_button(cx)),
            )
            .child(self.search_row(window, cx))
            // The tree's keys (j, k, h, l, space...) are scoped to the tree, so
            // the search field above it types them.
            .child(
                div()
                    .key_context(SIDEBAR_CONTEXT)
                    .track_focus(&self.focus)
                    .flex_1()
                    .min_h_0()
                    .flex()
                    .flex_col()
                    .on_action(cx.listener(|this, _: &SelectNext, _, cx| {
                        this.navigate(cx, |m| m.move_selection(1));
                    }))
                    .on_action(cx.listener(|this, _: &SelectPrev, _, cx| {
                        this.navigate(cx, |m| m.move_selection(-1));
                    }))
                    .on_action(cx.listener(|this, _: &PageDown, _, cx| {
                        this.navigate(cx, |m| m.move_selection(PAGE));
                    }))
                    .on_action(cx.listener(|this, _: &PageUp, _, cx| {
                        this.navigate(cx, |m| m.move_selection(-PAGE));
                    }))
                    .on_action(cx.listener(|this, _: &SelectFirst, _, cx| {
                        this.navigate(cx, Model::select_first);
                    }))
                    .on_action(cx.listener(|this, _: &SelectLast, _, cx| {
                        this.navigate(cx, Model::select_last);
                    }))
                    .on_action(cx.listener(|this, _: &CollapseOrParent, _, cx| {
                        this.navigate(cx, Model::collapse_or_parent);
                    }))
                    .on_action(cx.listener(|this, _: &ExpandOrChild, _, cx| {
                        this.navigate(cx, Model::expand_or_child);
                    }))
                    .on_action(cx.listener(|this, _: &Activate, _, cx| {
                        this.navigate(cx, Model::activate);
                        this.focus_selected_composer(cx);
                    }))
                    .on_action(cx.listener(|this, _: &MoveRowUp, _, cx| {
                        // A pinned copy's key: it never moves.
                        if let Some(key) = this.state.read(cx).model.selected_key() {
                            this.state
                                .update(cx, |state, cx| state.move_row(key, false, cx));
                        }
                    }))
                    .on_action(cx.listener(|this, _: &MoveRowDown, _, cx| {
                        // A pinned copy's key: it never moves.
                        if let Some(key) = this.state.read(cx).model.selected_key() {
                            this.state
                                .update(cx, |state, cx| state.move_row(key, true, cx));
                        }
                    }))
                    .capture_key_down(cx.listener(|this, event: &KeyDownEvent, window, cx| {
                        if event.keystroke.key == "escape" && this.drag.take().is_some() {
                            this.auto_scroll = None;
                            cx.stop_active_drag(window);
                            cx.stop_propagation();
                            cx.notify();
                        }
                    }))
                    .child(
                        div()
                            .id("sidebar-row-list")
                            .relative()
                            .flex_1()
                            .min_h_0()
                            .w_full()
                            .on_drag_move(cx.listener(
                                |this, event: &DragMoveEvent<RowDrag>, window, cx| {
                                    this.row_drag_moved(event, window, cx);
                                },
                            ))
                            .on_mouse_up(
                                MouseButton::Left,
                                cx.listener(|this, event: &MouseUpEvent, _, cx| {
                                    this.row_drag_released(event.position, cx);
                                }),
                            )
                            .on_mouse_up_out(
                                MouseButton::Left,
                                cx.listener(|this, event: &MouseUpEvent, _, cx| {
                                    this.row_drag_released(event.position, cx);
                                }),
                            )
                            .child(
                                uniform_list("sidebar-rows", n, cx.processor(Self::render_rows))
                                    .track_scroll(&self.scroll)
                                    .with_decoration(StickyRows(cx.entity()))
                                    .size_full(),
                            )
                            .children(drag_feedback)
                            .children((n == 0 && filtering).then(|| {
                                div().absolute().inset_0().child(
                                    EmptyState::new(IconName::Search, "No sessions match.").action(
                                        Button::new("nav-clear-all", "Clear search and filters")
                                            .size(ButtonSize::Compact)
                                            .on_click(cx.listener(|this, _, _, cx| {
                                                this.search.update(cx, TextInput::clear);
                                                this.state.update(cx, |s, cx| {
                                                    s.model.update_nav_filter(|f| {
                                                        *f = crate::model::NavFilter::default();
                                                    });
                                                    cx.notify();
                                                });
                                            })),
                                    ),
                                )
                            })),
                    )
                    .child(self.plugins_nav(window, cx)),
            )
    }
}

impl Sidebar {
    /// The "+" at the end of the header: add a project, or import from Canopy.
    /// Always there, however many projects exist.
    fn projects_menu_button(cx: &mut Context<'_, Self>) -> impl IntoElement {
        div()
            .id("projects-menu-tip")
            .flex_none()
            .tooltip(Tooltip::text("Add a project or import from Canopy"))
            .child(
                Button::icon_only("projects-menu", IconName::Plus)
                    .variant(ButtonVariant::Ghost)
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.state.update(cx, |s, cx| {
                            s.overlay = Some(OverlayRequest::ProjectsMenu);
                            cx.notify();
                        });
                    })),
            )
    }

    /// The Plugins and Settings rows under the tree: where the catalog is
    /// managed and where the app and the daemon are configured. They are not
    /// part of the virtualized list (fixed rows), and each is lit while its
    /// page is the one showing. Above them, while the daemon leaves
    /// interrupted sessions for the person to resume (manual mode) and some
    /// are, the Interrupted Sessions row with how many.
    fn plugins_nav(&self, window: &Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let theme = *cx.global::<Theme>();
        let state = self.state.read(cx);
        let open = state.plugins_page_open();
        let settings_open = state.settings_page_open();
        let count = state.plugins.catalog().map(<[_]>::len);
        let interrupted = state.shows_interrupted().then(|| {
            ListRow::new("nav-interrupted")
                .selected(state.interrupted_page_open())
                .on_click(cx.listener(|this, _, window, cx| {
                    window.focus(&this.focus, cx);
                    this.state.update(cx, AppState::open_interrupted_page);
                }))
                .child(div().flex_none().w(px(16.)))
                .child(Icon::new(IconName::Bot).color(theme.fg_tertiary))
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .truncate()
                        .child("Interrupted Sessions"),
                )
                .child(trailing(state.model.interrupted().len().to_string(), cx))
        });
        let scheduled = state.shows_scheduled().then(|| {
            ListRow::new("nav-scheduled")
                .selected(state.scheduled_page_open())
                .on_click(cx.listener(|this, _, window, cx| {
                    window.focus(&this.focus, cx);
                    this.state.update(cx, AppState::open_scheduled_page);
                }))
                .child(div().flex_none().w(px(16.)))
                .child(Icon::new(IconName::Clock).color(theme.fg_tertiary))
                .child(div().flex_1().min_w_0().truncate().child("Scheduled"))
                .child(trailing(state.scheduled.len().to_string(), cx))
        });
        div()
            .flex_none()
            .w_full()
            .py(px(4.))
            .hairline_t(hairline(window))
            .border_color(theme.line_base)
            .children(interrupted)
            .children(scheduled)
            .child(
                ListRow::new("nav-plugins")
                    .selected(open)
                    .on_click(cx.listener(|this, _, window, cx| {
                        window.focus(&this.focus, cx);
                        this.state.update(cx, |s, cx| s.open_plugins_page(None, cx));
                    }))
                    .child(div().flex_none().w(px(16.)))
                    .child(Icon::new(IconName::Puzzle).color(theme.fg_tertiary))
                    .child(div().flex_1().min_w_0().truncate().child("Plugins"))
                    .children(count.map(|n| trailing(n.to_string(), cx))),
            )
            .child(
                ListRow::new("nav-settings")
                    .selected(settings_open)
                    .on_click(cx.listener(|this, _, window, cx| {
                        window.focus(&this.focus, cx);
                        this.state
                            .update(cx, |s, cx| s.open_settings_page(None, cx));
                    }))
                    .child(div().flex_none().w(px(16.)))
                    .child(Icon::new(IconName::Settings).color(theme.fg_tertiary))
                    .child(div().flex_1().min_w_0().truncate().child("Settings")),
            )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_titles_preserve_selection_and_ended_ink_in_both_themes() {
        for mode in [
            crate::theme::ThemeMode::Dark,
            crate::theme::ThemeMode::Light,
        ] {
            let theme = Theme::resolve(mode, gpui::WindowAppearance::Dark);
            for (ended, selected, expected) in [
                (false, false, theme.fg_secondary),
                (false, true, theme.fg_primary),
                (true, false, theme.fg_tertiary),
                (true, true, theme.fg_tertiary),
            ] {
                // Inspect the real title element's explicit override, rather than
                // a duplicate role selector or the enclosing ListRow's style.
                let mut title =
                    session_title("Session title".into(), None, ended, selected, &theme);
                assert_eq!(title.text_style().color, Some(expected));
            }
        }
    }

    #[test]
    fn a_waiting_project_and_one_being_made_differ_by_shape_and_neither_spins_in_the_list() {
        assert_eq!(preparing_glyph(PrepareStep::Queued), GlyphState::Queued);
        for working in [
            PrepareStep::Cloning,
            PrepareStep::Seeding,
            PrepareStep::Other,
        ] {
            assert_eq!(preparing_glyph(working), GlyphState::Running);
        }
        // The words agree: only the queue says "Queued".
        assert_eq!(preparing_text(PrepareStep::Queued), "Queued");
        assert_eq!(preparing_text(PrepareStep::Cloning), "Preparing\u{2026}");
    }

    #[test]
    fn drag_pointer_maps_to_the_nearest_scrolled_row_boundary_and_clamps() {
        assert_eq!(row_boundary(px(148.), px(100.), px(0.), 10), 2);
        assert_eq!(row_boundary(px(148.), px(100.), px(-64.), 10), 4);
        assert_eq!(row_boundary(px(20.), px(100.), px(0.), 10), 0);
        assert_eq!(row_boundary(px(900.), px(100.), px(0.), 5), 5);
        assert_eq!(insertion_line_top(3, px(-32.)), px(63.));
    }

    #[test]
    fn auto_scroll_speed_grows_toward_the_edge_and_stays_in_the_list() {
        assert_eq!(auto_scroll_delta(10., 10., 210.), Some(AUTOSCROLL_MAX_STEP));
        assert_eq!(
            auto_scroll_delta(210., 10., 210.),
            Some(-AUTOSCROLL_MAX_STEP)
        );
        let half_speed = auto_scroll_delta(34., 10., 210.).unwrap_or_default();
        assert!((half_speed - AUTOSCROLL_MAX_STEP / 2.0).abs() < f32::EPSILON);
        assert_eq!(auto_scroll_delta(100., 10., 210.), None);
        assert_eq!(auto_scroll_delta(9., 10., 210.), None);
        assert_eq!(auto_scroll_delta(211., 10., 210.), None);
    }

    #[test]
    fn auto_scroll_offset_clamps_to_the_list_ends() {
        assert_eq!(clamped_scroll_offset(px(-20.), px(100.), 40.), px(0.));
        assert_eq!(clamped_scroll_offset(px(-80.), px(100.), -30.), px(-100.));
        assert_eq!(clamped_scroll_offset(px(-50.), px(100.), 12.), px(-38.));
    }
}
