//! The sidebar's Filter menu (Canopy's `FilterMenuButton`): one row per
//! filter, each opening its values beside the menu (one open at a time). A
//! filter that is on says how many values it keeps. Clear filters ends the
//! menu while any is on. Values toggle and the menu stays open.

use gpui::{
    Context, DismissEvent, Entity, EventEmitter, FocusHandle, Focusable, InteractiveElement as _,
    IntoElement, ParentElement as _, Pixels, Point, Render, SharedString,
    StatefulInteractiveElement as _, Styled as _, Window, div, px,
};

use crate::actions::OVERLAY_CONTEXT;
use crate::model::NavFilter;
use crate::model::nav_filter::NavOptions;
use crate::state::AppState;
use crate::ui::text_input::Cancel;
use crate::ui::{
    AsideRoom, AsideSide, GlyphState, HarnessMark, IconName, MENU_PADDING, MENU_ROW_HEIGHT,
    MenuItem, MenuSurface, StatusGlyph, menu_divider,
};

use super::session_menu::MENU_EDGE;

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
    /// Counted when the menu opens and after each change, never per frame.
    options: NavOptions,
    focus: FocusHandle,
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
        cx: &mut Context<'_, Self>,
    ) -> Self {
        let options = state.read(cx).model.nav_options();
        Self {
            state,
            at,
            open: None,
            options,
            focus: cx.focus_handle(),
        }
    }

    fn escape(&mut self, cx: &mut Context<'_, Self>) {
        if self.open.take().is_some() {
            cx.notify();
        } else {
            cx.emit(DismissEvent);
        }
    }

    fn show(&mut self, section: Section, cx: &mut Context<'_, Self>) {
        if self.open != Some(section) {
            self.open = Some(section);
            cx.notify();
        }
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

    /// The values of `section` as menu rows.
    fn values(&self, section: Section, cx: &mut Context<'_, Self>) -> Vec<MenuItem> {
        let state = self.state.read(cx);
        let filter = state.model.nav_filter();
        let o = &self.options;
        let row = |id: String, label: SharedString, count: usize, checked: bool| {
            MenuItem::new(id, label)
                .hint(count.to_string())
                .selected(checked)
        };
        match section {
            Section::Project => o
                .projects
                .iter()
                .map(|(p, name, n)| {
                    let p = *p;
                    row(
                        format!("nav-project-{p}"),
                        name.to_string().into(),
                        *n,
                        filter.projects.contains(&p),
                    )
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.change(cx, |f| NavFilter::toggle(&mut f.projects, p));
                    }))
                })
                .collect(),
            Section::Status => o
                .states
                .iter()
                .map(|&(kind, n)| {
                    row(
                        format!("nav-state-{kind:?}"),
                        state_label(kind).into(),
                        n,
                        filter.states.contains(&kind),
                    )
                    .leading(StatusGlyph::new(GlyphState::from(kind)))
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.change(cx, |f| NavFilter::toggle(&mut f.states, kind));
                    }))
                })
                .collect(),
            Section::Harness => o
                .harnesses
                .iter()
                .enumerate()
                .map(|(i, (h, n))| {
                    let value = h.clone();
                    row(
                        format!("nav-harness-{i}"),
                        HarnessMark::harness_name(h),
                        *n,
                        filter.harnesses.contains(h),
                    )
                    .leading(HarnessMark::new(h))
                    .on_click(cx.listener(move |this, _, _, cx| {
                        let value = value.clone();
                        this.change(cx, |f| NavFilter::toggle(&mut f.harnesses, value));
                    }))
                })
                .collect(),
            Section::Model => o
                .models
                .iter()
                .enumerate()
                .map(|(i, (m, n))| {
                    let value = m.clone();
                    row(
                        format!("nav-model-{i}"),
                        m.to_string().into(),
                        *n,
                        filter.models.contains(m),
                    )
                    .on_click(cx.listener(move |this, _, _, cx| {
                        let value = value.clone();
                        this.change(cx, |f| NavFilter::toggle(&mut f.models, value));
                    }))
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
                    row(
                        format!("nav-pr-{has}"),
                        label.into(),
                        n,
                        filter.pull_request.contains(&has),
                    )
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.change(cx, |f| NavFilter::toggle(&mut f.pull_request, has));
                    }))
                })
                .collect(),
            Section::Group => o
                .groups
                .iter()
                .map(|&(g, n)| {
                    let label: SharedString = g.and_then(|g| state.model.group(g)).map_or_else(
                        || "In no group".into(),
                        |group| group.label.as_str().to_owned().into(),
                    );
                    let id =
                        g.map_or_else(|| "nav-group-none".to_owned(), |g| format!("nav-group-{g}"));
                    row(id, label, n, filter.groups.contains(&g)).on_click(cx.listener(
                        move |this, _, _, cx| {
                            this.change(cx, |f| NavFilter::toggle(&mut f.groups, g));
                        },
                    ))
                })
                .collect(),
        }
    }
}

/// The Status filter's words for a state.
const fn state_label(kind: crate::model::StateKind) -> &'static str {
    use crate::model::StateKind;
    match kind {
        StateKind::Starting | StateKind::Running => "Running",
        StateKind::Idle => "Idle",
        StateKind::Parked => "Parked",
        StateKind::AwaitingApproval => "Awaiting approval",
        StateKind::Failed => "Failed",
        StateKind::Stopped => "Stopped",
    }
}

impl Render for NavFilterMenu {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let filter = self.state.read(cx).model.nav_filter().clone();
        let mut menu = MenuSurface::new(NAV_FILTER_MENU_WIDTH);
        for (section, title, icon) in SECTIONS {
            let n = Self::on(&filter, section);
            let mut item = MenuItem::new(("nav-filter-section", section as usize), title)
                .icon(icon)
                .submenu()
                .highlighted(self.open == Some(section) || n > 0)
                .on_hover(cx.listener(move |this, hovered, _, cx| {
                    if *hovered {
                        this.show(section, cx);
                    }
                }))
                .on_click(cx.listener(move |this, _, _, cx| this.show(section, cx)));
            if n > 0 {
                item = item.hint(format!("{n} on"));
            }
            menu = menu.child(item);
        }
        let any_on = filter.active_count() > 0;
        if any_on {
            menu = menu.child(menu_divider(window, cx)).child(
                MenuItem::new("nav-filter-clear", "Clear filters")
                    .icon(IconName::X)
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.change(cx, NavFilter::clear_filters);
                        cx.emit(DismissEvent);
                    })),
            );
        }
        if let Some(section) = self.open {
            let rows = self.values(section, cx);
            let viewport = window.viewport_size();
            #[expect(
                clippy::cast_precision_loss,
                reason = "a menu's rows and sections are far below f32's exact-integer limit"
            )]
            let (count, index, sections) = (
                rows.len() as f32,
                section as usize as f32,
                SECTIONS.len() as f32,
            );
            let height = 2. * MENU_PADDING + count * MENU_ROW_HEIGHT;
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
                div()
                    .id("nav-filter-values")
                    .max_h(px((viewport.height.as_f32() - 2. * MENU_EDGE).max(0.)))
                    .overflow_y_scroll()
                    .child(MenuSurface::new(VALUES_WIDTH).children(rows)),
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
