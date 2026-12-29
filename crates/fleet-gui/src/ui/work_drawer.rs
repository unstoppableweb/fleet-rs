//! `WorkDrawer`: what an agent still has going, docked above the composer.
//!
//! After Canopy's composer work drawer:
//! a one-line summary that is the toggle, and above it, when open, a capped
//! list of rows in groups. The summary is always there while there is work, so
//! it is the answer to "is this session really idle?" even when closed; the
//! list is the detail. Closed it costs one row; open it scrolls past
//! [`DRAWER_LIST_MAX`].
//!
//! Stateless like every `ui/` component: the view owns `open`, builds the rows
//! each frame and runs the callbacks. Nothing here animates (fleet's rows and
//! lists stay still, `docs/design/motion.md`); the opening is instant and the
//! elapsed times are text the view redraws when it next changes
//! ([`elapsed_changes_in`]), while the list is open.

use gpui::{
    App, ClickEvent, ElementId, InteractiveElement as _, IntoElement, ParentElement as _,
    RenderOnce, SharedString, StatefulInteractiveElement as _, Styled as _, Window, div,
    prelude::FluentBuilder as _, px,
};

use super::icon::{Icon, IconName, IconSize};
use super::page_header::space;
use super::status_glyph::{GlyphState, StatusGlyph};
use crate::theme::{Hairline as _, TextStyle as _, Theme, hairline, radius};

type ClickHandler = Box<dyn Fn(&ClickEvent, &mut Window, &mut App) + 'static>;

/// Height of a row and of the summary line.
pub const DRAWER_ROW_HEIGHT: f32 = 32.0;
/// The open list's cap, in px (Canopy: `min(16.75rem, 35vh)` ~ 268px).
pub const DRAWER_LIST_MAX: f32 = 268.0;
/// Height of a group label.
const LABEL_HEIGHT: f32 = 26.0;
/// The inset every row shares from the drawer's edge.
const INSET: f32 = 4.0;

/// What leads a row: the work's kind (an icon) or where a delegate stands.
enum Lead {
    Icon(IconName),
    State(GlyphState),
}

/// One item of work.
#[derive(IntoElement)]
pub struct DrawerRow {
    id: ElementId,
    lead: Lead,
    name: SharedString,
    mono: bool,
    detail: Option<SharedString>,
    trailing: Option<SharedString>,
    on_click: Option<ClickHandler>,
}

impl DrawerRow {
    /// A row with a stable id, led by the kind of work.
    #[must_use]
    pub fn new(id: impl Into<ElementId>, icon: IconName, name: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            lead: Lead::Icon(icon),
            name: name.into(),
            mono: false,
            detail: None,
            trailing: None,
            on_click: None,
        }
    }

    /// Leads with a status glyph instead (a delegate's state).
    #[must_use]
    pub fn state(mut self, state: GlyphState) -> Self {
        self.lead = Lead::State(state);
        self
    }

    /// Sets the name in the mono family: it is a command.
    #[must_use]
    pub const fn mono(mut self) -> Self {
        self.mono = true;
        self
    }

    /// What kind of thing it is, after the name, in quiet text.
    #[must_use]
    pub fn detail(mut self, detail: impl Into<SharedString>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    /// The time or state at the row's end, tabular.
    #[must_use]
    pub fn trailing(mut self, text: impl Into<SharedString>) -> Self {
        self.trailing = Some(text.into());
        self
    }

    /// Makes the row open something (a delegate's session).
    #[must_use]
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for DrawerRow {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hover = t.bg_subtle;
        let clickable = self.on_click.is_some();
        let lead = match self.lead {
            Lead::Icon(icon) => Icon::new(icon)
                .size(IconSize::Sm)
                .color(t.fg_tertiary)
                .into_any_element(),
            Lead::State(state) => StatusGlyph::new(state).into_any_element(),
        };
        let name = div().min_w_0();
        let name = if self.detail.is_some() {
            name.flex_none().max_w_1_2()
        } else {
            name.flex_1()
        };
        let name = name.truncate().text_color(t.fg_primary);
        let name = if self.mono { name.mono() } else { name };
        let name = name.child(self.name);
        let row = div()
            .id(self.id)
            .w_full()
            .h(px(DRAWER_ROW_HEIGHT))
            .flex_none()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(space::ITEM - 2.))
            .px(px(7.))
            .rounded(px(radius::ROW))
            .type_xs()
            .when(clickable, move |d| d.hover(move |s| s.bg(hover)))
            .child(
                div()
                    .flex_none()
                    .w(px(14.))
                    .flex()
                    .items_center()
                    .justify_center()
                    .child(lead),
            )
            .child(name)
            .children(self.detail.map(|detail| {
                div()
                    .min_w_0()
                    .flex_1()
                    .truncate()
                    .text_color(t.fg_tertiary)
                    .child(detail)
            }))
            .children(self.trailing.map(|time| {
                div()
                    .flex_none()
                    .tabular()
                    .text_color(t.fg_tertiary)
                    .child(time)
            }));
        match self.on_click {
            Some(handler) => row.on_click(handler).into_any_element(),
            None => row.into_any_element(),
        }
    }
}

/// A labelled run of rows.
pub struct DrawerGroup {
    label: SharedString,
    rows: Vec<DrawerRow>,
}

impl DrawerGroup {
    /// A group.
    #[must_use]
    pub fn new(label: impl Into<SharedString>, rows: Vec<DrawerRow>) -> Self {
        Self {
            label: label.into(),
            rows,
        }
    }
}

/// The drawer: groups of rows above a one-line summary that toggles them.
#[derive(IntoElement)]
pub struct WorkDrawer {
    id: ElementId,
    glyph: GlyphState,
    summary: SharedString,
    groups: Vec<DrawerGroup>,
    open: bool,
    on_toggle: Option<ClickHandler>,
}

impl WorkDrawer {
    /// A closed drawer whose summary reads `summary`, led by `glyph`.
    #[must_use]
    pub fn new(
        id: impl Into<ElementId>,
        glyph: GlyphState,
        summary: impl Into<SharedString>,
    ) -> Self {
        Self {
            id: id.into(),
            glyph,
            summary: summary.into(),
            groups: Vec::new(),
            open: false,
            on_toggle: None,
        }
    }

    /// Adds a group. An empty one is left out.
    #[must_use]
    pub fn group(mut self, group: DrawerGroup) -> Self {
        if !group.rows.is_empty() {
            self.groups.push(group);
        }
        self
    }

    /// Shows the list.
    #[must_use]
    pub const fn open(mut self, open: bool) -> Self {
        self.open = open;
        self
    }

    /// Runs when the summary is clicked.
    #[must_use]
    pub fn on_toggle(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_toggle = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for WorkDrawer {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let hover = t.bg_subtle;
        // Group labels appear once more than one group has work.
        let labelled = self.groups.len() > 1;
        let list = (self.open && !self.groups.is_empty()).then(|| {
            let mut list = div()
                .id((self.id.clone(), "list"))
                .w_full()
                .max_h(px(DRAWER_LIST_MAX))
                .overflow_y_scroll()
                .flex()
                .flex_col()
                .gap(px(2.))
                .p(px(INSET));
            for group in self.groups {
                if labelled {
                    list = list.child(
                        div()
                            .h(px(LABEL_HEIGHT))
                            .flex_none()
                            .flex()
                            .items_end()
                            .px(px(7.))
                            .pb(px(2.))
                            .type_xs()
                            .text_color(t.fg_tertiary)
                            .child(group.label),
                    );
                }
                list = list.children(group.rows);
            }
            div()
                .w_full()
                .flex_none()
                .flex()
                .flex_col()
                .child(list)
                .child(div().w_full().h(hw).bg(t.line_base))
        });
        let chevron = if self.open {
            IconName::ChevronDown
        } else {
            IconName::ChevronRight
        };
        let summary = div()
            .id((self.id.clone(), "summary"))
            .w_full()
            .h(px(DRAWER_ROW_HEIGHT + 4.))
            .flex_none()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(space::ITEM - 2.))
            .px(px(INSET + 7.))
            .type_xs()
            .text_color(t.fg_secondary)
            .hover(move |s| s.bg(hover))
            .child(
                div()
                    .flex_none()
                    .w(px(14.))
                    .flex()
                    .items_center()
                    .justify_center()
                    .child(StatusGlyph::new(self.glyph)),
            )
            .child(div().flex_1().min_w_0().truncate().child(self.summary))
            .child(
                div()
                    .flex_none()
                    .child(Icon::new(chevron).size(IconSize::Xs).color(t.fg_quaternary)),
            );
        let summary = match self.on_toggle {
            Some(handler) => summary.on_click(handler).into_any_element(),
            None => summary.into_any_element(),
        };
        div()
            .debug_selector(|| self.id.to_string())
            .id(self.id)
            .w_full()
            .flex_none()
            .flex()
            .flex_col()
            .overflow_hidden()
            .rounded(px(radius::LG))
            .hairline(hw)
            .border_color(t.line_secondary)
            .bg(t.bg_tertiary)
            .children(list.map(IntoElement::into_any_element))
            .child(summary)
    }
}

/// The time work has been going, as a row shows it (`42s`, `3m`, `1h 05m`).
#[must_use]
pub fn elapsed_text(secs: u64) -> String {
    match secs {
        0..=59 => format!("{secs}s"),
        60..=3599 => format!("{}m", secs / 60),
        3600..=86_399 => format!("{}h {:02}m", secs / 3600, secs % 3600 / 60),
        _ => format!("{}d", secs / 86_400),
    }
}

/// How long until [`elapsed_text`] of `ms` next reads differently: a second
/// for the first minute, then the next minute, then the next day.
#[must_use]
pub fn elapsed_changes_in(ms: u64) -> std::time::Duration {
    const MINUTE_MS: u64 = 60_000;
    const HOUR_MS: u64 = 60 * MINUTE_MS;
    const DAY_MS: u64 = 24 * HOUR_MS;
    let step = match ms {
        0..MINUTE_MS => 1_000,
        MINUTE_MS..DAY_MS => MINUTE_MS,
        _ => DAY_MS,
    };
    crate::clock::until_next_step(ms, step)
}

#[cfg(test)]
mod tests {
    use super::{elapsed_changes_in, elapsed_text};

    #[test]
    fn elapsed_time_changes_when_its_text_does() {
        for ms in [
            0_u64, 59_500, 61_000, 3_599_000, 3_700_000, 86_399_000, 90_000_000,
        ] {
            let wait = u64::try_from(elapsed_changes_in(ms).as_millis()).unwrap();
            let text = |ms: u64| elapsed_text(ms / 1000);
            assert_eq!(text(ms), text(ms + wait - 1), "at {ms}");
            assert_ne!(text(ms), text(ms + wait), "at {ms}");
        }
    }

    #[test]
    fn elapsed_time_reads_at_the_unit_that_matters() {
        assert_eq!(elapsed_text(0), "0s");
        assert_eq!(elapsed_text(59), "59s");
        assert_eq!(elapsed_text(60), "1m");
        assert_eq!(elapsed_text(25 * 60 + 30), "25m");
        assert_eq!(elapsed_text(3600), "1h 00m");
        assert_eq!(elapsed_text(3 * 3600 + 5 * 60), "3h 05m");
        assert_eq!(elapsed_text(3 * 86_400), "3d");
    }
}
