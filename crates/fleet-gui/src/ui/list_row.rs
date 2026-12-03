//! `ListRow`: the sidebar row.
//!
//! Canopy's row geometry: 32px tall, 10px radius, inset 6px from the list
//! edge, 6px inner gap. Unselected rows use secondary text, hover is `bg-subtle`,
//! the selected row uses primary text on `bg-muted` (neutral: the accent belongs
//! to actions, and every row is equally actionable). The cursor stays an arrow.
//!
//! Stateless: a row is built from the model each frame and is never an entity,
//! so a list of ten thousand rows costs O(visible rows).
//! An optional gutter mark is overlaid at the fill's left edge, outside the
//! row's flex flow, so it never shifts the columns or follows the depth indent.

use gpui::{
    AnyElement, App, ClickEvent, Div, ElementId, Entity, Hsla, InteractiveElement as _,
    IntoElement, MouseButton, MouseDownEvent, ParentElement as _, Pixels, Point, Render,
    RenderOnce, Stateful, StatefulInteractiveElement as _, Styled as _, Window, div,
    prelude::FluentBuilder as _, px,
};
use smallvec::SmallVec;

use crate::theme::{TextStyle as _, Theme, radius};

/// Height of every list row (`uniform_list` requires uniform rows).
pub const ROW_HEIGHT: f32 = 32.0;

/// Gap between the list edge and the row's fill.
const GUTTER: f32 = 6.0;
/// Inner inset and gap.
const INSET: f32 = 6.0;
/// Indent per nesting level.
const INDENT: f32 = 14.0;

type ClickHandler = Box<dyn Fn(&ClickEvent, &mut Window, &mut App) + 'static>;
type SecondaryClickHandler = Box<dyn Fn(&MouseDownEvent, &mut Window, &mut App) + 'static>;
type DragHook = Box<dyn FnOnce(Stateful<Div>) -> Stateful<Div> + 'static>;

/// One row of a list.
#[derive(IntoElement)]
pub struct ListRow {
    id: ElementId,
    depth: u8,
    selected: bool,
    inert: bool,
    grows: bool,
    gutter: Option<AnyElement>,
    rail: Option<Hsla>,
    children: SmallVec<[AnyElement; 6]>,
    on_click: Option<ClickHandler>,
    on_secondary_click: Option<SecondaryClickHandler>,
    on_drag: Option<DragHook>,
}

impl ListRow {
    /// The left inset of this row's content, including its outer gutter.
    #[must_use]
    pub(crate) fn content_inset(depth: u8) -> f32 {
        GUTTER + INSET + INDENT * f32::from(depth)
    }

    /// A row with a stable element id.
    #[must_use]
    pub fn new(id: impl Into<ElementId>) -> Self {
        Self {
            id: id.into(),
            depth: 0,
            selected: false,
            inert: false,
            grows: false,
            gutter: None,
            rail: None,
            children: SmallVec::new(),
            on_click: None,
            on_secondary_click: None,
            on_drag: None,
        }
    }

    /// Nesting level: indents the row's content.
    #[must_use]
    pub const fn depth(mut self, depth: u8) -> Self {
        self.depth = depth;
        self
    }

    /// The row the user is on. Visual only.
    #[must_use]
    pub const fn selected(mut self, selected: bool) -> Self {
        self.selected = selected;
        self
    }

    /// A row nothing answers (a read-only fact in a list, a member of a
    /// switched-off plugin): no hover fill, so it does not look pressable.
    #[must_use]
    pub const fn inert(mut self, inert: bool) -> Self {
        self.inert = inert;
        self
    }

    /// A row of more than one line (a name with facts and notes under it):
    /// at least [`ROW_HEIGHT`] tall, growing with its content, with 6px above
    /// and below and the controls on the first line. Only for lists that
    /// measure their rows (`list`), never a `uniform_list`.
    #[must_use]
    pub const fn grows(mut self, grows: bool) -> Self {
        self.grows = grows;
        self
    }

    /// Pins a mark to the row fill's left edge without adding a flex slot or
    /// following the row's depth indent.
    #[must_use]
    pub fn gutter(mut self, mark: impl IntoElement) -> Self {
        self.gutter = Some(mark.into_any_element());
        self
    }

    /// Draws a full-height vertical rail at the row cell's far left edge.
    /// It is outside the inset fill and flex flow, so it joins adjacent rows
    /// without shifting content or covering an origin gutter mark.
    #[must_use]
    pub const fn rail(mut self, color: Hsla) -> Self {
        self.rail = Some(color);
        self
    }

    /// Runs when the row is clicked.
    #[must_use]
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }

    /// Runs on a right-click of the row.
    #[must_use]
    pub fn on_secondary_click(
        mut self,
        handler: impl Fn(&MouseDownEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_secondary_click = Some(Box::new(handler));
        self
    }

    /// Starts a typed drag after GPUI's normal pointer-movement threshold.
    #[must_use]
    pub fn on_drag<T, W>(
        mut self,
        value: T,
        constructor: impl Fn(&T, Point<Pixels>, &mut Window, &mut App) -> Entity<W> + 'static,
    ) -> Self
    where
        T: 'static,
        W: 'static + Render,
    {
        self.on_drag = Some(Box::new(move |row| row.on_drag(value, constructor)));
        self
    }
}

impl gpui::ParentElement for ListRow {
    fn extend(&mut self, elements: impl IntoIterator<Item = AnyElement>) {
        self.children.extend(elements);
    }
}

impl RenderOnce for ListRow {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hover = t.bg_subtle;
        let mut inner = div()
            .id(self.id)
            .w_full()
            .when(!self.grows, |d| d.h_full().items_center())
            .when(self.grows, |d| d.items_start().py(px(INSET)))
            .flex()
            .flex_row()
            .gap(px(INSET))
            .pl(px(INSET + INDENT * f32::from(self.depth)))
            .pr(px(INSET))
            .rounded(px(radius::ROW))
            .overflow_hidden()
            .type_xs()
            .text_color(if self.selected {
                t.fg_primary
            } else {
                t.fg_secondary
            })
            .when(self.selected, |d| d.bg(t.bg_muted))
            .when(!self.selected && !self.inert, move |d| {
                d.hover(move |s| s.bg(hover))
            });
        if let Some(gutter) = self.gutter {
            inner = inner.relative().child(
                div()
                    .absolute()
                    .left(px(3.))
                    .top_0()
                    .bottom_0()
                    .flex()
                    .items_center()
                    .child(gutter),
            );
        }
        let inner = match self.on_drag {
            Some(attach) => attach(inner),
            None => inner,
        };
        let inner = match self.on_secondary_click {
            Some(handler) => inner.on_mouse_down(MouseButton::Right, handler),
            None => inner,
        };
        let inner = match self.on_click {
            Some(handler) => inner.on_click(handler),
            None => inner,
        }
        .children(self.children);
        let mut row = div()
            .w_full()
            .when(!self.grows, |d| d.h(px(ROW_HEIGHT)))
            .when(self.grows, |d| d.min_h(px(ROW_HEIGHT)))
            .flex_none()
            .px(px(GUTTER));
        if let Some(color) = self.rail {
            row = row.relative().child(
                div()
                    .absolute()
                    .left_0()
                    .top_0()
                    .bottom_0()
                    .w(px(2.))
                    .bg(color),
            );
        }
        row.child(inner)
    }
}

/// A heading inside a list of rows: a section (`depth` 0, medium) or a group
/// within one (`depth` 1, quiet), optionally with a disclosure chevron, a
/// count and one trailing control (a select all button). Same geometry as
/// [`ListRow`]: 32px, the 6px gutter and inner gap, the chevron slot first, so
/// the label of a heading and the names under it start in the same column.
#[derive(IntoElement)]
pub struct ListHeader {
    id: ElementId,
    label: gpui::SharedString,
    count: Option<u32>,
    depth: u8,
    open: Option<bool>,
    trailing: Option<AnyElement>,
    on_click: Option<ClickHandler>,
}

impl ListHeader {
    /// A heading with a stable element id.
    #[must_use]
    pub fn new(id: impl Into<ElementId>, label: impl Into<gpui::SharedString>) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            count: None,
            depth: 0,
            open: None,
            trailing: None,
            on_click: None,
        }
    }

    /// How many rows it heads.
    #[must_use]
    pub const fn count(mut self, count: u32) -> Self {
        self.count = Some(count);
        self
    }

    /// 0: a section. Above 0: a group inside a section, quieter and indented.
    #[must_use]
    pub const fn depth(mut self, depth: u8) -> Self {
        self.depth = depth;
        self
    }

    /// Shows a disclosure chevron: `true` when its rows are shown.
    #[must_use]
    pub const fn open(mut self, open: bool) -> Self {
        self.open = Some(open);
        self
    }

    /// A control at the end (a button).
    #[must_use]
    pub fn trailing(mut self, element: impl IntoElement) -> Self {
        self.trailing = Some(element.into_any_element());
        self
    }

    /// Runs when the heading (not its trailing control) is clicked.
    #[must_use]
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for ListHeader {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hover = t.bg_subtle;
        let section = self.depth == 0;
        let clickable = self.on_click.is_some();
        let label = div()
            .id(self.id)
            .min_w_0()
            .flex_1()
            .h_full()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(INSET))
            .child(
                div()
                    .flex_none()
                    .w(px(16.))
                    .flex()
                    .items_center()
                    .justify_center()
                    .children(self.open.map(|open| {
                        super::icon::Icon::new(if open {
                            super::icon::IconName::ChevronDown
                        } else {
                            super::icon::IconName::ChevronRight
                        })
                        .size(super::icon::IconSize::Xs)
                        .color(t.fg_quaternary)
                    })),
            )
            .child(
                div()
                    .min_w_0()
                    .truncate()
                    .when(section, |d| d.medium().text_color(t.fg_secondary))
                    .when(!section, |d| d.text_color(t.fg_tertiary))
                    .child(self.label),
            )
            .children(
                self.count
                    .map(|n| super::badge::Count::new(n).into_any_element()),
            );
        let label = match self.on_click {
            Some(handler) => label.on_click(handler),
            None => label,
        };
        div()
            .w_full()
            .h(px(ROW_HEIGHT))
            .flex_none()
            .px(px(GUTTER))
            .child(
                div()
                    .size_full()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(px(INSET))
                    .pl(px(INSET + INDENT * f32::from(self.depth)))
                    .pr(px(INSET))
                    .rounded(px(radius::ROW))
                    .type_xs()
                    .when(clickable, move |d| d.hover(move |s| s.bg(hover)))
                    .child(label)
                    .children(self.trailing),
            )
    }
}

/// A quiet trailing label: an age, a count, a hint. One style for every row.
#[must_use]
pub fn trailing(text: impl Into<gpui::SharedString>, cx: &App) -> gpui::Div {
    div()
        .flex_none()
        .type_2xs()
        .text_color(cx.global::<Theme>().fg_quaternary)
        .child(text.into())
}
