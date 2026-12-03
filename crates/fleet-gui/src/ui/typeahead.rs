//! The typeahead panel: the list that floats over the composer while the user
//! types `/` (or `$`), and its rows.
//!
//! Unlike [`MenuSurface`](super::MenuSurface) it is not placed by the
//! workspace's overlay layer and never takes focus: it belongs to the field it
//! completes. It is as wide as its container (the composer), a row is the
//! shared 32px list row, and the whole panel is at most
//! [`TYPEAHEAD_MAX_HEIGHT`] tall, which is a heading and eight rows.
//! Stateless like every `ui/` piece: the view builds it from the menu model
//! each frame, rows for the visible range only.

use gpui::{
    AnyElement, App, ElementId, InteractiveElement as _, IntoElement, MouseButton, MouseDownEvent,
    MouseMoveEvent, ParentElement as _, RenderOnce, SharedString, Styled as _, Window, div,
    prelude::FluentBuilder as _, px,
};

use super::icon::{Icon, IconName};
use super::list_row::ROW_HEIGHT;
use crate::theme::{Hairline as _, TextStyle as _, Theme, hairline, radius};

/// Rows the list shows before it scrolls.
pub const TYPEAHEAD_VISIBLE_ROWS: u8 = 8;

/// Height of the heading above a browsing list.
pub const TYPEAHEAD_HEADING_HEIGHT: f32 = 24.0;

/// Vertical padding inside the panel.
const PANEL_PAD: f32 = 4.0;

/// The tallest the panel gets: heading, eight rows and its padding.
pub const TYPEAHEAD_MAX_HEIGHT: f32 =
    TYPEAHEAD_HEADING_HEIGHT + ROW_HEIGHT * TYPEAHEAD_VISIBLE_ROWS as f32 + PANEL_PAD * 2.0;

/// Inset of a row's fill from the panel edge.
const GUTTER: f32 = 4.0;
/// Inner inset and gap of a row.
const INSET: f32 = 8.0;

type PointerHandler = Box<dyn Fn(&MouseMoveEvent, &mut Window, &mut App) + 'static>;
type PressHandler = Box<dyn Fn(&MouseDownEvent, &mut Window, &mut App) + 'static>;

/// The surface: the raised fill, a hairline and a shadow, as wide as its
/// container. Holds an optional heading and a body.
#[derive(IntoElement)]
pub struct TypeaheadPanel {
    heading: Option<SharedString>,
    body: AnyElement,
}

impl TypeaheadPanel {
    /// A panel around `body`.
    #[must_use]
    pub fn new(body: impl IntoElement) -> Self {
        Self {
            heading: None,
            body: body.into_any_element(),
        }
    }

    /// A heading over the body (shown while browsing, not while searching).
    #[must_use]
    pub fn heading(mut self, heading: impl Into<SharedString>) -> Self {
        self.heading = Some(heading.into());
        self
    }
}

impl RenderOnce for TypeaheadPanel {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        div()
            .w_full()
            .flex()
            .flex_col()
            .py(px(PANEL_PAD))
            .rounded(px(radius::LG))
            .overflow_hidden()
            .hairline(hw)
            .border_color(t.line_secondary)
            .bg(t.bg_secondary)
            .shadow_lg()
            .type_xs()
            .text_color(t.fg_primary)
            // Nothing behind the panel reacts to the pointer.
            .occlude()
            .children(self.heading.map(|heading| {
                div()
                    .h(px(TYPEAHEAD_HEADING_HEIGHT))
                    .flex_none()
                    .flex()
                    .items_end()
                    .px(px(GUTTER + INSET))
                    .pb(px(4.))
                    .type_2xs()
                    .text_color(t.fg_tertiary)
                    .child(heading)
            }))
            .child(self.body)
    }
}

/// One entry: a kind icon, its name (an identifier, so mono) and its
/// description, quiet and truncating.
#[derive(IntoElement)]
pub struct TypeaheadRow {
    id: ElementId,
    icon: IconName,
    name: SharedString,
    description: SharedString,
    highlighted: bool,
    on_pointer: Option<PointerHandler>,
    on_press: Option<PressHandler>,
}

impl TypeaheadRow {
    /// A row with a stable id.
    #[must_use]
    pub fn new(
        id: impl Into<ElementId>,
        icon: IconName,
        name: impl Into<SharedString>,
        description: impl Into<SharedString>,
    ) -> Self {
        Self {
            id: id.into(),
            icon,
            name: name.into(),
            description: description.into(),
            highlighted: false,
            on_pointer: None,
            on_press: None,
        }
    }

    /// The row Enter would accept.
    #[must_use]
    pub const fn highlighted(mut self, highlighted: bool) -> Self {
        self.highlighted = highlighted;
        self
    }

    /// Runs when the pointer moves over the row.
    #[must_use]
    pub fn on_pointer(
        mut self,
        handler: impl Fn(&MouseMoveEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_pointer = Some(Box::new(handler));
        self
    }

    /// Runs when the row is pressed.
    #[must_use]
    pub fn on_press(
        mut self,
        handler: impl Fn(&MouseDownEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_press = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for TypeaheadRow {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let fill = if self.highlighted {
            t.bg_muted
        } else {
            gpui::transparent_black()
        };
        let inner = div()
            .id(self.id)
            .size_full()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(INSET))
            .px(px(INSET))
            .rounded(px(radius::ROW))
            .bg(fill)
            .overflow_hidden()
            .child(Icon::new(self.icon).color(t.fg_tertiary))
            .child(
                // The name keeps its width up to a share of the row; the
                // description takes the rest and truncates first.
                div()
                    .flex_none()
                    .max_w(gpui::relative(0.5))
                    .truncate()
                    .mono()
                    .child(self.name),
            )
            .child(
                div()
                    .min_w_0()
                    .flex_1()
                    .truncate()
                    .text_color(t.fg_tertiary)
                    .child(self.description),
            )
            .when_some(self.on_pointer, |d, handler| d.on_mouse_move(handler))
            .when_some(self.on_press, |d, handler| {
                d.on_mouse_down(MouseButton::Left, move |event, window, cx| {
                    handler(event, window, cx);
                    cx.stop_propagation();
                })
            });
        div()
            .w_full()
            .h(px(ROW_HEIGHT))
            .flex_none()
            .px(px(GUTTER))
            .child(inner)
    }
}

/// The row after a capped list: `Show all 42`. Same anatomy as an entry, no
/// icon, quiet text.
#[derive(IntoElement)]
pub struct TypeaheadMore {
    id: ElementId,
    label: SharedString,
    highlighted: bool,
    on_pointer: Option<PointerHandler>,
    on_press: Option<PressHandler>,
}

impl TypeaheadMore {
    /// A "show all" row.
    #[must_use]
    pub fn new(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            highlighted: false,
            on_pointer: None,
            on_press: None,
        }
    }

    /// The row Enter would expand.
    #[must_use]
    pub const fn highlighted(mut self, highlighted: bool) -> Self {
        self.highlighted = highlighted;
        self
    }

    /// Runs when the pointer moves over the row.
    #[must_use]
    pub fn on_pointer(
        mut self,
        handler: impl Fn(&MouseMoveEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_pointer = Some(Box::new(handler));
        self
    }

    /// Runs when the row is pressed.
    #[must_use]
    pub fn on_press(
        mut self,
        handler: impl Fn(&MouseDownEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_press = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for TypeaheadMore {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let fill = if self.highlighted {
            t.bg_muted
        } else {
            gpui::transparent_black()
        };
        let inner = div()
            .id(self.id)
            .size_full()
            .flex()
            .flex_row()
            .items_center()
            .px(px(INSET))
            .rounded(px(radius::ROW))
            .bg(fill)
            .text_color(t.fg_secondary)
            .child(self.label)
            .when_some(self.on_pointer, |d, handler| d.on_mouse_move(handler))
            .when_some(self.on_press, |d, handler| {
                d.on_mouse_down(MouseButton::Left, move |event, window, cx| {
                    handler(event, window, cx);
                    cx.stop_propagation();
                })
            });
        div()
            .w_full()
            .h(px(ROW_HEIGHT))
            .flex_none()
            .px(px(GUTTER))
            .child(inner)
    }
}

/// The one quiet line a list with nothing to choose from shows ("Discovering
/// skills and commands…", "No matching skills or commands").
#[must_use]
pub fn typeahead_note(text: impl Into<SharedString>, cx: &App) -> gpui::Div {
    div()
        .h(px(ROW_HEIGHT))
        .flex()
        .items_center()
        .px(px(GUTTER + INSET))
        .text_color(cx.global::<Theme>().fg_tertiary)
        .child(text.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_panel_is_a_heading_eight_rows_and_its_padding() {
        // Pinned with the design doc (Canopy caps the menu at 280px; fleet's
        // rows are 32px, so eight of them and the heading come to 288).
        assert!((TYPEAHEAD_MAX_HEIGHT - 288.0).abs() < f32::EPSILON);
    }
}
