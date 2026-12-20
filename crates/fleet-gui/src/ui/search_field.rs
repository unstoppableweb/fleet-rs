//! `SearchField`: a list's search box (Canopy's toolbar `SearchField`).
//!
//! 28px, the row radius, the field surface and hairline (the focus line while
//! it has the keyboard). The search glyph leads; with a query the end shows
//! the result count and Clear. Controls that open a filter or a sort follow a
//! hairline in the end cap as round [`SearchFieldButton`]s, never inside the
//! text.

use gpui::{
    AnyElement, App, ClickEvent, ElementId, InteractiveElement as _, IntoElement,
    ParentElement as _, RenderOnce, Role, SharedString, StatefulInteractiveElement as _,
    Styled as _, Window, div, prelude::FluentBuilder as _, px,
};
use smallvec::SmallVec;

use super::badge::{Count, CountTone};
use super::icon::{Icon, IconName, IconSize};
use super::page_header::space;
use super::tooltip::Tooltip;
use crate::theme::{Hairline as _, TextStyle as _, Theme, hairline, radius};

type ClickHandler = Box<dyn Fn(&ClickEvent, &mut Window, &mut App) + 'static>;

/// Height of the field.
pub const SEARCH_FIELD_HEIGHT: f32 = 28.0;
/// Diameter of an end-cap button.
const BUTTON: f32 = 22.0;

/// A search box around a single-line `TextInput`.
#[derive(IntoElement)]
pub struct SearchField {
    input: AnyElement,
    focused: bool,
    count: Option<SharedString>,
    on_clear: Option<ClickHandler>,
    end: SmallVec<[AnyElement; 2]>,
}

impl SearchField {
    /// A field around `input`.
    #[must_use]
    pub fn new(input: impl IntoElement) -> Self {
        Self {
            input: input.into_any_element(),
            focused: false,
            count: None,
            on_clear: None,
            end: SmallVec::new(),
        }
    }

    /// Whether the input has the keyboard.
    #[must_use]
    pub const fn focused(mut self, focused: bool) -> Self {
        self.focused = focused;
        self
    }

    /// The result count (`3 of 41`), shown while there is a query or a
    /// filter.
    #[must_use]
    pub fn count(mut self, count: Option<impl Into<SharedString>>) -> Self {
        self.count = count.map(Into::into);
        self
    }

    /// Clear; give it only while there is a query.
    #[must_use]
    pub fn on_clear(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_clear = Some(Box::new(handler));
        self
    }

    /// A control in the end cap, after the hairline.
    #[must_use]
    pub fn end(mut self, element: impl IntoElement) -> Self {
        self.end.push(element.into_any_element());
        self
    }
}

impl RenderOnce for SearchField {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let has_end = !self.end.is_empty();
        div()
            .w_full()
            .h(px(SEARCH_FIELD_HEIGHT))
            .flex()
            .items_center()
            .gap(px(space::TIGHT))
            .pl(px(space::INLINE))
            .pr(px(3.))
            .rounded(px(radius::ROW))
            .hairline(hw)
            .border_color(if self.focused {
                t.line_focus
            } else {
                t.line_secondary
            })
            .bg(t.bg_primary)
            .type_xs()
            .text_color(t.fg_primary)
            .child(Icon::new(IconName::Search).color(t.fg_tertiary))
            .child(div().min_w_0().flex_1().pl(px(2.)).child(self.input))
            .children(
                self.count
                    .map(|c| div().flex_none().text_color(t.fg_quaternary).child(c)),
            )
            .children(self.on_clear.map(|handler| {
                SearchFieldButton::new("search-clear", IconName::X, "Clear search")
                    .ghost()
                    .on_click(handler)
            }))
            .when(has_end, |d| {
                d.child(div().flex_none().w(hw).h(px(14.)).bg(t.line_base))
                    .children(self.end)
            })
    }
}

/// A round button in a [`SearchField`]'s end cap: Clear, Filter. Its name is
/// its tooltip and accessible label. `active` fills it with the primary ink
/// while what it opens applies something (a filter is on), with how many as
/// a count on it.
#[derive(IntoElement)]
pub struct SearchFieldButton {
    id: ElementId,
    icon: IconName,
    label: SharedString,
    ghost: bool,
    active: Option<u32>,
    focused: bool,
    on_click: Option<ClickHandler>,
}

impl SearchFieldButton {
    /// A muted round button.
    #[must_use]
    pub fn new(id: impl Into<ElementId>, icon: IconName, label: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            icon,
            label: label.into(),
            ghost: false,
            active: None,
            focused: false,
            on_click: None,
        }
    }

    /// No fill until hovered (Clear).
    #[must_use]
    pub const fn ghost(mut self) -> Self {
        self.ghost = true;
        self
    }

    /// Filled, with `count` on it, while `count` is above zero.
    #[must_use]
    pub const fn active(mut self, count: u32) -> Self {
        self.active = if count > 0 { Some(count) } else { None };
        self
    }

    /// It has the keyboard: drawn with the focus line.
    #[must_use]
    pub const fn focused(mut self, focused: bool) -> Self {
        self.focused = focused;
        self
    }

    /// Runs on a click.
    #[must_use]
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for SearchFieldButton {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let (fill, ink) = match (self.active, self.ghost) {
            (Some(_), _) => (Some(t.fg_primary), t.bg_base),
            (None, true) => (None, t.fg_tertiary),
            (None, false) => (Some(t.bg_muted), t.fg_secondary),
        };
        let hover = t.bg_subtle;
        let active = self.active.is_some();
        let mut el = div().id(self.id);
        if let Some(fill) = fill {
            el = el.bg(fill);
        }
        if self.focused {
            el = el.hairline(hairline(window)).border_color(t.line_focus);
        }
        el.relative()
            .flex_none()
            .size(px(BUTTON))
            .rounded_full()
            .flex()
            .items_center()
            .justify_center()
            .role(Role::Button)
            .aria_label(self.label.clone())
            .tooltip(Tooltip::text(self.label))
            .when(!active, |d| d.hover(move |s| s.bg(hover)))
            .child(Icon::new(self.icon).size(IconSize::Sm).color(ink))
            .when_some(self.active, |d, n| {
                d.child(
                    div()
                        .absolute()
                        .top(px(-6.))
                        .right(px(-7.))
                        .child(Count::new(n).on_icon(CountTone::Neutral)),
                )
            })
            .when_some(self.on_click, |d, handler| {
                d.on_click(move |event, window, cx| {
                    cx.stop_propagation();
                    handler(event, window, cx);
                })
            })
    }
}
