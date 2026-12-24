//! Form pieces: a labelled field frame, a checkbox and a choice chip.

use gpui::{
    AnyElement, App, ClickEvent, ElementId, Hsla, InteractiveElement as _, IntoElement,
    ParentElement as _, RenderOnce, Role, SharedString, StatefulInteractiveElement as _,
    Styled as _, Window, div, prelude::FluentBuilder as _, px,
};

use super::icon::{Icon, IconName, IconSize};
use super::page_header::space;
use super::tooltip::Tooltip;
use crate::theme::{Hairline as _, TextStyle, Theme, hairline, radius};

type ClickHandler = Box<dyn Fn(&ClickEvent, &mut Window, &mut App) + 'static>;

/// A text input's frame: the box (hairline, `radius::MD`) with an optional
/// label above it and a description below. Focus shows the focus line; an
/// error ([`Field::error`]) takes the description's place in `fg_destructive`
/// and draws the box's line in `line_destructive`.
#[derive(IntoElement)]
pub struct Field {
    label: Option<SharedString>,
    description: Option<SharedString>,
    error: Option<SharedString>,
    focused: bool,
    mono: bool,
    trailing: Option<AnyElement>,
    input: AnyElement,
}

impl Field {
    /// A frame around `input` (a `TextInput` entity).
    #[must_use]
    pub fn new(input: impl IntoElement) -> Self {
        Self {
            label: None,
            description: None,
            error: None,
            focused: false,
            mono: false,
            trailing: None,
            input: input.into_any_element(),
        }
    }

    /// A control beside the box (a "Browse…" button), on the same row.
    #[must_use]
    pub fn trailing(mut self, element: impl IntoElement) -> Self {
        self.trailing = Some(element.into_any_element());
        self
    }

    /// The label above the box.
    #[must_use]
    pub fn label(mut self, label: impl Into<SharedString>) -> Self {
        self.label = Some(label.into());
        self
    }

    /// A line under the box.
    #[must_use]
    pub fn description(mut self, description: impl Into<SharedString>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// Why what is in the box would be refused, checked as it is typed:
    /// shown under the box instead of the description.
    #[must_use]
    pub fn error(mut self, error: Option<impl Into<SharedString>>) -> Self {
        self.error = error.map(Into::into);
        self
    }

    /// Whether the input has focus.
    #[must_use]
    pub const fn focused(mut self, focused: bool) -> Self {
        self.focused = focused;
        self
    }

    /// The value is an identifier (a path, a branch, a model id).
    #[must_use]
    pub const fn mono(mut self) -> Self {
        self.mono = true;
        self
    }
}

impl RenderOnce for Field {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let framed = div()
            .w_full()
            .px(px(space::INLINE))
            .py(px(6.))
            .rounded(px(radius::MD))
            .hairline(hw)
            .border_color(if self.error.is_some() {
                t.line_destructive
            } else if self.focused {
                t.line_focus
            } else {
                t.line_secondary
            })
            .bg(t.bg_primary)
            .type_xs()
            .text_color(t.fg_primary)
            .when(self.mono, TextStyle::mono)
            .child(self.input);
        div()
            .w_full()
            .flex()
            .flex_col()
            .gap(px(space::TIGHT))
            .children(
                self.label
                    .map(|l| div().type_xs().medium().text_color(t.fg_primary).child(l)),
            )
            .child(
                div()
                    .w_full()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(px(space::INLINE))
                    .child(div().min_w_0().flex_1().child(framed))
                    .children(self.trailing),
            )
            .children(match self.error {
                Some(error) => Some(div().type_2xs().text_color(t.fg_destructive).child(error)),
                None => self
                    .description
                    .map(|d| div().type_2xs().text_color(t.fg_tertiary).child(d)),
            })
    }
}

/// A checkbox with its label.
#[derive(IntoElement)]
pub struct Checkbox {
    id: ElementId,
    label: SharedString,
    description: Option<SharedString>,
    checked: bool,
    on_click: Option<ClickHandler>,
}

impl Checkbox {
    /// A checkbox.
    #[must_use]
    pub fn new(id: impl Into<ElementId>, label: impl Into<SharedString>, checked: bool) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            description: None,
            checked,
            on_click: None,
        }
    }

    /// Why one would tick it.
    #[must_use]
    pub fn description(mut self, description: impl Into<SharedString>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// Runs when toggled.
    #[must_use]
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for Checkbox {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        #[cfg(test)]
        let selector = self.id.clone();
        let row = div()
            .id(self.id)
            .w_full()
            .flex()
            .flex_row()
            .items_start()
            .gap(px(space::INLINE))
            .type_xs()
            .child(
                div()
                    .flex_none()
                    .mt(px(1.))
                    .child(CheckMark::new(self.checked)),
            )
            .child(
                div()
                    .min_w_0()
                    .flex_1()
                    .flex()
                    .flex_col()
                    .child(div().text_color(t.fg_primary).child(self.label))
                    .children(
                        self.description
                            .map(|d| div().text_color(t.fg_tertiary).child(d)),
                    ),
            );
        #[cfg(test)]
        let row = row.debug_selector(move || selector.to_string());
        match self.on_click {
            Some(handler) => row.on_click(handler),
            None => row,
        }
    }
}

/// The 16px box of a checkbox, with no label: for rows that bring their own
/// (a list of switchable things). `Checkbox` is a labelled `CheckMark`.
#[derive(IntoElement)]
pub struct CheckMark {
    checked: bool,
    dimmed: bool,
}

impl CheckMark {
    /// A box, ticked or not.
    #[must_use]
    pub const fn new(checked: bool) -> Self {
        Self {
            checked,
            dimmed: false,
        }
    }

    /// Not available now (its owner is switched off): a quieter box that
    /// keeps showing its own state.
    #[must_use]
    pub const fn dimmed(mut self, dimmed: bool) -> Self {
        self.dimmed = dimmed;
        self
    }
}

impl RenderOnce for CheckMark {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let (fill, edge, ink) = match (self.checked, self.dimmed) {
            (true, false) => (t.bg_accent, t.bg_accent, t.fg_emphasis),
            (true, true) => (t.bg_muted, t.line_secondary, t.fg_disabled),
            (false, false) => (t.bg_primary, t.line_selected, t.fg_emphasis),
            (false, true) => (t.bg_subtle, t.line_secondary, t.fg_disabled),
        };
        div()
            .flex_none()
            .size(px(16.))
            .flex()
            .items_center()
            .justify_center()
            .rounded(px(radius::SM))
            .hairline(hw)
            .border_color(edge)
            .bg(fill)
            .when(self.checked, |d| {
                d.child(Icon::new(IconName::Check).size(IconSize::Xs).color(ink))
            })
    }
}

/// A capsule that is one of several choices. Selection is neutral (`bg_muted`
/// and primary ink), never the accent: the accent belongs to the one action.
#[derive(IntoElement)]
pub struct Choice {
    id: ElementId,
    label: SharedString,
    selected: bool,
    mono: bool,
    on_click: Option<ClickHandler>,
}

impl Choice {
    /// A choice.
    #[must_use]
    pub fn new(id: impl Into<ElementId>, label: impl Into<SharedString>, selected: bool) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            selected,
            mono: false,
            on_click: None,
        }
    }

    /// The label is an identifier (an agent name).
    #[must_use]
    pub const fn mono(mut self) -> Self {
        self.mono = true;
        self
    }

    /// Runs when chosen.
    #[must_use]
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for Choice {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let hover = t.bg_subtle;
        let chip = div()
            .id(self.id)
            .flex_none()
            .h(px(24.))
            .px(px(10.))
            .flex()
            .items_center()
            .rounded_full()
            .hairline(hw)
            .type_xs()
            .when(self.mono, TextStyle::mono)
            .when(self.selected, |d| {
                d.bg(t.bg_muted)
                    .border_color(t.line_selected)
                    .text_color(t.fg_primary)
            })
            .when(!self.selected, move |d| {
                d.border_color(t.line_secondary)
                    .text_color(t.fg_secondary)
                    .hover(move |s| s.bg(hover))
            })
            .child(self.label);
        match self.on_click {
            Some(handler) => chip.on_click(handler),
            None => chip,
        }
    }
}

/// A named color choice in a compact palette.
#[derive(IntoElement)]
pub struct ColorSwatch {
    id: ElementId,
    label: SharedString,
    color: Hsla,
    selected: bool,
    on_click: Option<ClickHandler>,
}

impl ColorSwatch {
    /// A named, accessible color choice.
    #[must_use]
    pub fn new(
        id: impl Into<ElementId>,
        label: impl Into<SharedString>,
        color: Hsla,
        selected: bool,
    ) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            color,
            selected,
            on_click: None,
        }
    }

    /// Runs when chosen.
    #[must_use]
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for ColorSwatch {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let selector = self.id.clone();
        let hover = t.bg_subtle;
        let row = div()
            .debug_selector(move || selector.to_string())
            .id(self.id)
            .role(Role::Button)
            .aria_label(self.label.clone())
            .tooltip(Tooltip::text(self.label.clone()))
            .size(px(24.))
            .flex_none()
            .flex()
            .items_center()
            .justify_center()
            .rounded_full()
            .hairline(hw)
            .border_color(if self.selected {
                t.line_selected
            } else {
                t.line_secondary
            })
            .bg(if self.selected {
                t.bg_muted
            } else {
                t.bg_primary
            })
            .child(div().size(px(8.)).rounded_full().bg(self.color));
        let row = if self.selected {
            row
        } else {
            row.hover(move |style| style.bg(hover))
        };
        match self.on_click {
            Some(handler) => row.on_click(handler).into_any_element(),
            None => row.into_any_element(),
        }
    }
}
