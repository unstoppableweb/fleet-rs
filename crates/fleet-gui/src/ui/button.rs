//! `Button`: every action. A capsule, in the variants and sizes Canopy lists.
//!
//! `Secondary` is the default for routine actions; `Primary` is the single
//! highest-priority action on a view (one per view). Navigation is a row or a
//! link, never a button.

use gpui::{
    App, ClickEvent, ElementId, Hsla, InteractiveElement as _, IntoElement, ParentElement as _,
    RenderOnce, Role, SharedString, StatefulInteractiveElement as _, Styled as _, Window, div,
    prelude::FluentBuilder as _, px,
};

use super::icon::{Icon, IconName, IconSize};
use crate::theme::{Hairline as _, TextStyle as _, Theme, Tokens, hairline};

/// Visual treatment. Nothing else exists; an unlisted variant is a bug.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ButtonVariant {
    /// The single most important action on the view. Solid accent.
    Primary,
    /// Every routine action. The default.
    #[default]
    Secondary,
    /// Toolbar and icon actions on a page surface.
    Ghost,
    /// Actions repeated on every row of a list; a step quieter at rest.
    GhostQuiet,
    /// A quiet destructive action beside others.
    GhostDestructive,
    /// Destroys something for good. Solid.
    Destructive,
}

/// Visible control height, at or below the 36px app maximum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ButtonSize {
    /// 28px, 14px label.
    Sm,
    /// 32px, 14px label.
    #[default]
    Md,
    /// 36px, 14px label.
    Lg,
    /// 28px, 13px label: Settings, dense panels and page headers.
    Compact,
}

impl ButtonSize {
    /// Height in px.
    #[must_use]
    pub const fn height(self) -> f32 {
        match self {
            Self::Sm | Self::Compact => 28.0,
            Self::Md => 32.0,
            Self::Lg => 36.0,
        }
    }

    const fn padding(self) -> f32 {
        match self {
            Self::Sm => 10.0,
            Self::Md | Self::Compact => 12.0,
            Self::Lg => 16.0,
        }
    }
}

/// `(fill, hover fill, ink, border)` of a variant. `Hsla::default()` is
/// transparent (alpha 0).
fn colors(variant: ButtonVariant, t: &Tokens) -> (Hsla, Hsla, Hsla, Hsla) {
    let clear = Hsla::default();
    match variant {
        ButtonVariant::Primary => (t.bg_accent, t.bg_accent_hover, t.fg_emphasis, clear),
        ButtonVariant::Secondary => (
            t.bg_quaternary,
            t.bg_quaternary.blend(t.bg_subtle),
            t.fg_primary,
            t.line_secondary,
        ),
        ButtonVariant::Ghost => (clear, t.bg_secondary, t.fg_secondary, clear),
        ButtonVariant::GhostQuiet => (clear, t.bg_subtle, t.fg_tertiary, clear),
        ButtonVariant::GhostDestructive => {
            (clear, t.bg_destructive_subtle, t.fg_destructive, clear)
        }
        ButtonVariant::Destructive => (
            t.bg_destructive,
            t.bg_destructive_hover,
            t.fg_emphasis,
            clear,
        ),
    }
}

type ClickHandler = Box<dyn Fn(&ClickEvent, &mut Window, &mut App) + 'static>;

/// A button.
#[derive(IntoElement)]
pub struct Button {
    id: ElementId,
    label: Option<SharedString>,
    icon: Option<IconName>,
    leading: Option<gpui::AnyElement>,
    segment: Option<bool>,
    variant: ButtonVariant,
    size: ButtonSize,
    disabled: bool,
    selected: bool,
    focus: Option<gpui::FocusHandle>,
    /// A long label takes more lines instead of leaving its row (approval card).
    pub(super) wraps: bool,
    tooltip: Option<SharedString>,
    aria_label: Option<SharedString>,
    on_click: Option<ClickHandler>,
}

impl Button {
    /// A labelled button.
    #[must_use]
    pub fn new(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            label: Some(label.into()),
            icon: None,
            leading: None,
            segment: None,
            variant: ButtonVariant::Secondary,
            size: ButtonSize::Md,
            disabled: false,
            selected: false,
            focus: None,
            wraps: false,
            tooltip: None,
            aria_label: None,
            on_click: None,
        }
    }

    /// An icon-only button: a circle, as wide as it is tall. The caller names
    /// it in a tooltip once tooltips exist; until then the icon must be
    /// unambiguous.
    #[must_use]
    pub fn icon_only(id: impl Into<ElementId>, icon: IconName) -> Self {
        Self {
            id: id.into(),
            label: None,
            icon: Some(icon),
            leading: None,
            segment: None,
            variant: ButtonVariant::Ghost,
            size: ButtonSize::Compact,
            disabled: false,
            selected: false,
            focus: None,
            wraps: false,
            tooltip: None,
            aria_label: None,
            on_click: None,
        }
    }

    /// A glyph before the label.
    #[must_use]
    pub const fn icon(mut self, icon: IconName) -> Self {
        self.icon = Some(icon);
        self
    }

    /// Sets the variant.
    #[must_use]
    pub const fn variant(mut self, variant: ButtonVariant) -> Self {
        self.variant = variant;
        self
    }

    /// Sets the size.
    #[must_use]
    pub const fn size(mut self, size: ButtonSize) -> Self {
        self.size = size;
        self
    }

    /// The name assistive technology reads for the button. An icon-only
    /// button has no visible label, so it takes one (the same words as its
    /// tooltip).
    #[must_use]
    pub fn aria_label(mut self, label: impl Into<SharedString>) -> Self {
        self.aria_label = Some(label.into());
        self
    }

    /// Unavailable: ignores hover and press and swallows the click.
    #[must_use]
    pub const fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }

    /// A toggle that is on: the neutral selection fill (`bg_muted`) and
    /// primary ink, as a selected row has. A disabled button ignores it.
    #[must_use]
    pub const fn selected(mut self, selected: bool) -> Self {
        self.selected = selected;
        self
    }

    /// A stop for the keyboard: enter presses it, once per key press.
    #[must_use]
    pub fn track_focus(mut self, focus: gpui::FocusHandle) -> Self {
        self.focus = Some(focus);
        self
    }

    /// A hover explanation, including on a disabled button.
    #[must_use]
    pub fn tooltip(mut self, text: Option<impl Into<SharedString>>) -> Self {
        self.tooltip = text.map(Into::into);
        self
    }

    /// A product icon from the installed application (keeps its own colors).
    #[must_use]
    pub fn leading(mut self, element: impl IntoElement) -> Self {
        self.leading = Some(element.into_any_element());
        self
    }

    /// Runs when clicked.
    #[must_use]
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for Button {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let (fill, hover, ink, border) = colors(self.variant, &t);
        let icon_only = self.label.is_none();
        let h = self.size.height();
        let (fill, ink, border) = if self.disabled {
            let filled = fill.a > 0.0;
            (
                if filled { t.bg_disabled } else { fill },
                t.fg_disabled,
                if filled { border } else { Hsla::default() },
            )
        } else if self.selected {
            (t.bg_muted, t.fg_primary, border)
        } else {
            (fill, ink, border)
        };

        let selector = self.id.clone();
        let mut el = div()
            .debug_selector(move || selector.to_string())
            .id(self.id)
            .flex_none()
            .flex()
            .items_center()
            .justify_center()
            .gap(px(6.))
            .h(px(h))
            .rounded_full()
            .hairline(hw)
            .border_color(border)
            .bg(fill)
            .text_color(ink)
            .medium()
            .whitespace_nowrap()
            .when_some(self.aria_label, |el, label| {
                el.role(Role::Button).aria_label(label)
            })
            .when_some(self.focus, |el, focus| {
                el.track_focus(&focus)
                    .focus(|s| s.border_2().border_color(t.line_focus))
            });
        el = if matches!(self.size, ButtonSize::Compact) {
            el.type_xs()
        } else {
            el.type_s()
        };
        el = if icon_only {
            el.w(px(h))
        } else {
            el.px(px(self.size.padding()))
        };
        if self.wraps {
            el = el.block().max_w_full().h_auto().min_h(px(h)).py(px(4.));
            el = el.rounded(px(h / 2.)).whitespace_normal();
        }
        if let Some(start) = self.segment {
            el = el.rounded_none().border_0();
            el = if start {
                el.rounded_l_full()
            } else {
                el.rounded_r_full()
                    .hairline_l(hw)
                    .border_color(t.line_secondary)
            };
        }
        if let Some(leading) = self.leading {
            el = el.child(leading);
        }
        if let Some(icon) = self.icon {
            el = el.child(Icon::new(icon).size(IconSize::Sm).color(ink));
        }
        if let Some(label) = self.label {
            el = el.child(label);
        }
        if let Some(text) = self.tooltip {
            el = el.tooltip(super::Tooltip::text(text));
        }
        if self.disabled {
            // The click is swallowed, not handed to a row behind it.
            el.cursor_not_allowed()
                .on_click(|_, _, cx| cx.stop_propagation())
        } else {
            let el = el.hover(move |s| s.bg(hover));
            match self.on_click {
                Some(handler) => el.on_click(move |e, w, cx| {
                    cx.stop_propagation();
                    handler(e, w, cx);
                }),
                None => el,
            }
        }
    }
}

/// Two independently clickable segments on one Secondary capsule, at Compact size.
#[derive(IntoElement)]
pub struct SplitButton {
    primary: Button,
    menu: Button,
}

impl SplitButton {
    /// The primary opens the last target; the menu segment always opens the picker.
    #[must_use]
    pub fn new(mut primary: Button, mut menu: Button) -> Self {
        primary.size = ButtonSize::Compact;
        primary.variant = ButtonVariant::Secondary;
        primary.segment = Some(true);
        menu.size = ButtonSize::Compact;
        menu.variant = ButtonVariant::Secondary;
        menu.segment = Some(false);
        Self { primary, menu }
    }
}

impl RenderOnce for SplitButton {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        div()
            .flex_none()
            .flex()
            .items_center()
            .rounded_full()
            .overflow_hidden()
            .hairline(hairline(window))
            .border_color(t.line_secondary)
            .bg(t.bg_quaternary)
            .child(self.primary)
            .child(self.menu)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heights_stay_under_the_app_maximum() {
        for size in [
            ButtonSize::Sm,
            ButtonSize::Md,
            ButtonSize::Lg,
            ButtonSize::Compact,
        ] {
            assert!(size.height() <= 36.0);
        }
    }

    #[test]
    fn only_filled_variants_have_a_fill() {
        let t = Tokens::light();
        for (variant, filled) in [
            (ButtonVariant::Primary, true),
            (ButtonVariant::Secondary, true),
            (ButtonVariant::Destructive, true),
            (ButtonVariant::Ghost, false),
            (ButtonVariant::GhostQuiet, false),
            (ButtonVariant::GhostDestructive, false),
        ] {
            assert_eq!(colors(variant, &t).0.a > 0.0, filled, "{variant:?}");
        }
    }
}
