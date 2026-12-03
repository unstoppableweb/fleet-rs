//! `Tooltip`: the one hover hint. A control that is icon-only, or unavailable
//! and must say why, hangs one off GPUI's `.tooltip(...)`:
//!
//! ```text
//! div().id("x").tooltip(Tooltip::text("Why this is off"))
//! ```
//!
//! The surface is the fourth raised step (`bg_quaternary`) with a hairline and
//! no shadow of its own beyond the overlay shadow every floating surface
//! carries. It never repeats a visible label (`docs/design/overlays.md`,
//! "Tooltips").
//!
//! Two shapes, nothing else:
//!
//! * **Plain** ([`Tooltip::text`]): one line of `text-xs` primary ink.
//! * **Rich** ([`Tooltip::rich`]): a short title at weight 450 over two or
//!   three sentences in secondary ink, in a fixed [`RICH_WIDTH`] column. It
//!   says what an action with consequences will actually do (the session
//!   menu's Park, Stop and Stop tree), so the user does not have to try it.
//!
//! GPUI places a tooltip at the pointer. A menu row's explanation would then
//! cover the rows under it, so a menu shows the same surface as a
//! [`TooltipCard`] beside itself instead ([`MenuSurface::aside`]), for the
//! row under the pointer or the keyboard.
//!
//! [`MenuSurface::aside`]: super::MenuSurface::aside

use gpui::{
    AnyView, App, AppContext as _, IntoElement, ParentElement as _, Render, RenderOnce,
    SharedString, Styled as _, Window, div, prelude::FluentBuilder as _, px,
};

use super::page_header::space;
use crate::theme::{Hairline as _, TextStyle as _, Theme, hairline, radius};

/// Widest a plain tooltip grows.
const PLAIN_MAX_WIDTH: f32 = 280.0;

/// Width of a rich tooltip: its sentences wrap in a steady column instead of
/// shrinking to the longest word.
pub const RICH_WIDTH: f32 = 300.0;

/// The tallest a rich tooltip is expected to be: a title over three
/// sentences at [`RICH_WIDTH`] (eight lines), for placing it where it fits.
pub const RICH_MAX_HEIGHT: f32 = 200.0;

/// What a tooltip says. It is a view only while it shows: GPUI builds it
/// after the pointer rests, so its words are made only when shown. What a
/// control that carries one pays per frame is GPUI's tooltip registration
/// (one hitbox plus a few listeners) while the control is visible.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tooltip {
    title: Option<SharedString>,
    text: SharedString,
}

impl Tooltip {
    /// A builder for `.tooltip(...)`: a tooltip reading `text`.
    pub fn text(
        text: impl Into<SharedString>,
    ) -> impl Fn(&mut Window, &mut App) -> AnyView + 'static {
        Self::plain(text).builder()
    }

    /// A builder for `.tooltip(...)`: a rich tooltip, `title` over `body`.
    pub fn rich(
        title: impl Into<SharedString>,
        body: impl Into<SharedString>,
    ) -> impl Fn(&mut Window, &mut App) -> AnyView + 'static {
        Self::titled(title, body).builder()
    }

    /// The content of a plain tooltip, for a component that takes one
    /// ([`MenuItem`](super::MenuItem)).
    #[must_use]
    pub fn plain(text: impl Into<SharedString>) -> Self {
        Self {
            title: None,
            text: text.into(),
        }
    }

    /// The content of a rich tooltip: `title` over `body`.
    #[must_use]
    pub fn titled(title: impl Into<SharedString>, body: impl Into<SharedString>) -> Self {
        Self {
            title: Some(title.into()),
            text: body.into(),
        }
    }

    /// The title of a rich tooltip; `None` for a plain one.
    #[must_use]
    pub const fn title(&self) -> Option<&SharedString> {
        self.title.as_ref()
    }

    /// The text: a plain tooltip's line, a rich tooltip's body.
    #[must_use]
    pub const fn body(&self) -> &SharedString {
        &self.text
    }

    /// The builder `.tooltip(...)` takes.
    pub fn builder(self) -> impl Fn(&mut Window, &mut App) -> AnyView + 'static {
        move |_, cx| {
            #[cfg(feature = "headless")]
            cx.set_global(ShownTooltip(Some(self.clone())));
            cx.new(|_| self.clone()).into()
        }
    }
}

/// The last tooltip GPUI built, so a headless check can tell which one a
/// pointer position shows and what it says. Set only when a tooltip is built
/// (after the pointer rests), never per frame.
#[cfg(feature = "headless")]
#[derive(Debug, Default)]
pub struct ShownTooltip(pub Option<Tooltip>);

#[cfg(feature = "headless")]
impl gpui::Global for ShownTooltip {}

impl Render for Tooltip {
    fn render(&mut self, _: &mut Window, _: &mut gpui::Context<'_, Self>) -> impl IntoElement {
        TooltipCard::new(self.clone())
    }
}

/// A tooltip's surface as an element, for a surface that shows it where it
/// chooses rather than at the pointer (a menu's explanation of a row).
#[derive(IntoElement)]
pub struct TooltipCard {
    tip: Tooltip,
    body: Option<gpui::AnyElement>,
}

impl TooltipCard {
    /// The surface of `tip`.
    #[must_use]
    pub const fn new(tip: Tooltip) -> Self {
        Self { tip, body: None }
    }
    /// Structured rich content (for example timestamped status glyphs).
    #[must_use]
    pub fn body(mut self, body: impl IntoElement) -> Self {
        self.body = Some(body.into_any_element());
        self
    }
}

impl RenderOnce for TooltipCard {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let Tooltip { title, text } = self.tip;
        let surface = div()
            .rounded(px(radius::MD))
            .hairline(hairline(window))
            .border_color(t.line_secondary)
            .bg(t.bg_quaternary)
            .shadow_lg()
            .type_xs()
            .text_color(t.fg_primary);
        let has_body = self.body.is_some() || !text.is_empty();
        let body = self.body.unwrap_or_else(|| text.into_any_element());
        match title {
            None => surface
                .max_w(px(PLAIN_MAX_WIDTH))
                .px(px(space::INLINE))
                .py(px(space::TIGHT))
                .child(body),
            Some(title) => surface
                .w(px(RICH_WIDTH))
                .flex()
                .flex_col()
                .gap(px(space::TIGHT))
                .px(px(space::ITEM))
                .py(px(space::INLINE))
                .child(div().medium().child(title))
                .when(has_body, |surface| {
                    surface.child(div().text_color(t.fg_secondary).child(body))
                }),
        }
    }
}
