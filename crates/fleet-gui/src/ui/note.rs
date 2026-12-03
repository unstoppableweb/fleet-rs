//! `InlineNote`: a line of context inside a row or a section.
//!
//! A `Notice` is a surface for a state the whole view should know about; an
//! `InlineNote` is the quiet line under one row (or at the head of a list) that
//! says something about that row only: a variable to set, a value that was
//! withheld, why a folder could not be read. A glyph, then text that wraps.
//! No surface, no border.

use gpui::{
    App, IntoElement, ParentElement as _, RenderOnce, SharedString, Styled as _, StyledText,
    Window, div, px,
};

use super::icon::{Icon, IconName, IconSize};
use super::selectable_text::{Selectable, SelectableText};
use crate::theme::{TextStyle as _, Theme};

/// How much the note matters. Nothing else exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NoteTone {
    /// Worth knowing: quiet ink.
    #[default]
    Info,
    /// The user has something to do or decide.
    Warning,
    /// Something failed here.
    Destructive,
    /// Work is running: a turning glyph (still under reduced motion), for the
    /// one line that says what the control or list around it is waiting for.
    Working,
}

/// A glyph and a line of wrapping text.
#[derive(IntoElement)]
pub struct InlineNote {
    tone: NoteTone,
    text: SharedString,
    mono: bool,
    selectable: Option<Selectable>,
}

impl InlineNote {
    /// A note.
    #[must_use]
    pub fn new(tone: NoteTone, text: impl Into<SharedString>) -> Self {
        Self {
            tone,
            text: text.into(),
            mono: false,
            selectable: None,
        }
    }

    /// The text is a message from a tool or the system (an error), shown as
    /// given.
    #[must_use]
    pub const fn mono(mut self) -> Self {
        self.mono = true;
        self
    }

    /// Makes the note text selectable.
    #[must_use]
    pub fn selectable(mut self, selectable: Selectable) -> Self {
        self.selectable = Some(selectable);
        self
    }
}

impl RenderOnce for InlineNote {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let (icon, glyph_ink, text_ink) = match self.tone {
            NoteTone::Info => (IconName::Info, t.fg_quaternary, t.fg_tertiary),
            NoteTone::Warning => (IconName::TriangleAlert, t.fg_warning, t.fg_secondary),
            NoteTone::Destructive => (IconName::CircleAlert, t.fg_destructive, t.fg_secondary),
            NoteTone::Working => (IconName::LoaderCircle, t.fg_tertiary, t.fg_secondary),
        };
        let glyph = Icon::new(icon).size(IconSize::Xs).color(glyph_ink);
        let glyph = if self.tone == NoteTone::Working {
            glyph.spin()
        } else {
            glyph
        };
        let text_content = match self.selectable {
            Some(selectable) => {
                SelectableText::new(StyledText::new(selectable.text.clone()), selectable)
                    .into_any_element()
            }
            None => self.text.into_any_element(),
        };
        let text = div()
            .min_w_0()
            .flex_1()
            .type_xs()
            .text_color(text_ink)
            .child(text_content);
        div()
            .w_full()
            .flex()
            .flex_row()
            .items_start()
            .gap(px(6.))
            .child(
                // The glyph centres on the first line of text.
                div()
                    .flex_none()
                    .h(px(18.))
                    .flex()
                    .items_center()
                    .child(glyph),
            )
            .child(if self.mono { text.mono() } else { text })
    }
}
