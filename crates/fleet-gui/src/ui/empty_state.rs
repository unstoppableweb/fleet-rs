//! `EmptyState`: there is nothing here yet. Says why, and what to do next.

use gpui::{
    App, IntoElement, ParentElement as _, RenderOnce, SharedString, Styled as _, Window, div, px,
};

use super::icon::{Icon, IconName, IconSize};
use crate::theme::{TextStyle as _, Theme};

/// A centred placeholder: quiet art, one sentence, an optional explanation.
#[derive(IntoElement)]
pub struct EmptyState {
    art: IconName,
    title: SharedString,
    description: Option<SharedString>,
    action: Option<gpui::AnyElement>,
}

impl EmptyState {
    /// An empty state with art and a one-sentence title.
    #[must_use]
    pub fn new(art: IconName, title: impl Into<SharedString>) -> Self {
        Self {
            art,
            title: title.into(),
            description: None,
            action: None,
        }
    }

    /// The next available action (a button).
    #[must_use]
    pub fn action(mut self, element: impl IntoElement) -> Self {
        self.action = Some(element.into_any_element());
        self
    }

    /// Why it is empty and what the user can do.
    #[must_use]
    pub fn description(mut self, description: impl Into<SharedString>) -> Self {
        self.description = Some(description.into());
        self
    }
}

impl RenderOnce for EmptyState {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        div()
            .size_full()
            .flex()
            .flex_col()
            .items_center()
            .justify_center()
            .gap(px(8.))
            .child(
                Icon::new(self.art)
                    .size(IconSize::Xxl)
                    .color(t.fg_quaternary),
            )
            .child(
                div()
                    .type_s()
                    .medium()
                    .text_color(t.fg_secondary)
                    .child(self.title),
            )
            .children(self.description.map(|d| {
                div()
                    .max_w(px(360.))
                    .type_xs()
                    .text_color(t.fg_tertiary)
                    .child(d)
            }))
            .children(self.action.map(|a| div().pt(px(4.)).child(a)))
    }
}
