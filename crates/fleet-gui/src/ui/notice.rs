//! `Notice`: a state to know about while the user keeps working.
//!
//! One neutral surface for every intent: the leading glyph's ink carries the
//! meaning; the box, the copy and the actions are never tinted. Lead with the
//! state, then the explanation on the same line.

use gpui::{
    AnyElement, App, Hsla, IntoElement, ParentElement as _, RenderOnce, SharedString, Styled as _,
    Window, div, px,
};

use super::icon::{Icon, IconName};
use crate::theme::{Hairline as _, TextStyle as _, Theme, hairline, radius};

/// What the notice is about. Nothing else exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NoticeIntent {
    /// Plain information.
    #[default]
    Neutral,
    /// Needs the user's attention.
    Attention,
    /// Something failed.
    Destructive,
    /// Something worked.
    Positive,
}

impl NoticeIntent {
    /// The leading glyph and its ink: the one place the intent shows (the
    /// toast cards share it).
    pub(crate) fn glyph(self, t: &Theme) -> (IconName, Hsla) {
        match self {
            Self::Neutral => (IconName::Info, t.fg_tertiary),
            Self::Attention => (IconName::TriangleAlert, t.fg_warning),
            Self::Destructive => (IconName::CircleAlert, t.fg_destructive),
            Self::Positive => (IconName::CircleCheck, t.fg_success),
        }
    }
}

/// A notice.
#[derive(IntoElement)]
pub struct Notice {
    intent: NoticeIntent,
    title: SharedString,
    body: Option<SharedString>,
    trailing: Option<AnyElement>,
}

impl Notice {
    /// A notice that leads with `title`.
    #[must_use]
    pub fn new(intent: NoticeIntent, title: impl Into<SharedString>) -> Self {
        Self {
            intent,
            title: title.into(),
            body: None,
            trailing: None,
        }
    }

    /// The explanation, after the state on the same line.
    #[must_use]
    pub fn body(mut self, body: impl Into<SharedString>) -> Self {
        self.body = Some(body.into());
        self
    }

    /// A live value or action, at the end.
    #[must_use]
    pub fn trailing(mut self, element: impl IntoElement) -> Self {
        self.trailing = Some(element.into_any_element());
        self
    }
}

impl RenderOnce for Notice {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let (icon, ink) = self.intent.glyph(&t);
        let title = div().min_w_0().max_w_full();
        div()
            .w_full()
            .flex()
            .flex_row()
            .items_start()
            .gap(px(8.))
            .px(px(12.))
            .py(px(8.))
            .rounded(px(radius::LG))
            .hairline(hw)
            .border_color(t.line_base)
            .bg(t.bg_primary)
            .type_xs()
            .child(
                // The glyph centres on the first line of copy.
                div()
                    .flex_none()
                    .h(px(18.))
                    .flex()
                    .items_center()
                    .child(Icon::new(icon).color(ink)),
            )
            .child(
                div()
                    .min_w_0()
                    .flex_1()
                    .flex()
                    .flex_row()
                    .flex_wrap()
                    .gap_x(px(6.))
                    .child(title.medium().text_color(t.fg_primary).child(self.title))
                    .children(self.body.map(|body| {
                        div()
                            .min_w_0()
                            .max_w_full()
                            .text_color(t.fg_tertiary)
                            .child(body)
                    })),
            )
            .children(self.trailing)
    }
}
