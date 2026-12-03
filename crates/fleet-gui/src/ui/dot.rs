//! `Dot`: a 6px marker for a meaning with no text.

use gpui::{App, Hsla, IntoElement, RenderOnce, Styled as _, Window, div, px};

use crate::theme::{Theme, Tokens};

/// What a [`Dot`] means. Nothing else exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DotTone {
    /// Unread (blue).
    Unread,
    /// Waiting on you (orange).
    Attention,
    /// A filter is on, or a quiet neutral state (grey).
    Filter,
    /// Connected or working (green). For a live connection, never for where a
    /// piece of work stands (that is a [`StatusGlyph`](super::StatusGlyph)).
    Success,
    /// Offline or failed (red). Same restriction as `Success`.
    Danger,
}

impl DotTone {
    /// The ink for this tone.
    #[must_use]
    pub const fn color(self, t: &Tokens) -> Hsla {
        match self {
            Self::Unread => t.fg_info,
            Self::Attention => t.fg_warning,
            Self::Filter => t.fg_quaternary,
            Self::Success => t.fg_success_strong,
            Self::Danger => t.fg_destructive_strong,
        }
    }
}

/// A 6px dot.
#[derive(IntoElement)]
pub struct Dot {
    tone: DotTone,
}

impl Dot {
    /// A dot of `tone`.
    #[must_use]
    pub const fn new(tone: DotTone) -> Self {
        Self { tone }
    }
}

impl RenderOnce for Dot {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let color = self.tone.color(cx.global::<Theme>());
        div().flex_none().size(px(6.)).rounded_full().bg(color)
    }
}
