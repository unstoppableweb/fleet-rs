//! `Badge` (a state or label word) and `Count` (a number).
//!
//! One vocabulary for small markers, geometry from Canopy: an 18px capsule with
//! an 11px label at 450 on a `-subtle` fill, never bordered, uppercase or
//! accent. Routine metadata stays plain text; a marker only communicates a state
//! that improves scanning.

use gpui::{
    AnyElement, App, Hsla, IntoElement, ParentElement as _, RenderOnce, SharedString, Styled as _,
    Window, div, px,
};

use crate::theme::{TextStyle as _, Theme, Tokens, radius};

/// The six tones. Nothing else exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BadgeTone {
    /// Roles, plans and kinds. The default.
    #[default]
    Neutral,
    /// Information, or something new.
    Info,
    /// A good state.
    Success,
    /// Something running out, or waiting.
    Warning,
    /// A failure.
    Danger,
    /// Merged.
    Special,
}

impl BadgeTone {
    /// `(fill, ink)` for a regular badge.
    fn colors(self, t: &Tokens, muted: bool) -> (Hsla, Hsla) {
        let (fill, ink) = match self {
            Self::Neutral if muted => return (t.bg_subtle, t.fg_tertiary),
            Self::Neutral => return (t.bg_muted, t.fg_secondary),
            Self::Info => (t.bg_info_subtle, t.fg_info),
            Self::Success => (t.bg_success_subtle, t.fg_success_strong),
            Self::Warning => (t.bg_warning_subtle, t.fg_warning_strong),
            Self::Danger => (t.bg_destructive_subtle, t.fg_destructive_strong),
            Self::Special => (t.bg_special_subtle, t.fg_special_strong),
        };
        (fill, if muted { ink.opacity(0.7) } else { ink })
    }
}

/// A state or label word.
#[derive(IntoElement)]
pub struct Badge {
    label: SharedString,
    tone: BadgeTone,
    muted: bool,
    compact: bool,
}

impl Badge {
    /// A neutral 18px badge.
    #[must_use]
    pub fn new(label: impl Into<SharedString>) -> Self {
        Self {
            label: label.into(),
            tone: BadgeTone::Neutral,
            muted: false,
            compact: false,
        }
    }

    /// Sets the tone.
    #[must_use]
    pub const fn tone(mut self, tone: BadgeTone) -> Self {
        self.tone = tone;
        self
    }

    /// Quieter fill and ink, for a completed or de-emphasised row.
    #[must_use]
    pub const fn muted(mut self, muted: bool) -> Self {
        self.muted = muted;
        self
    }

    /// The 16px square tag with a 10px label, for dense views only.
    #[must_use]
    pub const fn compact(mut self) -> Self {
        self.compact = true;
        self
    }
}

impl RenderOnce for Badge {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let (fill, ink) = self.tone.colors(cx.global::<Theme>(), self.muted);
        let base = div()
            .flex_none()
            .flex()
            .items_center()
            .whitespace_nowrap()
            .medium()
            .bg(fill)
            .text_color(ink);
        if self.compact {
            base.h(px(16.))
                .px(px(4.))
                .rounded(px(radius::SM))
                .type_3xs()
                .child(self.label)
        } else {
            base.h(px(18.))
                .px(px(7.))
                .rounded_full()
                .type_2xs()
                .child(self.label)
        }
    }
}

/// How a [`Count`] sits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CountTone {
    /// Neutral capsule.
    #[default]
    Neutral,
    /// Unread: blue.
    Unread,
    /// Waiting on you: orange.
    Attention,
}

/// A number: plain quiet text beside a label, or a 16px capsule on an icon.
#[derive(IntoElement)]
pub struct Count {
    value: u32,
    on_icon: Option<CountTone>,
}

/// Largest number a count on an icon shows before it reads `99+`.
pub const COUNT_CAP: u32 = 99;

impl Count {
    /// A plain count next to a label, in `fg-quaternary`, proportional figures.
    #[must_use]
    pub const fn new(value: u32) -> Self {
        Self {
            value,
            on_icon: None,
        }
    }

    /// A capsule count, capped at `99+`, tabular.
    #[must_use]
    pub const fn on_icon(mut self, tone: CountTone) -> Self {
        self.on_icon = Some(tone);
        self
    }
}

/// The text of a capsule count: the number, or `99+` above the cap.
#[must_use]
fn capped(value: u32) -> SharedString {
    if value > COUNT_CAP {
        SharedString::new_static("99+")
    } else {
        SharedString::from(value.to_string())
    }
}

impl RenderOnce for Count {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let Some(tone) = self.on_icon else {
            return div()
                .flex_none()
                .type_2xs()
                .text_color(t.fg_quaternary)
                .child(SharedString::from(self.value.to_string()))
                .into_any_element();
        };
        let (fill, ink): (Hsla, Hsla) = match tone {
            CountTone::Neutral => (t.bg_quaternary, t.fg_primary),
            CountTone::Unread => (t.fg_info, t.fg_emphasis),
            CountTone::Attention => (t.fg_warning, t.fg_emphasis),
        };
        let capsule: AnyElement = div()
            .flex_none()
            .flex()
            .items_center()
            .justify_center()
            .h(px(16.))
            .min_w(px(16.))
            .px(px(4.))
            .rounded_full()
            .bg(fill)
            .text_color(ink)
            .type_3xs()
            .medium()
            .tabular()
            .child(capped(self.value))
            .into_any_element();
        capsule
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capsule_counts_cap_at_99() {
        assert_eq!(capped(0), "0");
        assert_eq!(capped(99), "99");
        assert_eq!(capped(100), "99+");
    }

    #[test]
    fn muted_neutral_is_quieter() {
        let t = Tokens::dark();
        let (loud_fill, _) = BadgeTone::Neutral.colors(&t, false);
        let (quiet_fill, _) = BadgeTone::Neutral.colors(&t, true);
        assert!(quiet_fill.a < loud_fill.a);
    }
}
