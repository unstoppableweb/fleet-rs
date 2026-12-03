//! `ProgressBar`: how far a piece of work made of steps has got.
//!
//! Canopy's determinate bar: 6px, fully rounded, a `bg_muted` track and an
//! accent fill (ordinary progress). It shows a share, not a state; the words
//! ("Importing 3 of 12") are the caller's, next to it. Indeterminate work has
//! no bar in fleet yet: a spinner inside the control that runs it
//! ([`feedback`](../../../docs/design/feedback.md)).

use gpui::{
    App, IntoElement, ParentElement as _, RenderOnce, Styled as _, Window, div, px, relative,
};

use crate::theme::Theme;

/// Height of the bar.
pub const PROGRESS_HEIGHT: f32 = 6.0;

/// A determinate progress bar.
#[derive(IntoElement)]
pub struct ProgressBar {
    done: usize,
    total: usize,
}

impl ProgressBar {
    /// `done` of `total` steps settled. A total of zero is an empty bar.
    #[must_use]
    pub const fn new(done: usize, total: usize) -> Self {
        Self { done, total }
    }

    /// The filled share, 0 to 1.
    #[must_use]
    pub fn fraction(&self) -> f32 {
        if self.total == 0 {
            return 0.0;
        }
        #[expect(clippy::cast_precision_loss, reason = "a share for drawing")]
        let share = self.done.min(self.total) as f32 / self.total as f32;
        share
    }
}

impl RenderOnce for ProgressBar {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        div()
            .w_full()
            .h(px(PROGRESS_HEIGHT))
            .rounded_full()
            .overflow_hidden()
            .bg(t.bg_muted)
            .child(
                div()
                    .h_full()
                    .w(relative(self.fraction()))
                    .rounded_full()
                    .bg(t.bg_accent),
            )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_share_is_clamped_and_total_zero_is_empty() {
        assert!((ProgressBar::new(3, 12).fraction() - 0.25).abs() < f32::EPSILON);
        assert!((ProgressBar::new(20, 12).fraction() - 1.0).abs() < f32::EPSILON);
        assert!(ProgressBar::new(0, 0).fraction().abs() < f32::EPSILON);
    }
}
