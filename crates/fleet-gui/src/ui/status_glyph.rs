//! `StatusGlyph`: where a piece of work stands, one glyph and one ink per state.
//!
//! Canopy's nine states plus one fleet addition (`Idle`). Each domain maps its
//! raw states onto these with a function ([`GlyphState::for_session`] for sessions);
//! no call site picks a glyph or colour. None uses the accent.

use gpui::{
    App, ElementId, Hsla, InteractiveElement as _, IntoElement, ParentElement as _, RenderOnce,
    Role, SharedString, StatefulInteractiveElement as _, Styled as _, Window, div, px,
};

use super::icon::{Icon, IconName, IconSize};
use super::tooltip::Tooltip;
use crate::model::{BackgroundWork, Model, SessionRow, StateKind};
use crate::theme::{Theme, Tokens};

/// The states a glyph can show.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GlyphState {
    /// Blocked on a decision from the user (orange question).
    NeedsYou,
    /// A turn is running (a green dot: still, so a screen of running sessions
    /// schedules no frames).
    Running,
    /// Not started yet (dashed circle).
    Queued,
    /// Finished work the user has not seen (blue dot).
    Ready,
    /// Finished and seen (green check).
    Done,
    /// Merged (purple merge).
    Merged,
    /// Failed (red x).
    Failed,
    /// Released, resumable (pause).
    Paused,
    /// Ended by request (stop, so it never reads as done).
    Cancelled,
    /// Fleet addition: live and waiting for the next prompt. A quiet dot, so a
    /// list of thousands of idle sessions does not shout.
    Idle,
    /// Fleet addition: live and idle, but its agent has background tasks or
    /// direct delegates still working.
    /// A still clock, so it is not mistaken for plain `Idle` nor for a turn
    /// that runs.
    Waiting,
    /// Fleet addition: the "Idle Agents" row holds a failed session, or a
    /// session is idle because its last turn failed or stopped at a limit. The
    /// quiet idle dot in the failed red, still, so a failure folded out of sight is not lost.
    IdleFailed,
}

impl GlyphState {
    /// A session's state, with model-owned work taking precedence over idle
    /// and failed-turn markers. A delegate needing input outranks running.
    #[must_use]
    pub fn for_session(model: &Model, row: &SessionRow) -> Self {
        if row.needs_you() || model.background_work(row).needs > 0 {
            Self::NeedsYou
        } else if model.is_waiting(row) {
            Self::for_background(model.background_work(row))
        } else if row.is_idle_after_failure() {
            Self::IdleFailed
        } else {
            Self::from(row.kind())
        }
    }

    /// The work drawer's state, also used by an idle session's glyph.
    #[must_use]
    pub const fn for_background(work: BackgroundWork) -> Self {
        if work.needs > 0 {
            Self::NeedsYou
        } else if work.total() > 0 {
            Self::Waiting
        } else {
            Self::Idle
        }
    }
}

impl From<StateKind> for GlyphState {
    fn from(kind: StateKind) -> Self {
        match kind {
            StateKind::Starting => Self::Queued,
            StateKind::Idle => Self::Idle,
            StateKind::Running => Self::Running,
            StateKind::AwaitingApproval => Self::NeedsYou,
            StateKind::Parked => Self::Paused,
            StateKind::Stopped => Self::Cancelled,
            StateKind::Failed => Self::Failed,
        }
    }
}

/// What a state draws.
enum Shape {
    Dot,
    Icon(IconName),
}

impl GlyphState {
    const fn shape(self) -> Shape {
        match self {
            Self::NeedsYou => Shape::Icon(IconName::CircleHelp),
            Self::Queued => Shape::Icon(IconName::CircleDashed),
            Self::Running | Self::Ready | Self::Idle | Self::Waiting | Self::IdleFailed => {
                Shape::Dot
            }
            Self::Done => Shape::Icon(IconName::CircleCheck),
            Self::Merged => Shape::Icon(IconName::GitMerge),
            Self::Failed => Shape::Icon(IconName::CircleX),
            Self::Paused => Shape::Icon(IconName::CirclePause),
            Self::Cancelled => Shape::Icon(IconName::CircleStop),
        }
    }

    /// The ink: failed is destructive, done is success, merged is special,
    /// ready is info, needs-you is warning, running is the strong success
    /// green (the one saturated dot, so it parts from the quiet idle one),
    /// waiting on background work is a purple dot, the rest are neutral.
    #[must_use]
    pub const fn ink(self, t: &Tokens) -> Hsla {
        match self {
            Self::NeedsYou => t.fg_warning,
            Self::Running | Self::Done => t.fg_success_strong,
            Self::Paused => t.fg_secondary,
            Self::Waiting => t.fg_special,
            Self::Queued | Self::Cancelled => t.fg_tertiary,
            Self::Ready => t.fg_info,
            Self::Merged => t.fg_special_strong,
            Self::Failed | Self::IdleFailed => t.fg_destructive_strong,
            Self::Idle => t.fg_quaternary,
        }
    }

    /// The state's name, for a tooltip or when no text sits beside the glyph.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::NeedsYou => "Needs you",
            Self::Running => "Running",
            Self::Queued => "Queued",
            Self::Ready => "Ready to review",
            Self::Done => "Done",
            Self::Merged => "Merged",
            Self::Failed => "Failed",
            Self::Paused => "Paused",
            Self::Cancelled => "Cancelled",
            Self::Idle => "Idle",
            Self::Waiting => "Waiting",
            Self::IdleFailed => "Includes failed",
        }
    }
}

/// The glyph box. Pair it with the state's name in text, or a tooltip.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GlyphSize {
    /// 12px: dense strips.
    Dense,
    /// 14px: rows and tabs.
    #[default]
    Row,
    /// 20px: the regular tier (a page header).
    Regular,
}

impl GlyphSize {
    const fn px(self) -> f32 {
        match self {
            Self::Dense => 12.0,
            Self::Row => 14.0,
            Self::Regular => 20.0,
        }
    }

    const fn icon(self) -> IconSize {
        match self {
            Self::Dense => IconSize::Xs,
            Self::Row => IconSize::Sm,
            Self::Regular => IconSize::Xl,
        }
    }

    const fn dot(self) -> f32 {
        match self {
            Self::Dense | Self::Row => 6.0,
            Self::Regular => 8.0,
        }
    }
}

/// A status glyph.
#[derive(IntoElement)]
pub struct StatusGlyph {
    state: GlyphState,
    size: GlyphSize,
    labelled: Option<ElementId>,
    name: Option<SharedString>,
}

impl StatusGlyph {
    /// A 14px glyph for `state`.
    #[must_use]
    pub fn new(state: impl Into<GlyphState>) -> Self {
        Self {
            state: state.into(),
            size: GlyphSize::Row,
            labelled: None,
            name: None,
        }
    }

    /// Sets the box size.
    #[must_use]
    pub const fn size(mut self, size: GlyphSize) -> Self {
        self.size = size;
        self
    }

    /// Gives the glyph its name for people who cannot tell the colors apart: a
    /// tooltip and the accessible label, both the state's
    /// [`label`](GlyphState::label). Use it where no text beside the glyph
    /// says the state (a sidebar row, a tab); `id` must be unique in the frame.
    #[must_use]
    pub fn labelled(mut self, id: impl Into<ElementId>) -> Self {
        self.labelled = Some(id.into());
        self
    }

    /// [`labelled`](Self::labelled) with `name` in place of the state's label,
    /// for a glyph whose meaning has a count in it ("Includes 2 failed").
    #[must_use]
    pub fn labelled_as(mut self, id: impl Into<ElementId>, name: impl Into<SharedString>) -> Self {
        self.labelled = Some(id.into());
        self.name = Some(name.into());
        self
    }
}

impl RenderOnce for StatusGlyph {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let ink = self.state.ink(cx.global::<Theme>());
        let boxed = div()
            .flex_none()
            .flex()
            .items_center()
            .justify_center()
            .size(px(self.size.px()));
        let glyph = match self.state.shape() {
            Shape::Dot => {
                let d = self.size.dot();
                boxed.child(div().size(px(d)).rounded_full().bg(ink))
            }
            Shape::Icon(name) => boxed.child(Icon::new(name).size(self.size.icon()).color(ink)),
        };
        match self.labelled {
            None => glyph.into_any_element(),
            Some(id) => {
                let name = self
                    .name
                    .unwrap_or_else(|| SharedString::new_static(self.state.label()));
                let tip = name.clone();
                glyph
                    .id(id)
                    .role(Role::Image)
                    .aria_label(name)
                    .tooltip(Tooltip::text(tip))
                    .into_any_element()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn running_is_a_saturated_dot_apart_from_idle() {
        for t in [Tokens::dark(), Tokens::light()] {
            assert!(matches!(GlyphState::Running.shape(), Shape::Dot));
            assert!(matches!(GlyphState::Idle.shape(), Shape::Dot));
            let (running, idle) = (GlyphState::Running.ink(&t), GlyphState::Idle.ink(&t));
            assert_ne!(running, idle);
            assert!(running.s > 0.3, "running is saturated: {running:?}");
            assert!(idle.s < 0.05, "idle stays neutral: {idle:?}");
            // Not the ink of another state's dot.
            assert_ne!(running, GlyphState::Ready.ink(&t));
        }
    }

    #[test]
    fn a_group_with_a_failure_is_the_idle_dot_in_the_failed_ink() {
        for t in [Tokens::dark(), Tokens::light()] {
            assert!(matches!(GlyphState::IdleFailed.shape(), Shape::Dot));
            assert_eq!(GlyphState::IdleFailed.ink(&t), GlyphState::Failed.ink(&t));
            assert_ne!(GlyphState::IdleFailed.ink(&t), GlyphState::Idle.ink(&t));
        }
    }

    #[test]
    fn no_state_uses_the_accent() {
        let t = Tokens::dark();
        for state in [
            GlyphState::NeedsYou,
            GlyphState::Running,
            GlyphState::Queued,
            GlyphState::Ready,
            GlyphState::Done,
            GlyphState::Merged,
            GlyphState::Failed,
            GlyphState::Paused,
            GlyphState::Cancelled,
            GlyphState::Idle,
            GlyphState::Waiting,
            GlyphState::IdleFailed,
        ] {
            assert_ne!(state.ink(&t), t.fg_accent, "{state:?}");
        }
    }
}
