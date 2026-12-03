//! `HarnessMark`: which harness runs a session, as a 14px mark.
//!
//! The Claude and `OpenAI` logos for the two harnesses that have one (Claude
//! Code, Codex) and the Antigravity logo for the `antigravity` ACP agent; for
//! everything else (another ACP agent, the fake harness) a monogram: the
//! first letter of its name in a small outlined square. fleet never draws a
//! logo it does not have. Tinted with a foreground role like any
//! icon (no brand colour: the accent and state hues carry meaning), muted once
//! the session has ended. Replaces the neutral harness `Badge` in sidebar rows
//! and tabs; the name is a tooltip and the accessible label.

use fleet_core::model::{HarnessKind, HarnessRef};
use gpui::{
    App, ElementId, InteractiveElement as _, IntoElement, ParentElement as _, RenderOnce, Role,
    SharedString, StatefulInteractiveElement as _, Styled as _, Window, div, px,
};

use super::icon::{Icon, IconName, IconSize};
use super::tooltip::Tooltip;
use crate::model::ANTIGRAVITY;
use crate::theme::{Hairline as _, TextStyle as _, Theme, hairline, radius};

/// The box every mark sits in, so titles line up whatever the mark.
const MARK_SIZE: f32 = 14.0;

/// What a harness draws.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mark {
    /// The Claude logo (Claude Code).
    Claude,
    /// The `OpenAI` logo (Codex).
    OpenAi,
    /// The Antigravity logo (the `antigravity` ACP agent).
    Antigravity,
    /// No logo: the first letter of the agent's name, upper-cased.
    Letter(char),
}

impl Mark {
    /// The mark of `harness`: its family's logo when it has one, else the
    /// first letter of the agent name (or of the family's name for an ACP
    /// harness with no agent configured, and for the fake harness).
    #[must_use]
    fn of(harness: &HarnessRef) -> Self {
        match harness.kind {
            HarnessKind::Claude => Self::Claude,
            HarnessKind::Codex => Self::OpenAi,
            HarnessKind::Acp if harness.agent.as_deref() == Some(ANTIGRAVITY) => Self::Antigravity,
            HarnessKind::Acp | HarnessKind::Fake => {
                let family = if harness.kind == HarnessKind::Acp {
                    'A'
                } else {
                    'F'
                };
                let letter = harness
                    .agent
                    .as_deref()
                    .and_then(|agent| agent.chars().find(|c| c.is_alphanumeric()))
                    .and_then(|c| c.to_uppercase().next());
                Self::Letter(letter.unwrap_or(family))
            }
        }
    }

    /// The icon of a logo mark.
    const fn icon(self) -> Option<IconName> {
        match self {
            Self::Claude => Some(IconName::ClaudeMark),
            Self::OpenAi => Some(IconName::OpenAiMark),
            Self::Antigravity => Some(IconName::AntigravityMark),
            Self::Letter(_) => None,
        }
    }
}

/// The harness's name for people: the configured agent, else the family.
/// Static for the harnesses that have a logo, so a row allocates nothing.
#[must_use]
fn harness_name(harness: &HarnessRef) -> SharedString {
    match (&harness.agent, harness.kind) {
        // The preset's display name; its id is lower-case.
        (Some(agent), HarnessKind::Acp) if agent == ANTIGRAVITY => {
            SharedString::new_static("Antigravity")
        }
        (Some(agent), _) => SharedString::from(agent.as_str()),
        (None, HarnessKind::Claude) => SharedString::new_static("Claude"),
        (None, HarnessKind::Codex) => SharedString::new_static("Codex"),
        (None, HarnessKind::Acp) => SharedString::new_static("ACP"),
        (None, HarnessKind::Fake) => SharedString::new_static("Fake"),
    }
}

/// A harness mark.
#[derive(IntoElement)]
pub struct HarnessMark {
    mark: Mark,
    name: SharedString,
    ended: bool,
    labelled: Option<ElementId>,
}

impl HarnessMark {
    /// Crate-visible access to the people-facing name used by this mark.
    #[must_use]
    pub(crate) fn harness_name(harness: &HarnessRef) -> SharedString {
        harness_name(harness)
    }

    /// The mark of `harness`.
    #[must_use]
    pub fn new(harness: &HarnessRef) -> Self {
        Self {
            mark: Mark::of(harness),
            name: harness_name(harness),
            ended: false,
            labelled: None,
        }
    }

    /// Quieter ink, for a session that has ended.
    #[must_use]
    pub const fn ended(mut self, ended: bool) -> Self {
        self.ended = ended;
        self
    }

    /// Gives the mark its name as a tooltip and the accessible label. Use it
    /// where no text beside the mark says the harness (a sidebar row, a tab);
    /// `id` must be unique in the frame.
    #[must_use]
    pub fn labelled(mut self, id: impl Into<ElementId>) -> Self {
        self.labelled = Some(id.into());
        self
    }
}

impl RenderOnce for HarnessMark {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let ink = if self.ended {
            t.fg_quaternary
        } else {
            t.fg_tertiary
        };
        let boxed = div()
            .flex_none()
            .flex()
            .items_center()
            .justify_center()
            .size(px(MARK_SIZE));
        let glyph = match (self.mark.icon(), self.mark) {
            (Some(icon), _) => boxed.child(Icon::new(icon).size(IconSize::Sm).color(ink)),
            (None, Mark::Letter(letter)) => boxed.child(
                div()
                    .size_full()
                    .flex()
                    .items_center()
                    .justify_center()
                    .rounded(px(radius::SM))
                    .hairline(hairline(window))
                    .border_color(ink)
                    .type_3xs()
                    .medium()
                    .text_color(ink)
                    .child(SharedString::from(letter.to_string())),
            ),
            (None, _) => boxed,
        };
        match self.labelled {
            None => glyph.into_any_element(),
            Some(id) => {
                let name = self.name;
                let tip = name.clone();
                glyph
                    .id(id)
                    .role(Role::Image)
                    .aria_label(name)
                    .tooltip(move |window, cx| Tooltip::text(tip.clone())(window, cx))
                    .into_any_element()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn acp(agent: Option<&str>) -> HarnessRef {
        HarnessRef {
            kind: HarnessKind::Acp,
            agent: agent.map(Into::into),
        }
    }

    #[test]
    fn the_two_logo_harnesses_get_their_logos() {
        assert_eq!(
            Mark::of(&HarnessRef::new(HarnessKind::Claude)),
            Mark::Claude
        );
        assert_eq!(Mark::of(&HarnessRef::new(HarnessKind::Codex)), Mark::OpenAi);
        assert_eq!(Mark::Claude.icon(), Some(IconName::ClaudeMark));
        assert_eq!(Mark::OpenAi.icon(), Some(IconName::OpenAiMark));
    }

    #[test]
    fn everything_else_gets_the_first_letter_of_its_name() {
        assert_eq!(Mark::of(&acp(Some("gemini"))), Mark::Letter('G'));
        assert_eq!(Mark::of(&acp(Some("goose-cli"))), Mark::Letter('G'));
        assert_eq!(Mark::of(&acp(Some("_opencode"))), Mark::Letter('O'));
        assert_eq!(Mark::of(&acp(Some("élan"))), Mark::Letter('É'));
        // No agent name to take a letter from: the family's.
        assert_eq!(Mark::of(&acp(None)), Mark::Letter('A'));
        assert_eq!(Mark::of(&acp(Some("--"))), Mark::Letter('A'));
        assert_eq!(
            Mark::of(&HarnessRef::new(HarnessKind::Fake)),
            Mark::Letter('F')
        );
        assert!(Mark::Letter('G').icon().is_none());
    }

    #[test]
    fn the_name_is_the_agent_else_the_family() {
        assert_eq!(harness_name(&acp(Some("gemini"))), "gemini");
        assert_eq!(harness_name(&acp(None)), "ACP");
        assert_eq!(
            harness_name(&HarnessRef::new(HarnessKind::Claude)),
            "Claude"
        );
        assert_eq!(harness_name(&HarnessRef::new(HarnessKind::Codex)), "Codex");
        assert_eq!(harness_name(&HarnessRef::new(HarnessKind::Fake)), "Fake");
    }
}
