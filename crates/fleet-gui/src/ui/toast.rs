//! `ToastStack`: outcomes to see once, then lose, in the top-right corner of
//! the page area (`docs/design/feedback.md`, "`ToastStack`").
//!
//! The stack owns the cards' surface and order; a host passes the cards and
//! places the stack. Each card is a notice's anatomy on the raised floating
//! surface: the leading glyph's ink carries the intent (never the box or the
//! copy), the title stacks over the message, and a close button sits in the
//! corner. The clock is the host's (`state/toasts.rs`).

use gpui::{
    App, ClickEvent, ElementId, InteractiveElement as _, IntoElement, ParentElement as _,
    RenderOnce, SharedString, StatefulInteractiveElement as _, Styled as _, Window, div, px,
};
use smallvec::SmallVec;

use super::button::{Button, ButtonVariant};
use super::icon::{Icon, IconName};
use super::notice::NoticeIntent;
use crate::theme::{Hairline as _, TextStyle as _, Theme, hairline, radius};

/// The stack's width: a macOS notification banner's (Canopy's
/// `IN_APP_NOTIFICATION_WIDTH_PX`).
pub const TOAST_WIDTH: f32 = 344.;
/// The gap between cards, and from the stack to the page area's edges.
pub const TOAST_GAP: f32 = 8.;
/// The inset from a card's edge to its copy.
const CARD_INSET: f32 = 16.;
/// The close button's inset from the card's corner.
const CLOSE_INSET: f32 = 10.;

type OnClose = Box<dyn Fn(&ClickEvent, &mut Window, &mut App) + 'static>;
type OnHover = Box<dyn Fn(&bool, &mut Window, &mut App) + 'static>;

/// One card of a [`ToastStack`].
pub struct ToastCard {
    id: ElementId,
    intent: NoticeIntent,
    title: SharedString,
    message: Option<SharedString>,
    on_close: Option<OnClose>,
}

impl ToastCard {
    /// A card that says `title`; `id` names its close button.
    #[must_use]
    pub fn new(
        id: impl Into<ElementId>,
        intent: NoticeIntent,
        title: impl Into<SharedString>,
    ) -> Self {
        Self {
            id: id.into(),
            intent,
            title: title.into(),
            message: None,
            on_close: None,
        }
    }

    /// The line under the title.
    #[must_use]
    pub fn message(mut self, message: impl Into<SharedString>) -> Self {
        self.message = Some(message.into());
        self
    }

    /// What the close button does.
    #[must_use]
    pub fn on_close(mut self, f: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static) -> Self {
        self.on_close = Some(Box::new(f));
        self
    }
}

/// The toast stack: newest on top.
#[derive(IntoElement)]
pub struct ToastStack {
    cards: SmallVec<[ToastCard; 3]>,
    on_hover: Option<OnHover>,
}

impl ToastStack {
    /// An empty stack.
    #[must_use]
    pub fn new() -> Self {
        Self {
            cards: SmallVec::new(),
            on_hover: None,
        }
    }

    /// Adds a card under the ones already added (pass the newest first).
    #[must_use]
    pub fn card(mut self, card: ToastCard) -> Self {
        self.cards.push(card);
        self
    }

    /// Called when the pointer enters or leaves the stack (the host holds the
    /// clock meanwhile).
    #[must_use]
    pub fn on_hover(mut self, f: impl Fn(&bool, &mut Window, &mut App) + 'static) -> Self {
        self.on_hover = Some(Box::new(f));
        self
    }
}

impl Default for ToastStack {
    fn default() -> Self {
        Self::new()
    }
}

impl RenderOnce for ToastStack {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let mut stack = div()
            .id("toast-stack")
            .debug_selector(|| "toast-stack".into())
            .w(px(TOAST_WIDTH))
            .flex()
            .flex_col()
            .gap(px(TOAST_GAP))
            // Nothing behind the stack reacts to the pointer. On the stack,
            // not on each card: a card that occludes hides the pointer from
            // the stack's own hover, and the clock would never hold.
            .occlude();
        if let Some(on_hover) = self.on_hover {
            stack = stack.on_hover(on_hover);
        }
        stack.children(self.cards.into_iter().map(|card| {
            let (icon, ink) = card.intent.glyph(&t);
            let close = card.on_close.map(|on_close| {
                div()
                    .absolute()
                    .top(px(CLOSE_INSET))
                    .right(px(CLOSE_INSET))
                    .child(
                        Button::icon_only(card.id, IconName::X)
                            .variant(ButtonVariant::GhostQuiet)
                            .tooltip(Some("Dismiss"))
                            .on_click(on_close),
                    )
            });
            div()
                .relative()
                .w_full()
                .flex()
                .flex_row()
                .items_start()
                .gap(px(8.))
                .p(px(CARD_INSET))
                // Room for the close button beside the copy.
                .pr(px(CARD_INSET + 28.))
                .rounded(px(radius::LG))
                .hairline(hw)
                .border_color(t.line_secondary)
                .bg(t.bg_secondary)
                .shadow_lg()
                .type_xs()
                .child(
                    // The glyph centres on the title's line.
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
                        .flex_col()
                        .gap(px(2.))
                        .child(div().medium().text_color(t.fg_primary).child(card.title))
                        .children(card.message.map(|message| {
                            div()
                                .min_w_0()
                                .text_color(t.fg_tertiary)
                                .line_clamp(3)
                                .child(message)
                        })),
                )
                .children(close)
        }))
    }
}
