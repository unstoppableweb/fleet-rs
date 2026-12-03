//! The app's toast stack, in the top-right corner of the page area under the
//! tab bar, over whatever page is open. Nothing renders while no card shows.

use gpui::{App, Entity, IntoElement, ParentElement as _, Styled as _, div, px};

use crate::model::ToastTone;
use crate::state::AppState;
use crate::ui::{NoticeIntent, TAB_BAR_HEIGHT, TOAST_GAP, ToastCard, ToastStack};

/// The stack, placed; `None` while no card shows.
pub(super) fn toast_stack(state: &Entity<AppState>, cx: &App) -> Option<impl IntoElement + use<>> {
    let toasts = &state.read(cx).toasts;
    if toasts.is_empty() {
        return None;
    }
    let hover = state.clone();
    let mut stack = ToastStack::new().on_hover(move |hovered, _, cx| {
        hover.update(cx, |s, _| s.hover_toasts(*hovered));
    });
    for toast in toasts.cards().rev() {
        let intent = match toast.tone {
            ToastTone::Neutral => NoticeIntent::Neutral,
            ToastTone::Attention => NoticeIntent::Attention,
            ToastTone::Positive => NoticeIntent::Positive,
        };
        let id = toast.id;
        let close = state.clone();
        let mut card = ToastCard::new(("toast-close", id), intent, toast.title.clone())
            .on_close(move |_, _, cx| close.update(cx, |s, cx| s.dismiss_toast(id, cx)));
        if let Some(message) = &toast.message {
            card = card.message(message.clone());
        }
        stack = stack.card(card);
    }
    Some(
        div()
            .absolute()
            .top(px(TAB_BAR_HEIGHT + TOAST_GAP))
            .right(px(TOAST_GAP * 2.))
            .child(stack),
    )
}
