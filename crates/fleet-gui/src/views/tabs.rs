//! The tab bar of a worktree: its top-level sessions, one tab each.
//!
//! Structure: a [`TabBar`] with two parts. The first is the scrollable run of
//! [`Tab`]s (one per non-hidden top-level session of the worktree, in tab order:
//! status glyph, harness mark, title; the active one has a close button and every
//! one a context menu). The second is the pinned "+" button, which asks the
//! workspace for the new-session picker. The active tab is the top-level ancestor of the selected
//! session, so selecting a subagent in the sidebar keeps its owner's tab lit.
//! Tabs are plain elements built from the model each render (no entity per
//! tab); clicking one selects the session in the shared model, which also
//! moves the sidebar selection.

use fleet_core::WorktreeId;
use gpui::{ClickEvent, Context, Entity, MouseDownEvent};

use crate::model::Model;
use crate::state::{AppState, OverlayRequest};
use crate::ui::{
    Button, ButtonVariant, GlyphState, HarnessMark, IconName, StatusGlyph, Tab, TabBar,
};
use crate::views::Detail;

/// Builds the tab bar for `worktree`.
pub fn tab_bar(
    model: &Model,
    worktree: WorktreeId,
    state: &Entity<AppState>,
    cx: &Context<'_, Detail>,
) -> TabBar {
    let active = model.active_tab();
    let tabs = model.tabs(worktree).enumerate().map(|(ix, s)| {
        let id = s.id;
        let menu_state = state.clone();
        let close_state = state.clone();
        Tab::new(("tab", ix), s.title.to_string())
            .selected(active == Some(id))
            .leading(
                StatusGlyph::new(GlyphState::for_session(model, s)).labelled(("tab-state", ix)),
            )
            .mark(
                HarnessMark::new(&s.harness)
                    .ended(s.kind().is_ended())
                    .labelled(("tab-harness", ix)),
            )
            .on_click(cx.listener(move |this, _: &ClickEvent, _, cx| {
                this.select_tab(id, cx);
            }))
            .on_menu(move |ev: &MouseDownEvent, _, cx| {
                let at = ev.position;
                menu_state.update(cx, |s, cx| {
                    s.overlay = Some(OverlayRequest::TabMenu { session: id, at });
                    cx.notify();
                });
            })
            .on_close(move |_: &ClickEvent, _, cx| {
                close_state.update(cx, |s, cx| s.close_tab(id, cx));
            })
    });
    let new_state = state.clone();
    let disabled = state.read(cx).session_disabled_reason(worktree);
    TabBar::new().tabs(tabs).trailing(
        Button::icon_only("new-tab", IconName::Plus)
            .variant(ButtonVariant::Ghost)
            .disabled(disabled.is_some())
            .tooltip(
                disabled
                    .map(str::to_owned)
                    .or_else(|| Some("New session".to_owned())),
            )
            .on_click(move |_: &ClickEvent, _, cx| {
                new_state.update(cx, |s, cx| {
                    s.request_session_in(worktree, cx);
                });
            }),
    )
}
