//! An extension's panel in the place of the transcript (`docs/design/chat.md`,
//! "Extension panel"). An agent can write its texts: they stay inside the
//! frame of the list, as plain text, and fleet's own words stay outside it.

use std::collections::HashMap;

use fleet_protocol::request::{ExtensionAction, RunExtension};
use fleet_protocol::response::{ExtensionOutcome, PanelDirection, PanelElement, PanelNode};

use super::*;
use crate::bridge::ConnState;
use crate::theme::radius;
use crate::ui::{Tab, TabBar};
use crate::views::settings::on_state;

impl SessionView {
    /// Chat and the tabs of the panel. None for a session without a panel.
    pub(super) fn panel_tabs(&self, cx: &App) -> Option<AnyElement> {
        let panel = &self.state.read(cx).panel;
        let strip = panel.last.as_ref().or(panel.loading_strip.as_ref())?;
        let ExtensionOutcome::Panel { tabs, tab, .. } = strip else {
            return None;
        };
        let selected = panel.tab.as_ref().unwrap_or(tab);
        let chat = Tab::new("chat", "Chat")
            .selected(!panel.open)
            .on_click(on_state(&self.state, AppState::show_chat));
        let tabs = tabs.iter().enumerate().map(|(ix, tab)| {
            let id = tab.id.clone();
            Tab::new(("panel", ix), tab.title.clone())
                .selected(panel.open && selected == &id)
                .on_click(on_state(&self.state, move |state, cx| {
                    state.show_panel(Some(id.clone()), cx);
                }))
        });
        Some(TabBar::new().tab(chat).tabs(tabs).into_any_element())
    }

    /// The panel, while its tab is selected.
    pub(super) fn panel(
        &mut self,
        session: SessionId,
        window: &Window,
        cx: &mut Context<'_, Self>,
    ) -> Option<AnyElement> {
        let t = *cx.global::<Theme>();
        let panel = &self.state.read(cx).panel;
        if !panel.open {
            return None;
        }
        let failed = panel.failed;
        let nodes = match &panel.last {
            Some(ExtensionOutcome::Panel {
                tab,
                nodes,
                version,
                ..
            }) if panel.tab.as_ref().is_none_or(|wanted| wanted == tab) => {
                let offline = !matches!(self.state.read(cx).conn, ConnState::Connected(_));
                let reason = if offline {
                    Some("Fleet is offline.")
                } else {
                    panel.busy().then_some("Wait for the list to update.")
                };
                Some(tree(nodes, |label, handle| {
                    let action = ExtensionAction::Press {
                        extension: "checklist".into(),
                        tab: tab.clone(),
                        handle,
                        version: version.clone(),
                    };
                    Button::new(("panel-button", handle as usize), SharedString::from(label))
                        .size(ButtonSize::Compact)
                        .disabled(reason.is_some())
                        .tooltip(reason)
                        .on_click(on_state(&self.state, move |state, cx| {
                            let press = RunExtension {
                                session: Some(session),
                                action: action.clone(),
                            };
                            state.press_panel(press, cx);
                        }))
                }))
            }
            _ => None,
        };
        if nodes.is_some() || failed {
            self.loading_since = None;
        }
        let notice = failed.then(|| {
            let mut notice = self.panel_error();
            if nodes.is_some() {
                notice = notice.body("It may be out of date.");
            }
            Self::column(div().pt(px(space::ITEM)).child(notice))
        });
        let body = match nodes {
            Some(nodes) if !nodes.is_empty() => div()
                .id(("ext-panel", hash_of(&session)))
                .size_full()
                .overflow_y_scroll()
                .py(px(space::ITEM))
                .child(Self::column(
                    div()
                        .p(px(space::GROUP))
                        .rounded(px(radius::LG))
                        .hairline(hairline(window))
                        .border_color(t.line_base)
                        .flex()
                        .flex_col()
                        .gap(px(space::INLINE))
                        .type_s()
                        .text_color(t.fg_primary)
                        .children(nodes),
                ))
                .into_any_element(),
            Some(_) => EmptyState::new(IconName::ListChecks, "No items yet")
                .description("An agent can add items to this list.")
                .into_any_element(),
            None if failed => div().into_any_element(),
            None => self.loading(cx),
        };
        Some(
            div()
                .flex_1()
                .min_h_0()
                .w_full()
                .flex()
                .flex_col()
                .children(notice)
                .child(div().flex_1().min_h_0().w_full().child(body))
                .into_any_element(),
        )
    }

    pub(super) fn panel_error(&self) -> Notice {
        Notice::new(NoticeIntent::Destructive, "Fleet could not read the list.").trailing(
            Button::new("retry-panel", "Try again")
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::Secondary)
                .on_click(on_state(&self.state, AppState::read_panel)),
        )
    }
}

/// The elements of a panel. The daemon checked the tree: a parent comes before
/// its children, so the last node goes first.
fn tree(nodes: &[PanelNode], button: impl Fn(&str, u32) -> Button) -> Vec<AnyElement> {
    let mut inner = HashMap::<Option<u32>, Vec<AnyElement>>::new();
    for node in nodes.iter().rev() {
        let mut children = inner.remove(&Some(node.id)).unwrap_or_default();
        children.reverse();
        let element = div().min_w_0();
        let element = match &node.element {
            PanelElement::Text(text) => element.child(SharedString::from(text)),
            PanelElement::Button { label, handle } => {
                element.flex_shrink_0().child(button(label, *handle))
            }
            // So a list without items has nothing to draw.
            _ if children.is_empty() => continue,
            PanelElement::Box(PanelDirection::Row) => {
                element.flex().gap(px(space::INLINE)).children(children)
            }
            _ => element
                .flex()
                .flex_col()
                .gap(px(space::INLINE))
                .children(children),
        };
        let siblings = inner.entry(node.parent).or_default();
        siblings.push(element.into_any_element());
    }
    let mut roots = inner.remove(&None).unwrap_or_default();
    roots.reverse();
    roots
}
