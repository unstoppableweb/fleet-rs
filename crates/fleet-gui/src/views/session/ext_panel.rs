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
        let (tabs, shown) = match &panel.last {
            Some(ExtensionOutcome::Panel { tabs, tab, .. }) => (
                tabs.iter()
                    .map(|tab| (Some(tab.id.clone()), tab.title.clone()))
                    .collect(),
                Some(tab),
            ),
            // The person may have a list there: say that it cannot be read.
            _ if panel.failed => (vec![(None, "Checklist".to_owned())], None),
            _ => return None,
        };
        let selected = panel.open.then(|| panel.tab.as_ref().or(shown));
        let chat = Tab::new("chat", "Chat")
            .selected(!panel.open)
            .on_click(on_state(&self.state, AppState::show_chat));
        let tabs = tabs.into_iter().enumerate().map(|(ix, (id, title))| {
            Tab::new(("panel", ix), title)
                .selected(selected == Some(id.as_ref()))
                .on_click(on_state(&self.state, move |state, cx| {
                    state.show_panel(id.clone(), cx);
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
            let mut notice =
                Notice::new(NoticeIntent::Destructive, "Fleet could not read the list.").trailing(
                    Button::new("retry-panel", "Try again")
                        .size(ButtonSize::Compact)
                        .variant(ButtonVariant::Secondary)
                        .on_click(on_state(&self.state, AppState::read_panel)),
                );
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
