//! An extension's panel in the place of the transcript (`docs/design/chat.md`,
//! "Extension panel"). An agent can write its texts: they stay inside the
//! frame of the list, as plain text, and fleet's own words stay outside it.

use std::collections::HashMap;

use fleet_protocol::request::{ExtensionAction, RunExtension};
use fleet_protocol::response::{ExtensionOutcome, PanelDirection, PanelElement, PanelNode};

use gpui::{Div, KeyDownEvent};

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

    /// Steps between Chat and the panel, and gives the keyboard to the one shown.
    // shortcut: an extension's second tab needs the mouse, when one has two.
    pub(super) fn step_tab<A>(&mut self, _: &A, window: &mut Window, cx: &mut Context<'_, Self>) {
        if self.panel_tabs(cx).is_none() {
            return cx.propagate();
        }
        self.state.update(cx, |state, cx| {
            if state.panel.open {
                state.show_chat(cx);
            } else {
                state.show_panel(state.panel.tab.clone(), cx);
            }
        });
        window.focus(&self.transcript_focus, cx);
    }

    /// A key while the list or one of its buttons has the keyboard.
    fn panel_key(&mut self, key: &KeyDownEvent, window: &mut Window, cx: &mut Context<'_, Self>) {
        match key.keystroke.key.as_str() {
            "up" => window.focus_prev(cx),
            "down" => window.focus_next(cx),
            // Its release clicks the button. Here it would type a new line.
            "enter" => {}
            _ => return,
        }
        cx.stop_propagation();
        let (scroll, stops) = (&self.panel_scroll, &self.panel_stops);
        if let Some((_, top)) = stops.values().find(|stop| stop.0.is_focused(window)) {
            let (top, view) = (top.get(), scroll.bounds());
            let below = (top + px(ButtonSize::Compact.height()) - view.bottom()).max(px(0.));
            let hidden = point(px(0.), below + (top - view.top()).min(px(0.)));
            scroll.set_offset(scroll.offset() - hidden);
        }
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
                let old = std::mem::take(&mut self.panel_stops);
                let new = || (cx.focus_handle().tab_stop(true), Rc::default());
                Some(tree(nodes, |label, name, handle| {
                    let (focus, at) = old.get(&handle).cloned().unwrap_or_else(new);
                    self.panel_stops.insert(handle, (focus.clone(), at.clone()));
                    let action = ExtensionAction::Press {
                        extension: "checklist".into(),
                        tab: tab.clone(),
                        handle,
                        version: version.clone(),
                    };
                    let button = Button::new(("panel-button", handle as usize), label.to_owned())
                        .size(ButtonSize::Compact)
                        .track_focus(focus)
                        .aria_label(name)
                        .disabled(reason.is_some())
                        .tooltip(reason)
                        .on_click(on_state(&self.state, move |state, cx| {
                            let press = RunExtension {
                                session: Some(session),
                                action: action.clone(),
                            };
                            state.press_panel(press, cx);
                        }));
                    let paint = div().on_children_prepainted(move |b, _, _| at.set(b[0].top()));
                    paint.child(button)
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
                .track_scroll(&self.panel_scroll)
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
        let (list, input) = (self.transcript_focus.clone(), self.composer_input(cx));
        Some(
            div()
                // The transcript's handle: the keyboard stays when one takes
                // the place of the other.
                .track_focus(&self.transcript_focus)
                .key_context(TRANSCRIPT_CONTEXT)
                .on_action(cx.listener(Self::paste_to_composer))
                .on_key_down(cx.listener(Self::panel_key))
                .flex_1()
                .min_h_0()
                .w_full()
                .flex()
                .flex_col()
                // Typing goes to the composer, as from the transcript.
                .child(canvas(
                    |_, _, _| (),
                    move |_, (), window, cx| {
                        if list.contains_focused(window, cx)
                            && let Some(focus) = window.focused(cx)
                            && let Some(proxy) = ComposerProxy::for_input(&input, cx)
                        {
                            window.handle_input(&focus, proxy, cx);
                        }
                    },
                ))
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
fn tree(nodes: &[PanelNode], mut button: impl FnMut(&str, String, u32) -> Div) -> Vec<AnyElement> {
    let mut inner = HashMap::<Option<u32>, Vec<AnyElement>>::new();
    for (ix, node) in nodes.iter().enumerate().rev() {
        let mut children = inner.remove(&Some(node.id)).unwrap_or_default();
        children.reverse();
        let element = div().min_w_0();
        let element = match &node.element {
            PanelElement::Text(text) => element.child(SharedString::from(text)),
            PanelElement::Button { label, handle } => {
                let mut row = nodes[..ix].iter().rev();
                let item = row.find_map(|n| match &n.element {
                    PanelElement::Text(text) if n.parent == node.parent => Some(text),
                    _ => None,
                });
                let name = item.map_or_else(|| label.clone(), |item| format!("{label}: {item}"));
                let before = || nodes[..ix].iter().rev();
                let in_row = before().any(|n| {
                    node.parent == Some(n.id)
                        && matches!(n.element, PanelElement::Box(PanelDirection::Row))
                });
                // The first button after an item takes the free room, so the
                // buttons of all rows end at the right edge.
                let ends_item = before()
                    .find(|n| n.parent == node.parent)
                    .is_some_and(|n| !matches!(n.element, PanelElement::Button { .. }));
                element
                    .flex_shrink_0()
                    .when(in_row && ends_item, Div::ml_auto)
                    .child(button(label, name, *handle))
            }
            // So a list without items has nothing to draw.
            _ if children.is_empty() => continue,
            PanelElement::Box(PanelDirection::Row) => element
                .flex()
                .items_center()
                .gap(px(space::INLINE))
                .children(children),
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
