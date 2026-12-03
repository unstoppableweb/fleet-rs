//! `TabBar` and `Tab`: peer views of one worktree.
//!
//! Anchored, never floating: a fixed-height strip on the page surface with a
//! hairline underneath. The selected tab shows the shared 2px accent underline
//! under it and its label goes to primary ink; label weight never changes, so
//! selection cannot shift layout. Tabs are plain elements built from the model
//! each frame, not entities.

use gpui::{
    AnyElement, App, ClickEvent, ElementId, InteractiveElement as _, IntoElement, MouseButton,
    MouseDownEvent, ParentElement as _, RenderOnce, SharedString, StatefulInteractiveElement as _,
    Styled as _, Window, div, prelude::FluentBuilder as _, px,
};
use smallvec::SmallVec;

use super::button::{Button, ButtonVariant};
use super::icon::IconName;
use crate::theme::{Hairline as _, TextStyle as _, Theme, hairline};

/// Height of the strip.
pub const TAB_BAR_HEIGHT: f32 = 36.0;

type ClickHandler = Box<dyn Fn(&ClickEvent, &mut Window, &mut App) + 'static>;
type MenuHandler = Box<dyn Fn(&MouseDownEvent, &mut Window, &mut App) + 'static>;

/// One tab.
#[derive(IntoElement)]
pub struct Tab {
    id: ElementId,
    label: SharedString,
    selected: bool,
    leading: Option<AnyElement>,
    mark: Option<AnyElement>,
    trailing: Option<AnyElement>,
    on_click: Option<ClickHandler>,
    on_close: Option<ClickHandler>,
    on_menu: Option<MenuHandler>,
}

impl Tab {
    /// A tab with a stable id.
    #[must_use]
    pub fn new(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            selected: false,
            leading: None,
            mark: None,
            trailing: None,
            on_click: None,
            on_close: None,
            on_menu: None,
        }
    }

    /// The tab whose view is showing.
    #[must_use]
    pub const fn selected(mut self, selected: bool) -> Self {
        self.selected = selected;
        self
    }

    /// A glyph before the label (a status glyph).
    #[must_use]
    pub fn leading(mut self, element: impl IntoElement) -> Self {
        self.leading = Some(element.into_any_element());
        self
    }

    /// The harness mark between the glyph and the label.
    #[must_use]
    pub fn mark(mut self, element: impl IntoElement) -> Self {
        self.mark = Some(element.into_any_element());
        self
    }

    /// A marker after the label (a badge).
    #[must_use]
    pub fn trailing(mut self, element: impl IntoElement) -> Self {
        self.trailing = Some(element.into_any_element());
        self
    }

    /// A close control at the end of the selected tab.
    #[must_use]
    pub fn on_close(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_close = Some(Box::new(handler));
        self
    }

    /// Runs on a right click (the tab's context menu).
    #[must_use]
    pub fn on_menu(
        mut self,
        handler: impl Fn(&MouseDownEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_menu = Some(Box::new(handler));
        self
    }

    /// Runs when the tab is clicked.
    #[must_use]
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for Tab {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let hover = t.bg_subtle;
        let tab = div()
            .id(self.id)
            .relative()
            .flex_none()
            .max_w(px(200.))
            .h_full()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(6.))
            .px(px(12.))
            .hairline_r(hw)
            .border_color(t.line_base)
            .type_xs()
            .when(!self.selected, move |d| d.hover(move |s| s.bg(hover)))
            .children(self.leading)
            .children(self.mark)
            .child(
                div()
                    .min_w_0()
                    .truncate()
                    .text_color(if self.selected {
                        t.fg_primary
                    } else {
                        t.fg_secondary
                    })
                    .child(self.label),
            )
            .children(self.trailing)
            .when(self.selected && self.on_close.is_some(), |d| {
                let close = self.on_close.map(|handler| {
                    Button::icon_only("close-tab", IconName::X)
                        .variant(ButtonVariant::GhostQuiet)
                        .on_click(handler)
                });
                d.children(close)
            })
            .when(self.selected, |d| {
                d.child(
                    div()
                        .absolute()
                        .left_0()
                        .right_0()
                        .bottom_0()
                        .h(px(2.))
                        .bg(t.line_accent),
                )
            });
        let tab = match self.on_menu {
            Some(handler) => tab.on_mouse_down(MouseButton::Right, move |ev, window, cx| {
                cx.stop_propagation();
                handler(ev, window, cx);
            }),
            None => tab,
        };
        match self.on_click {
            Some(handler) => tab.on_click(handler),
            None => tab,
        }
    }
}

/// The strip: a scrolling run of tabs and one pinned trailing control.
#[derive(IntoElement)]
pub struct TabBar {
    tabs: SmallVec<[AnyElement; 8]>,
    trailing: Option<AnyElement>,
}

impl TabBar {
    /// An empty strip.
    #[must_use]
    pub fn new() -> Self {
        Self {
            tabs: SmallVec::new(),
            trailing: None,
        }
    }

    /// Adds a tab.
    #[must_use]
    pub fn tab(mut self, tab: Tab) -> Self {
        self.tabs.push(tab.into_any_element());
        self
    }

    /// Adds many tabs.
    #[must_use]
    pub fn tabs(mut self, tabs: impl IntoIterator<Item = Tab>) -> Self {
        self.tabs
            .extend(tabs.into_iter().map(IntoElement::into_any_element));
        self
    }

    /// The control pinned after the tabs (a new-tab button).
    #[must_use]
    pub fn trailing(mut self, element: impl IntoElement) -> Self {
        self.trailing = Some(element.into_any_element());
        self
    }
}

impl Default for TabBar {
    fn default() -> Self {
        Self::new()
    }
}

impl RenderOnce for TabBar {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        div()
            .flex_none()
            .h(px(TAB_BAR_HEIGHT))
            .w_full()
            .flex()
            .flex_row()
            .items_center()
            .bg(t.bg_base)
            .hairline_b(hw)
            .border_color(t.line_base)
            .child(
                div()
                    .id("tab-strip")
                    .flex_1()
                    .min_w_0()
                    .h_full()
                    .flex()
                    .flex_row()
                    .overflow_x_scroll()
                    .children(self.tabs),
            )
            .children(
                self.trailing
                    .map(|el| div().flex_none().px(px(4.)).child(el)),
            )
    }
}
