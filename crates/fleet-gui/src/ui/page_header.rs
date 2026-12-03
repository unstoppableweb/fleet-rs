//! `PageHeader` and the facts kit: the detail page.
//!
//! The header opens every page in one order: the title row (title at 20/28 and
//! weight 450, the page's actions at the row's end, or above it on worktrees),
//! then a short description in
//! `fg-tertiary`. Sections are a text-only heading over one bordered group; a
//! fact is a row with its label on the left and its value on the right. Never a
//! local heading or a hand-built key/value grid.

use gpui::{
    AnyElement, App, ClickEvent, ElementId, InteractiveElement as _, IntoElement,
    ParentElement as _, RenderOnce, SharedString, StatefulInteractiveElement as _, Styled as _,
    Window, div, prelude::FluentBuilder as _, px,
};
use smallvec::SmallVec;

use gpui::Pixels;

use crate::theme::{Hairline as _, TextStyle, Theme, hairline, radius};

/// Spacing roles (Canopy `Stack` gap roles), in px. One owner per group: the
/// parent's gap, never competing child margins.
pub mod space {
    /// A label and its description, an icon and its text.
    pub const TIGHT: f32 = 4.0;
    /// Controls in one row.
    pub const INLINE: f32 = 8.0;
    /// Items in one group, a heading and its box.
    pub const ITEM: f32 = 12.0;
    /// Groups in a card, fields in a form.
    pub const GROUP: f32 = 16.0;
    /// Blocks inside a side panel or card body.
    pub const BLOCK: f32 = 20.0;
    /// Sections of a page.
    pub const SECTION: f32 = 24.0;
    /// Major regions of a page and its top and bottom room.
    pub const PAGE: f32 = 32.0;
}

/// The page title row.
#[derive(IntoElement)]
pub struct PageHeader {
    title: SharedString,
    title_slot: Option<AnyElement>,
    leading: Option<AnyElement>,
    state: Option<SharedString>,
    secondary: Option<SharedString>,
    description: Option<SharedString>,
    actions: SmallVec<[AnyElement; 3]>,
    actions_above: bool,
    title_action: Option<AnyElement>,
}

impl PageHeader {
    /// A header with `title`.
    #[must_use]
    pub fn new(title: impl Into<SharedString>) -> Self {
        Self {
            title: title.into(),
            title_slot: None,
            leading: None,
            state: None,
            secondary: None,
            description: None,
            actions: SmallVec::new(),
            actions_above: false,
            title_action: None,
        }
    }

    /// Replaces the title text with an element of the same row height (the
    /// inline rename field).
    #[must_use]
    pub fn title_slot(mut self, element: impl IntoElement) -> Self {
        self.title_slot = Some(element.into_any_element());
        self
    }

    /// A glyph before the title (a status glyph or an icon).
    #[must_use]
    pub fn leading(mut self, element: impl IntoElement) -> Self {
        self.leading = Some(element.into_any_element());
        self
    }

    /// A state beside the title, as quiet text (not a badge: the title already
    /// names the subject).
    #[must_use]
    pub fn state(mut self, state: impl Into<SharedString>) -> Self {
        self.state = Some(state.into());
        self
    }

    /// The identifier a human title stands in front of (a worktree's branch
    /// when it has a label): one line under the title row, in the mono
    /// family, before the description.
    #[must_use]
    pub fn secondary(mut self, secondary: impl Into<SharedString>) -> Self {
        self.secondary = Some(secondary.into());
        self
    }

    /// A short description, one line.
    #[must_use]
    pub fn description(mut self, description: impl Into<SharedString>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// Places page actions in their own right-aligned row above the title.
    #[must_use]
    pub const fn actions_above(mut self) -> Self {
        self.actions_above = true;
        self
    }

    /// A title's own control (the rename pencil), immediately after the title.
    #[must_use]
    pub fn title_action(mut self, element: impl IntoElement) -> Self {
        self.title_action = Some(element.into_any_element());
        self
    }

    /// An action at the end of the title row. Icon buttons and secondaries
    /// first, the one primary last.
    #[must_use]
    pub fn action(mut self, element: impl IntoElement) -> Self {
        self.actions.push(element.into_any_element());
        self
    }
}

impl RenderOnce for PageHeader {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let actions = (!self.actions.is_empty()).then(|| {
            div()
                .flex_none()
                .flex()
                .items_center()
                .gap(px(space::INLINE))
                .when(self.actions_above, |row| {
                    row.max_w_full().flex_wrap().justify_end()
                })
                .children(self.actions)
        });
        let (top, inline) = if self.actions_above {
            (actions, None)
        } else {
            (None, actions)
        };
        div()
            .w_full()
            .flex()
            .flex_col()
            .gap(px(space::TIGHT))
            .children(top.map(|actions| {
                div()
                    .w_full()
                    .flex()
                    .justify_end()
                    .mb(px(space::INLINE))
                    .child(actions)
            }))
            .child(
                div()
                    .debug_selector(|| "header-title".into())
                    .w_full()
                    .min_h(px(28.))
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(px(space::INLINE))
                    .children(self.leading)
                    .child(match self.title_slot {
                        Some(slot) => div().min_w_0().flex_1().child(slot).into_any_element(),
                        None => div()
                            .debug_selector(|| "header-title-text".into())
                            .min_w_0()
                            .truncate()
                            .type_title()
                            .medium()
                            .text_color(t.fg_primary)
                            .child(self.title)
                            .into_any_element(),
                    })
                    .children(self.title_action)
                    .children(self.state.map(|state| {
                        div()
                            .flex_none()
                            .type_xs()
                            .text_color(t.fg_tertiary)
                            .child(state)
                    }))
                    .children(inline.map(|actions| div().ml_auto().flex_none().child(actions))),
            )
            .children(self.secondary.map(|secondary| {
                div()
                    .min_w_0()
                    .truncate()
                    .type_s()
                    .mono()
                    .text_color(t.fg_secondary)
                    .child(secondary)
            }))
            .children(self.description.map(|description| {
                div()
                    .min_w_0()
                    .truncate()
                    .type_s()
                    .text_color(t.fg_tertiary)
                    .child(description)
            }))
    }
}

type ClickHandler = Box<dyn Fn(&ClickEvent, &mut Window, &mut App) + 'static>;

/// One fact: a label and its value.
pub struct Fact {
    label: SharedString,
    note: Option<SharedString>,
    value: Value,
    mono: bool,
    mono_label: bool,
    stacked: bool,
    on_click: Option<ClickHandler>,
    id: Option<ElementId>,
}

enum Value {
    Text(SharedString),
    Element(AnyElement),
}

impl Fact {
    /// A fact with a text value.
    #[must_use]
    pub fn new(label: impl Into<SharedString>, value: impl Into<SharedString>) -> Self {
        Self {
            label: label.into(),
            note: None,
            value: Value::Text(value.into()),
            mono: false,
            mono_label: false,
            stacked: false,
            on_click: None,
            id: None,
        }
    }

    /// A fact whose value is an element (a glyph with its name, a badge).
    #[must_use]
    pub fn element(label: impl Into<SharedString>, value: impl IntoElement) -> Self {
        Self {
            label: label.into(),
            note: None,
            value: Value::Element(value.into_any_element()),
            mono: false,
            mono_label: false,
            stacked: false,
            on_click: None,
            id: None,
        }
    }

    /// The value is an identifier (an id, a path, a branch): set it in the mono
    /// family. Dates people read are not identifiers.
    #[must_use]
    pub const fn mono(mut self) -> Self {
        self.mono = true;
        self
    }

    /// The label is an identifier (a branch name): set it in the mono family.
    #[must_use]
    pub const fn mono_label(mut self) -> Self {
        self.mono_label = true;
        self
    }

    /// Makes the row navigate: it highlights on hover and runs `handler`.
    #[must_use]
    pub fn on_click(
        mut self,
        id: impl Into<ElementId>,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.id = Some(id.into());
        self.on_click = Some(Box::new(handler));
        self
    }

    /// Put the label above the value, for long paths and ids.
    #[must_use]
    pub const fn stacked(mut self) -> Self {
        self.stacked = true;
        self
    }

    /// One line under the label, in `fg_tertiary`, saying what the setting
    /// does (a control's value the label alone does not explain). It wraps;
    /// the value keeps its own width beside it.
    #[must_use]
    pub fn note(mut self, note: impl Into<SharedString>) -> Self {
        self.note = Some(note.into());
        self
    }
}

/// A section: a text-only heading over one bordered group of facts.
#[derive(IntoElement)]
pub struct FactsSection {
    title: Option<SharedString>,
    facts: SmallVec<[Fact; 12]>,
}

impl FactsSection {
    /// A section with a heading.
    #[must_use]
    pub fn new(title: impl Into<SharedString>) -> Self {
        Self {
            title: Some(title.into()),
            facts: SmallVec::new(),
        }
    }

    /// A section with no heading (a group under a heading of its own, such as
    /// a disclosure row).
    #[must_use]
    pub fn untitled() -> Self {
        Self {
            title: None,
            facts: SmallVec::new(),
        }
    }

    /// Adds a fact row.
    #[must_use]
    pub fn fact(mut self, fact: Fact) -> Self {
        self.facts.push(fact);
        self
    }
}

/// Minimum height of a fact row.
const FACT_ROW: f32 = 36.0;

fn fact_row(fact: Fact, first: bool, t: &Theme, hw: Pixels) -> AnyElement {
    let value_text = |text: SharedString, mono: bool| {
        let base = div()
            .min_w_0()
            .type_xs()
            .text_color(t.fg_secondary)
            .child(text);
        if mono { base.mono() } else { base }
    };
    let value: AnyElement = match fact.value {
        Value::Text(text) => value_text(text, fact.mono)
            .when(!fact.stacked, |d| d.truncate().text_right())
            .into_any_element(),
        Value::Element(el) => el,
    };
    let hover = t.bg_subtle;
    let clickable = fact.on_click.is_some();
    let row = div()
        .w_full()
        .min_h(px(FACT_ROW))
        .px(px(space::ITEM))
        .py(px(space::TIGHT * 2.))
        .when(!first, |d| d.hairline_t(hw).border_color(t.line_base))
        .when(clickable, move |d| d.hover(move |s| s.bg(hover)))
        .flex();
    let label = div()
        .flex_none()
        .type_xs()
        .text_color(t.fg_primary)
        .when(fact.mono_label, TextStyle::mono)
        .child(fact.label);
    if let Some(note) = fact.note {
        let text = div()
            .flex_1()
            .min_w_0()
            .flex()
            .flex_col()
            .gap(px(space::TIGHT / 2.))
            .child(label)
            .child(div().type_xs().text_color(t.fg_tertiary).child(note));
        let row = if fact.stacked {
            // A value too wide to sit beside them goes below the label and
            // its note.
            row.flex_col()
                .gap(px(space::TIGHT))
                .child(text)
                .child(value)
        } else {
            // The label and its note share the width; the value keeps its own.
            row.flex_row()
                .items_center()
                .gap(px(space::GROUP))
                .child(text)
                .child(div().flex_none().child(value))
        };
        return match (fact.on_click, fact.id) {
            (Some(handler), Some(id)) => row.id(id).on_click(handler).into_any_element(),
            _ => row.into_any_element(),
        };
    }
    let row = if fact.stacked {
        row.flex_col()
            .justify_center()
            .gap(px(space::TIGHT / 2.))
            .child(label)
            .child(value)
    } else {
        row.flex_row()
            .items_center()
            .gap(px(space::GROUP))
            .child(label)
            .child(div().flex_1().min_w_0().flex().justify_end().child(value))
    };
    match (fact.on_click, fact.id) {
        (Some(handler), Some(id)) => row.id(id).on_click(handler).into_any_element(),
        _ => row.into_any_element(),
    }
}

impl RenderOnce for FactsSection {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let selector = self.title.clone();
        let rows = self
            .facts
            .into_iter()
            .enumerate()
            .map(|(ix, fact)| fact_row(fact, ix == 0, &t, hw));
        div()
            .w_full()
            .flex()
            .flex_col()
            .gap(px(space::ITEM))
            .debug_selector(move || format!("facts-{}", selector.as_deref().unwrap_or("untitled")))
            .children(self.title.map(|title| {
                div()
                    .type_s()
                    .medium()
                    .text_color(t.fg_primary)
                    .child(title)
            }))
            .child(
                div()
                    .w_full()
                    .flex()
                    .flex_col()
                    .overflow_hidden()
                    .rounded(px(radius::LG))
                    .hairline(hw)
                    .border_color(t.line_base)
                    .bg(t.bg_primary)
                    .children(rows),
            )
    }
}
