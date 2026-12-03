//! `EntryList`: a managed list. Each entry is something the user keeps and
//! acts on (a plugin in the catalog), not a datum with a value: a title, a
//! short description, a line of facts, its own actions, and details that open
//! in place.
//!
//! The group is `FactsSection`'s: a text-only heading over one hairline
//! surface (`radius::LG`, `bg_primary`), entries divided by hairlines. An
//! entry is as tall as its lines; the actions stay visible at its end (Canopy's
//! source rows), never revealed on hover. Only the entry's text toggles its
//! details, so pressing an action never also opens or closes the row.
//!
//! Details are built from the three helpers at the end of this file, so a view
//! never hand-rolls their grid: [`entry_group`], [`entry_fact`] and
//! [`entry_member`].

use gpui::{
    AnyElement, App, ClickEvent, ElementId, InteractiveElement as _, IntoElement,
    ParentElement as _, RenderOnce, SharedString, StatefulInteractiveElement as _, Styled as _,
    Window, div, prelude::FluentBuilder as _, px,
};
use smallvec::SmallVec;

use super::icon::{Icon, IconName, IconSize};
use super::page_header::space;
use crate::theme::{Hairline as _, TextStyle as _, Theme, hairline, radius};

type ClickHandler = Box<dyn Fn(&ClickEvent, &mut Window, &mut App) + 'static>;

/// Width reserved for the disclosure chevron; details line up under the title.
const CHEVRON: f32 = 16.0;
/// Width of an [`entry_fact`]'s label.
const FACT_LABEL: f32 = 104.0;
/// Width of an [`entry_member`]'s kind.
const MEMBER_KIND: f32 = 80.0;

/// One entry of an [`EntryList`].
pub struct Entry {
    id: ElementId,
    title: SharedString,
    version: Option<SharedString>,
    summary: Option<SharedString>,
    summary_mono: bool,
    facts: Option<SharedString>,
    open: Option<bool>,
    actions: SmallVec<[AnyElement; 2]>,
    body: SmallVec<[AnyElement; 4]>,
    on_toggle: Option<ClickHandler>,
}

impl Entry {
    /// An entry with a stable id and a title (an identifier, set in mono).
    #[must_use]
    pub fn new(id: impl Into<ElementId>, title: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            title: title.into(),
            version: None,
            summary: None,
            summary_mono: false,
            facts: None,
            open: None,
            actions: SmallVec::new(),
            body: SmallVec::new(),
            on_toggle: None,
        }
    }

    /// A quiet version after the title.
    #[must_use]
    pub fn version(mut self, version: impl Into<SharedString>) -> Self {
        self.version = Some(version.into());
        self
    }

    /// One line saying what it is.
    #[must_use]
    pub fn summary(mut self, summary: impl Into<SharedString>) -> Self {
        self.summary = Some(summary.into());
        self
    }

    /// The summary is an identifier (an address, a path): set it in the mono
    /// family.
    #[must_use]
    pub const fn summary_mono(mut self) -> Self {
        self.summary_mono = true;
        self
    }

    /// One quiet line of facts, the least important at its end (it truncates
    /// from the end).
    #[must_use]
    pub fn facts(mut self, facts: impl Into<SharedString>) -> Self {
        self.facts = Some(facts.into());
        self
    }

    /// Gives the entry details that open in place: shows the disclosure
    /// chevron, `open` says which way it points, and a click on the entry's
    /// text runs `on_toggle`.
    #[must_use]
    pub fn details(
        mut self,
        open: bool,
        on_toggle: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.open = Some(open);
        self.on_toggle = Some(Box::new(on_toggle));
        self
    }

    /// An action at the entry's end (a `GhostQuiet` button).
    #[must_use]
    pub fn action(mut self, element: impl IntoElement) -> Self {
        self.actions.push(element.into_any_element());
        self
    }

    /// Adds to the details shown while the entry is open.
    #[must_use]
    pub fn body(mut self, element: impl IntoElement) -> Self {
        self.body.push(element.into_any_element());
        self
    }
}

/// A heading over a group of entries.
#[derive(IntoElement)]
pub struct EntryList {
    title: Option<SharedString>,
    entries: SmallVec<[Entry; 8]>,
}

impl EntryList {
    /// A list under `title`.
    #[must_use]
    pub fn new(title: impl Into<SharedString>) -> Self {
        Self {
            title: Some(title.into()),
            entries: SmallVec::new(),
        }
    }

    /// Adds an entry; it joins at the end, never reordering the rest.
    #[must_use]
    pub fn entry(mut self, entry: Entry) -> Self {
        self.entries.push(entry);
        self
    }
}

fn entry_row(entry: Entry, first: bool, t: &Theme, hw: gpui::Pixels) -> AnyElement {
    let hover = t.bg_subtle;
    let open = entry.open == Some(true);
    let disclosure = entry.open.map(|open| {
        div()
            .flex_none()
            .w(px(CHEVRON))
            .h(px(18.))
            .flex()
            .items_center()
            .justify_center()
            .child(
                Icon::new(if open {
                    IconName::ChevronDown
                } else {
                    IconName::ChevronRight
                })
                .size(IconSize::Xs)
                .color(t.fg_quaternary),
            )
    });
    let text = div()
        .min_w_0()
        .flex_1()
        .flex()
        .flex_col()
        .gap(px(space::TIGHT / 2.))
        .child(
            div()
                .flex()
                .flex_row()
                .items_baseline()
                .gap(px(space::INLINE))
                .type_xs()
                .child(
                    div()
                        .min_w_0()
                        .truncate()
                        .mono()
                        .medium()
                        .text_color(t.fg_primary)
                        .child(entry.title),
                )
                .children(entry.version.map(|v| {
                    div()
                        .flex_none()
                        .mono()
                        .type_2xs()
                        .text_color(t.fg_tertiary)
                        .child(v)
                })),
        )
        .children(entry.summary.map(|s| {
            div()
                .truncate()
                .type_xs()
                .when(entry.summary_mono, crate::theme::TextStyle::mono)
                .text_color(t.fg_secondary)
                .child(s)
        }))
        .children(entry.facts.map(|f| {
            div()
                .truncate()
                .type_xs()
                .text_color(t.fg_tertiary)
                .child(f)
        }));
    let toggle = div()
        .id(entry.id)
        .min_w_0()
        .flex_1()
        .flex()
        .flex_row()
        .items_start()
        .gap(px(space::INLINE))
        .children(disclosure)
        .child(text);
    let toggle = match entry.on_toggle {
        Some(handler) => toggle.on_click(handler),
        None => toggle,
    };
    let header = div()
        .w_full()
        .px(px(space::ITEM))
        .py(px(space::ITEM))
        .flex()
        .flex_row()
        .items_start()
        .gap(px(space::ITEM))
        .hover(move |s| s.bg(hover))
        .child(toggle)
        .when(!entry.actions.is_empty(), |row| {
            row.child(
                div()
                    .flex_none()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(px(space::TIGHT))
                    .children(entry.actions),
            )
        });
    div()
        .w_full()
        .when(!first, |d| d.hairline_t(hw).border_color(t.line_base))
        .child(header)
        .when(open && !entry.body.is_empty(), |d| {
            d.child(
                div()
                    .w_full()
                    .pl(px(space::ITEM + CHEVRON + space::INLINE))
                    .pr(px(space::ITEM))
                    .pb(px(space::ITEM))
                    .flex()
                    .flex_col()
                    .gap(px(space::ITEM))
                    .children(entry.body),
            )
        })
        .into_any_element()
}

impl RenderOnce for EntryList {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let rows = self
            .entries
            .into_iter()
            .enumerate()
            .map(|(ix, entry)| entry_row(entry, ix == 0, &t, hw));
        div()
            .w_full()
            .flex()
            .flex_col()
            .gap(px(space::ITEM))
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

// -- details --------------------------------------------------------------------

/// A small heading over a group of details (`Provides`, `Used by`).
#[must_use]
pub fn entry_group(
    heading: impl Into<SharedString>,
    rows: Vec<AnyElement>,
    cx: &App,
) -> AnyElement {
    div()
        .w_full()
        .flex()
        .flex_col()
        .gap(px(space::TIGHT))
        .child(
            div()
                .type_2xs()
                .medium()
                .text_color(cx.global::<Theme>().fg_tertiary)
                .child(heading.into()),
        )
        .children(rows)
        .into_any_element()
}

/// A labelled fact in an entry's details; `mono` for an identifier value.
#[must_use]
pub fn entry_fact(
    label: impl Into<SharedString>,
    value: impl Into<SharedString>,
    mono: bool,
    cx: &App,
) -> AnyElement {
    fact_row(label.into(), value.into(), mono, true, cx)
}

/// An [`entry_fact`] whose value wraps instead of truncating: a command the
/// person types, which must stay whole however long its path.
#[must_use]
pub fn entry_fact_wrapped(
    label: impl Into<SharedString>,
    value: impl Into<SharedString>,
    mono: bool,
    cx: &App,
) -> AnyElement {
    fact_row(label.into(), value.into(), mono, false, cx)
}

fn fact_row(
    label: SharedString,
    value: SharedString,
    mono: bool,
    truncate: bool,
    cx: &App,
) -> AnyElement {
    let t = *cx.global::<Theme>();
    div()
        .w_full()
        .flex()
        .flex_row()
        .gap(px(space::INLINE))
        .type_xs()
        .child(
            div()
                .flex_none()
                .w(px(FACT_LABEL))
                .text_color(t.fg_tertiary)
                .child(label),
        )
        .child(
            div()
                .min_w_0()
                .flex_1()
                .when(truncate, gpui::Styled::truncate)
                .text_color(t.fg_secondary)
                .when(mono, crate::theme::TextStyle::mono)
                .child(value),
        )
        .into_any_element()
}

/// An [`entry_fact`] that goes somewhere when pressed (the project or session
/// that uses a plugin): it highlights on hover.
#[must_use]
pub fn entry_link(
    id: impl Into<ElementId>,
    label: impl Into<SharedString>,
    value: impl Into<SharedString>,
    mono: bool,
    on_click: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    cx: &App,
) -> AnyElement {
    let hover = cx.global::<Theme>().bg_subtle;
    div()
        .id(id)
        .w_full()
        .rounded(px(radius::SM))
        .hover(move |s| s.bg(hover))
        .on_click(on_click)
        .child(entry_fact(label, value, mono, cx))
        .into_any_element()
}

/// A skill, command, agent or MCP server in an entry's details: its kind, its
/// name (an identifier) and what it does.
#[must_use]
pub fn entry_member(
    kind: impl Into<SharedString>,
    name: impl Into<SharedString>,
    description: impl Into<SharedString>,
    cx: &App,
) -> AnyElement {
    let t = *cx.global::<Theme>();
    div()
        .w_full()
        .flex()
        .flex_row()
        .gap(px(space::INLINE))
        .type_xs()
        .child(
            div()
                .flex_none()
                .w(px(MEMBER_KIND))
                .text_color(t.fg_quaternary)
                .child(kind.into()),
        )
        .child(
            div()
                .flex_none()
                .max_w(px(220.))
                .truncate()
                .mono()
                .text_color(t.fg_primary)
                .child(name.into()),
        )
        .child(
            div()
                .min_w_0()
                .flex_1()
                .truncate()
                .text_color(t.fg_tertiary)
                .child(description.into()),
        )
        .into_any_element()
}
