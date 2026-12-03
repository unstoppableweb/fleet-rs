//! The question card: what an agent asks the person, in place of the composer
//! (`views/question.rs` owns the state; these draw it).
//!
//! ```text
//! [Header] Which planet is closest to the Sun?  Optional      2 of 5   (x)
//!  (1)  Venus          The second planet
//!  (2)  Mercury        ...                                         [v]
//!  (/)  Or type your own answer                                  [Skip]
//!                                                     [Back] [Next]
//! ```
//!
//! The card is the composer's surface (`bg_tertiary`, `radius::LG`, a
//! hairline), since it stands where the composer stood. An option row is a
//! 24px numbered circle (the key that picks it), the label in primary ink and
//! the description under it in tertiary ink, wrapping; a multi-select row
//! adds a [`CheckMark`] at its end. Rows are at least [`ROW_HEIGHT`] and grow
//! with their description; the list of them scrolls inside
//! [`OPTIONS_MAX_HEIGHT`], so no number of options can push the transcript
//! away.

use gpui::{
    AnyElement, App, ClickEvent, ElementId, InteractiveElement as _, IntoElement, ParentElement,
    RenderOnce, SharedString, StatefulInteractiveElement as _, Styled as _, Window, div,
    prelude::FluentBuilder as _, px,
};
use smallvec::SmallVec;

use super::badge::Badge;
use super::button::{Button, ButtonVariant};
use super::form::CheckMark;
use super::icon::{Icon, IconName, IconSize};
use super::list_row::ROW_HEIGHT;
use super::page_header::space;
use super::tooltip::Tooltip;
use crate::theme::{Hairline as _, TextStyle as _, Theme, hairline, radius};

/// The tallest the options list grows before it scrolls.
pub const OPTIONS_MAX_HEIGHT: f32 = 288.0;

/// The tallest the question's prompt grows (four lines of `type_s`) before
/// it scrolls, so a long prompt cannot push the transcript off the page.
const TITLE_MAX_HEIGHT: f32 = 80.0;

/// The reserved height of the preview slot, when a question offers previews.
/// Taller content scrolls; an option without a preview leaves the slot empty.
pub const PREVIEW_MAX_HEIGHT: f32 = 160.0;

/// The size of an option's number circle (and the pencil's, so the field
/// lines up with the options).
pub const OPTION_MARK: f32 = 24.0;

type ClickHandler = Box<dyn Fn(&ClickEvent, &mut Window, &mut App)>;
type HoverHandler = Box<dyn Fn(&bool, &mut Window, &mut App)>;

/// The card around one question.
#[derive(IntoElement)]
pub struct QuestionCard {
    title: SharedString,
    header: Option<SharedString>,
    optional: bool,
    progress: Option<(usize, usize)>,
    note: Option<SharedString>,
    on_close: Option<ClickHandler>,
    body: SmallVec<[AnyElement; 4]>,
    actions: SmallVec<[AnyElement; 3]>,
}

impl QuestionCard {
    /// A card asking `title` (the question itself).
    #[must_use]
    pub fn new(title: impl Into<SharedString>) -> Self {
        Self {
            title: title.into(),
            header: None,
            optional: false,
            progress: None,
            note: None,
            on_close: None,
            body: SmallVec::new(),
            actions: SmallVec::new(),
        }
    }

    /// The question's short label, shown as a neutral chip before the title.
    #[must_use]
    pub fn header(mut self, header: impl Into<SharedString>) -> Self {
        let header = header.into();
        self.header = (!header.is_empty()).then_some(header);
        self
    }

    /// Says "Optional" after the title.
    #[must_use]
    pub const fn optional(mut self, optional: bool) -> Self {
        self.optional = optional;
        self
    }

    /// "`at` of `of`", for a card that steps through several questions.
    #[must_use]
    pub const fn progress(mut self, at: usize, of: usize) -> Self {
        self.progress = Some((at, of));
        self
    }

    /// A quiet line under the title (how the answer reaches the agent, that
    /// it is on its way).
    #[must_use]
    pub fn note(mut self, note: impl Into<SharedString>) -> Self {
        self.note = Some(note.into());
        self
    }

    /// The close button: dismisses the questions.
    #[must_use]
    pub fn on_close(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_close = Some(Box::new(handler));
        self
    }

    /// Adds a block of the body (the options, a preview, the field).
    #[must_use]
    pub fn child(mut self, element: impl IntoElement) -> Self {
        self.body.push(element.into_any_element());
        self
    }

    /// Adds an action at the end of the footer (Back, Next, Submit).
    #[must_use]
    pub fn action(mut self, element: impl IntoElement) -> Self {
        self.actions.push(element.into_any_element());
        self
    }
}

impl RenderOnce for QuestionCard {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let title = div()
            .min_w_0()
            .flex_1()
            .flex()
            .flex_row()
            .flex_wrap()
            .items_center()
            .gap_x(px(space::INLINE))
            .gap_y(px(space::TIGHT))
            .children(self.header.map(Badge::new))
            .child(
                div()
                    .id("question-title")
                    .min_w_0()
                    .max_h(px(TITLE_MAX_HEIGHT))
                    .overflow_y_scroll()
                    .type_s()
                    .medium()
                    .text_color(t.fg_primary)
                    .child(self.title),
            )
            .when(self.optional, |d| {
                d.child(div().type_s().text_color(t.fg_tertiary).child("Optional"))
            });
        let trailing = div()
            .flex_none()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(space::INLINE))
            .children(self.progress.map(|(at, of)| {
                div()
                    .type_xs()
                    .tabular()
                    .text_color(t.fg_tertiary)
                    .child(format!("{at} of {of}"))
            }))
            .children(self.on_close.map(|on_close| {
                div()
                    .id("question-close-tip")
                    .tooltip(Tooltip::text("Close without answering"))
                    .child(
                        Button::icon_only("question-close", IconName::X)
                            .variant(ButtonVariant::GhostQuiet)
                            .on_click(on_close),
                    )
            }));
        div()
            .w_full()
            .flex()
            .flex_col()
            .gap(px(space::INLINE))
            .p(px(space::ITEM))
            .rounded(px(radius::LG))
            .hairline(hw)
            .border_color(t.line_secondary)
            .bg(t.bg_tertiary)
            .child(
                div()
                    .w_full()
                    .flex()
                    .flex_row()
                    .items_start()
                    .gap(px(space::INLINE))
                    .child(title)
                    .child(trailing),
            )
            .children(
                self.note
                    .map(|n| div().type_xs().text_color(t.fg_tertiary).child(n)),
            )
            .children(self.body)
            .when(!self.actions.is_empty(), |d| {
                d.child(
                    div()
                        .w_full()
                        .flex()
                        .flex_row()
                        .justify_end()
                        .items_center()
                        .gap(px(space::INLINE))
                        .children(self.actions),
                )
            })
    }
}

/// One option of a question.
#[derive(IntoElement)]
pub struct QuestionOptionRow {
    id: ElementId,
    number: usize,
    label: SharedString,
    description: Option<SharedString>,
    selected: bool,
    focused: bool,
    multi: bool,
    disabled: bool,
    on_click: Option<ClickHandler>,
    on_hover: Option<HoverHandler>,
}

impl QuestionOptionRow {
    /// The option numbered `number` (1-based: the key that picks it).
    #[must_use]
    pub fn new(id: impl Into<ElementId>, number: usize, label: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            number,
            label: label.into(),
            description: None,
            selected: false,
            focused: false,
            multi: false,
            disabled: false,
            on_click: None,
            on_hover: None,
        }
    }

    /// What picking it means; wraps under the label.
    #[must_use]
    pub fn description(mut self, description: Option<impl Into<SharedString>>) -> Self {
        self.description = description.map(Into::into);
        self
    }

    /// Picked (in the draft).
    #[must_use]
    pub const fn selected(mut self, selected: bool) -> Self {
        self.selected = selected;
        self
    }

    /// The pointer or keyboard made it the active option.
    #[must_use]
    pub const fn focused(mut self, focused: bool) -> Self {
        self.focused = focused;
        self
    }

    /// One of several that may be picked: shows a check box.
    #[must_use]
    pub const fn multi(mut self, multi: bool) -> Self {
        self.multi = multi;
        self
    }

    /// The answer is on its way: nothing can be picked.
    #[must_use]
    pub const fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }

    /// Runs when picked.
    #[must_use]
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }

    /// Runs when the pointer enters (`true`) or leaves (`false`).
    #[must_use]
    pub fn on_hover(mut self, handler: impl Fn(&bool, &mut Window, &mut App) + 'static) -> Self {
        self.on_hover = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for QuestionOptionRow {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let (ring, ink) = if self.selected {
            (t.line_selected, t.fg_primary)
        } else {
            (t.line_secondary, t.fg_secondary)
        };
        let fill = if self.focused {
            Some(t.bg_subtle)
        } else if self.selected {
            Some(t.bg_muted)
        } else {
            None
        };
        let number = div()
            .flex_none()
            .size(px(OPTION_MARK))
            .flex()
            .items_center()
            .justify_center()
            .rounded_full()
            .hairline(hw)
            .border_color(ring)
            .type_xs()
            .tabular()
            .text_color(ink)
            .child(self.number.to_string());
        let words = div()
            .min_w_0()
            .flex_1()
            .flex()
            .flex_col()
            .gap(px(2.))
            .child(
                div()
                    .type_s()
                    .text_color(if self.disabled {
                        t.fg_disabled
                    } else {
                        t.fg_primary
                    })
                    .child(self.label),
            )
            .children(
                self.description
                    .map(|d| div().type_xs().text_color(t.fg_tertiary).child(d)),
            );
        let hover = t.bg_subtle;
        div()
            .id(self.id)
            .w_full()
            .min_h(px(ROW_HEIGHT))
            .flex()
            .flex_row()
            .items_center()
            .gap(px(space::ITEM))
            .px(px(6.))
            .py(px(4.))
            .rounded(px(radius::ROW))
            .when_some(fill, gpui::Styled::bg)
            .when(!self.disabled && fill.is_none(), |d| {
                d.hover(move |s| s.bg(hover))
            })
            .child(number)
            .child(words)
            .when(self.multi, |d| {
                d.child(CheckMark::new(self.selected).dimmed(self.disabled))
            })
            .when_some(self.on_click.filter(|_| !self.disabled), |d, on_click| {
                d.on_click(on_click)
            })
            .when_some(self.on_hover.filter(|_| !self.disabled), |d, on_hover| {
                d.on_hover(on_hover)
            })
    }
}

/// The free-text line of a question: a pencil in the options' number column,
/// the field, then trailing controls (Skip). The field may grow over several
/// lines; the pencil and the controls stay on its first one.
#[derive(IntoElement)]
pub struct QuestionField {
    input: AnyElement,
    trailing: SmallVec<[AnyElement; 2]>,
}

impl QuestionField {
    /// A line around `input` (a `TextInput`).
    #[must_use]
    pub fn new(input: impl IntoElement) -> Self {
        Self {
            input: input.into_any_element(),
            trailing: SmallVec::new(),
        }
    }

    /// A control after the field.
    #[must_use]
    pub fn trailing(mut self, element: impl IntoElement) -> Self {
        self.trailing.push(element.into_any_element());
        self
    }
}

impl RenderOnce for QuestionField {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        div()
            .w_full()
            .min_h(px(ROW_HEIGHT))
            .flex()
            .flex_row()
            .items_start()
            .gap(px(space::ITEM))
            .px(px(6.))
            .py(px(4.))
            .child(
                div()
                    .flex_none()
                    .size(px(OPTION_MARK))
                    .flex()
                    .items_center()
                    .justify_center()
                    .rounded_full()
                    .hairline(hw)
                    .border_color(t.line_secondary)
                    .child(
                        Icon::new(IconName::Pencil)
                            .size(IconSize::Xs)
                            .color(t.fg_tertiary),
                    ),
            )
            // One line sits centred in the pencil's band, as it did when the row
            // centred everything; more lines grow below it.
            .child(
                div()
                    .min_w_0()
                    .flex_1()
                    .min_h(px(OPTION_MARK))
                    .flex()
                    .flex_col()
                    .justify_center()
                    .type_s()
                    .child(self.input),
            )
            .children(self.trailing)
    }
}

/// A stable slot for an option's preview (`CodeBlock`), with scrolling content.
/// Keep it present for every option of a question that offers any previews,
/// including `None`, so pointer movement never changes the card's layout.
#[must_use]
pub fn question_preview(
    id: impl Into<ElementId>,
    preview: Option<impl IntoElement>,
) -> impl IntoElement {
    div()
        .id(id)
        .w_full()
        .h(px(PREVIEW_MAX_HEIGHT))
        .flex_none()
        .overflow_y_scroll()
        .children(preview)
}

/// The scrolling box the options sit in, at most [`OPTIONS_MAX_HEIGHT`].
#[must_use]
pub fn question_options(
    id: impl Into<ElementId>,
    rows: impl IntoIterator<Item = AnyElement>,
) -> impl IntoElement {
    div()
        .id(id)
        .w_full()
        .max_h(px(OPTIONS_MAX_HEIGHT))
        .overflow_y_scroll()
        .flex()
        .flex_col()
        .gap(px(2.))
        .children(rows)
}
