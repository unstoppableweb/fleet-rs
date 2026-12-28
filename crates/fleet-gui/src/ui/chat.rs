//! Transcript components: the quiet step row, the code block, the user bubble
//! and the approval card. After Canopy's clean chat look
//! (`references/canopy/docs/chat-message-bubbles.md`): user turns are objects
//! you scan for, agent output is flat prose, and every agent step is the same
//! quiet row.

use gpui::{
    AnyElement, App, ClickEvent, ElementId, InteractiveElement as _, IntoElement,
    ParentElement as _, RenderOnce, SharedString, StatefulInteractiveElement as _, Styled as _,
    StyledText, Window, div, prelude::FluentBuilder as _, px,
};
use smallvec::SmallVec;

use super::button::{Button, ButtonSize, ButtonVariant};
use super::icon::{Icon, IconName, IconSize};
use super::page_header::space;
use super::selectable_text::{Selectable, SelectableText};
use crate::theme::{Hairline as _, TextStyle as _, Theme, hairline, radius};

type ClickHandler = Box<dyn Fn(&ClickEvent, &mut Window, &mut App) + 'static>;

/// Height of a step row.
pub const STEP_ROW_HEIGHT: f32 = 26.0;
/// Width of the chevron slot before a row's icon (always reserved, so rows
/// with and without a disclosure align).
const CHEVRON_SLOT: f32 = 16.0;

/// `text` cut at its first line break. A step row is one line tall; text that
/// reaches the row with a newline in it would otherwise be laid out as several
/// lines and paint over the rows around it.
pub(crate) fn first_line(text: SharedString) -> SharedString {
    match text.find(['\n', '\r']) {
        Some(end) => SharedString::from(text[..end].to_owned()),
        None => text,
    }
}

/// One agent step: `chevron  icon  label  detail …  trailing`.
///
/// Quiet and text-first. The label is secondary ink, the detail tertiary and
/// (for a command or path) mono. A row with a disclosure shows its chevron at
/// rest, never only on hover.
#[derive(IntoElement)]
pub struct StepRow {
    id: ElementId,
    icon: Option<IconName>,
    label: SharedString,
    label_selectable: Option<Selectable>,
    detail: Option<SharedString>,
    detail_selectable: Option<Selectable>,
    mono_detail: bool,
    open: Option<bool>,
    body: Option<AnyElement>,
    trailing: SmallVec<[AnyElement; 2]>,
    on_click: Option<ClickHandler>,
}

impl StepRow {
    /// A row with a stable id.
    #[must_use]
    pub fn new(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            icon: None,
            label: first_line(label.into()),
            label_selectable: None,
            detail: None,
            detail_selectable: None,
            mono_detail: false,
            open: None,
            body: None,
            trailing: SmallVec::new(),
            on_click: None,
        }
    }

    /// The step's kind, at the text's size.
    #[must_use]
    pub const fn icon(mut self, icon: IconName) -> Self {
        self.icon = Some(icon);
        self
    }

    /// A lighter detail after the label (a command, a path, a count).
    #[must_use]
    pub fn detail(mut self, detail: impl Into<SharedString>) -> Self {
        self.detail = Some(first_line(detail.into()));
        self
    }

    /// Makes the label text selectable while retaining its row styling.
    #[must_use]
    pub fn label_selectable(mut self, selectable: Selectable) -> Self {
        self.label_selectable = Some(selectable);
        self
    }

    /// Makes the detail text selectable while retaining its row styling.
    #[must_use]
    pub fn detail_selectable(mut self, selectable: Selectable) -> Self {
        self.detail_selectable = Some(selectable);
        self
    }

    /// Sets the detail in the mono family: it is an identifier.
    #[must_use]
    pub const fn mono_detail(mut self) -> Self {
        self.mono_detail = true;
        self
    }

    /// Makes the row a disclosure, open or closed.
    #[must_use]
    pub const fn open(mut self, open: bool) -> Self {
        self.open = Some(open);
        self
    }

    /// Custom content in place of the icon, label and detail (a folded
    /// turn's family chips), in the row's own chrome.
    #[must_use]
    pub fn body(mut self, body: impl IntoElement) -> Self {
        self.body = Some(body.into_any_element());
        self
    }

    /// Something quiet at the end of the row (a status glyph, a count).
    #[must_use]
    pub fn trailing(mut self, element: impl IntoElement) -> Self {
        self.trailing.push(element.into_any_element());
        self
    }

    /// Runs when the row is clicked.
    #[must_use]
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for StepRow {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hover = t.bg_subtle;
        let clickable = self.on_click.is_some();
        let label = match self.label_selectable {
            Some(selectable) => {
                SelectableText::new(StyledText::new(selectable.text.clone()), selectable)
                    .into_any_element()
            }
            None => self.label.into_any_element(),
        };
        let detail = match self.detail_selectable {
            Some(selectable) => Some(
                SelectableText::new(StyledText::new(selectable.text.clone()), selectable)
                    .into_any_element(),
            ),
            None => self.detail.map(IntoElement::into_any_element),
        };
        let has_detail = detail.is_some();
        let chevron = match self.open {
            Some(true) => Some(IconName::ChevronDown),
            Some(false) => Some(IconName::ChevronRight),
            None => None,
        };
        let row = div()
            .id(self.id)
            .w_full()
            .h(px(STEP_ROW_HEIGHT))
            .flex_none()
            .overflow_hidden()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(6.))
            .px(px(space::TIGHT))
            .rounded(px(radius::SM))
            .type_xs()
            .text_color(t.fg_secondary)
            .when(clickable, move |d| d.hover(move |s| s.bg(hover)))
            .child(
                div()
                    .flex_none()
                    .w(px(CHEVRON_SLOT))
                    .flex()
                    .items_center()
                    .justify_center()
                    .children(
                        chevron.map(|c| Icon::new(c).size(IconSize::Xs).color(t.fg_quaternary)),
                    ),
            )
            .map(|row| match self.body {
                Some(body) => row.child(
                    div()
                        .min_w_0()
                        .flex_1()
                        .flex()
                        .flex_row()
                        .items_center()
                        .gap(px(6.))
                        .child(body),
                ),
                None => row
                    .children(
                        self.icon
                            .map(|i| Icon::new(i).size(IconSize::Sm).color(t.fg_tertiary)),
                    )
                    .child(
                        div()
                            .flex_none()
                            .max_w(px(220.))
                            .truncate()
                            .medium()
                            .child(label),
                    )
                    .children(detail.map(|detail| {
                        let d = div()
                            .min_w_0()
                            .flex_1()
                            .truncate()
                            .text_color(t.fg_tertiary)
                            .child(detail);
                        if self.mono_detail { d.mono() } else { d }
                    }))
                    .when(!has_detail, |d| d.child(div().flex_1())),
            })
            .children(
                self.trailing
                    .into_iter()
                    .map(|el| div().flex_none().child(el)),
            );
        match self.on_click {
            Some(handler) => row.on_click(handler).into_any_element(),
            None => row.into_any_element(),
        }
    }
}

/// A block of code or tool output in the mono family, on a quiet surface.
#[derive(IntoElement)]
pub struct CodeBlock {
    text: SharedString,
    selectable: Option<Selectable>,
    lang: Option<SharedString>,
    note: Option<SharedString>,
    quiet: bool,
}

impl CodeBlock {
    /// A block of `text`.
    #[must_use]
    pub fn new(text: impl Into<SharedString>) -> Self {
        Self {
            text: text.into(),
            selectable: None,
            lang: None,
            note: None,
            quiet: false,
        }
    }

    /// The language label, top right.
    #[must_use]
    pub fn lang(mut self, lang: impl Into<SharedString>) -> Self {
        self.lang = Some(lang.into());
        self
    }

    /// A note under the code ("12 more lines", "output truncated").
    #[must_use]
    pub fn note(mut self, note: impl Into<SharedString>) -> Self {
        self.note = Some(note.into());
        self
    }

    /// Output rather than code: secondary ink.
    #[must_use]
    pub const fn quiet(mut self) -> Self {
        self.quiet = true;
        self
    }

    /// Makes the code text selectable.
    #[must_use]
    pub fn selectable(mut self, selectable: Selectable) -> Self {
        self.selectable = Some(selectable);
        self
    }
}

impl RenderOnce for CodeBlock {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let text = match self.selectable {
            Some(selectable) => {
                SelectableText::new(StyledText::new(selectable.text.clone()), selectable)
                    .into_any_element()
            }
            None => self.text.into_any_element(),
        };
        div()
            .w_full()
            .flex()
            .flex_col()
            .overflow_hidden()
            .rounded(px(radius::MD))
            .hairline(hw)
            .border_color(t.line_base)
            .bg(t.bg_primary)
            .children(self.lang.map(|lang| {
                div()
                    .px(px(space::ITEM))
                    .pt(px(space::INLINE))
                    .type_2xs()
                    .text_color(t.fg_quaternary)
                    .child(lang)
            }))
            .child(
                div()
                    .w_full()
                    .px(px(space::ITEM))
                    .py(px(space::INLINE))
                    .mono()
                    .type_xs()
                    .text_color(if self.quiet {
                        t.fg_secondary
                    } else {
                        t.fg_primary
                    })
                    .child(text),
            )
            .children(self.note.map(|note| {
                div()
                    .px(px(space::ITEM))
                    .pb(px(space::INLINE))
                    .type_2xs()
                    .text_color(t.fg_tertiary)
                    .child(note)
            }))
    }
}

/// The surface of a user message.
#[derive(IntoElement)]
pub struct Bubble {
    children: SmallVec<[AnyElement; 2]>,
}

impl Bubble {
    /// An empty bubble.
    #[must_use]
    pub fn new() -> Self {
        Self {
            children: SmallVec::new(),
        }
    }
}

impl Default for Bubble {
    fn default() -> Self {
        Self::new()
    }
}

impl gpui::ParentElement for Bubble {
    fn extend(&mut self, elements: impl IntoIterator<Item = AnyElement>) {
        self.children.extend(elements);
    }
}

impl RenderOnce for Bubble {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        div()
            .w_full()
            .px(px(space::ITEM))
            .py(px(space::INLINE))
            .rounded(px(radius::LG))
            .bg(t.bg_tertiary)
            .type_s()
            .text_color(t.fg_secondary)
            .children(self.children)
    }
}

/// One answer an approval offers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApprovalChoice {
    /// The option id echoed back to the daemon.
    pub id: SharedString,
    /// Its label.
    pub label: SharedString,
    /// How prominent it is.
    pub variant: ButtonVariant,
}

/// The card pinned above the composer while the agent waits on a decision:
/// what is asked, a preview of the subject, one button per offered option.
#[derive(IntoElement)]
pub struct ApprovalCard {
    title: SharedString,
    detail: Option<SharedString>,
    pub(crate) warning: Option<AnyElement>,
    pub(crate) input: Option<AnyElement>,
    /// The buttons keep their places but do nothing until the card is measured.
    pub(crate) measuring: bool,
    preview: Option<AnyElement>,
    field: Option<AnyElement>,
    choices: SmallVec<[(ApprovalChoice, ClickHandler); 4]>,
}

impl ApprovalCard {
    /// A card that asks `title` ("Bash wants to run a command").
    #[must_use]
    pub fn new(title: impl Into<SharedString>) -> Self {
        Self {
            title: title.into(),
            detail: None,
            warning: None,
            input: None,
            measuring: false,
            preview: None,
            field: None,
            choices: SmallVec::new(),
        }
    }

    /// A line after the title (the tool's own description).
    #[must_use]
    pub fn detail(mut self, detail: impl Into<SharedString>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    /// The subject: a code block with the command or input.
    #[must_use]
    pub fn preview(mut self, element: impl IntoElement) -> Self {
        self.preview = Some(element.into_any_element());
        self
    }

    /// A field above the buttons (the optional message to the agent).
    #[must_use]
    pub fn field(mut self, element: impl IntoElement) -> Self {
        self.field = Some(element.into_any_element());
        self
    }

    /// Adds an option button.
    #[must_use]
    pub fn choice(
        mut self,
        choice: ApprovalChoice,
        on_click: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.choices.push((choice, Box::new(on_click)));
        self
    }
}

impl RenderOnce for ApprovalCard {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        // A long label takes rows of its own: last, so that the short ones share a row.
        let mut choices: Vec<_> = self.choices.into_iter().enumerate().collect();
        choices.sort_by_key(|(_, (choice, _))| choice.label.len() > 40);
        let buttons = choices
            .into_iter()
            // The number in the id stays the place in which the choice was added.
            .map(|(ix, (choice, on_click))| {
                let mut button = Button::new((choice.id, ix), choice.label)
                    .variant(choice.variant)
                    .size(ButtonSize::Compact)
                    .disabled(self.measuring)
                    .on_click(on_click);
                button.wraps = true;
                button
            });
        let title = div().medium().truncate().text_color(t.fg_primary);
        div()
            .debug_selector(|| "approval-card".into())
            .w_full()
            .min_h_0()
            .flex()
            .flex_col()
            .gap(px(space::INLINE))
            .p(px(space::ITEM))
            .rounded(px(radius::LG))
            .hairline(hw)
            .border_color(t.line_base)
            .bg(t.bg_primary)
            .child(
                div()
                    .flex_none()
                    .flex()
                    .flex_row()
                    .items_start()
                    .gap(px(space::INLINE))
                    .type_xs()
                    .child(
                        div()
                            .flex_none()
                            .h(px(18.))
                            .flex()
                            .items_center()
                            .child(Icon::new(IconName::CircleHelp).color(t.fg_warning)),
                    )
                    .child(
                        div()
                            .min_w_0()
                            .flex_1()
                            .flex()
                            .flex_row()
                            .flex_wrap()
                            .gap_x(px(6.))
                            .child(title.child(self.title))
                            .children(
                                self.detail
                                    .map(|d| div().text_color(t.fg_tertiary).child(d)),
                            ),
                    ),
            )
            .children(self.warning)
            .children(self.preview)
            .children(self.input)
            .children(self.field)
            .child(
                div()
                    .flex_none()
                    .flex()
                    .flex_row()
                    .flex_wrap()
                    .items_center()
                    .gap(px(space::INLINE))
                    .children(buttons),
            )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_step_row_text_never_carries_a_line_break() {
        for text in ["one\ntwo", "one\r\ntwo", "one\rtwo", "one\n"] {
            assert_eq!(first_line(text.into()), "one", "{text:?}");
        }
        assert_eq!(first_line("\nlater".into()), "");
        assert_eq!(first_line("plain".into()), "plain");
    }
}
