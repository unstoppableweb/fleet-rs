//! `Dropdown`: a trigger that opens a list of choices under (or over) it, one
//! of which is the current value. It replaces a text field wherever the valid
//! answers are known: the model of a session, its thinking effort.
//!
//! * **Value.** `None` is "no choice", shown as the default row (when the
//!   dropdown has one); `Some(v)` is an option's value, or text typed into the
//!   optional custom entry, which is how an id nobody listed gets in.
//! * **Triggers.** [`DropdownStyle::Field`] is a form field (full width, in a
//!   dialog or a menu); [`DropdownStyle::Chip`] is a toolbar capsule (the
//!   composer's footer). Both end in a chevron and show the current choice.
//! * **Menu.** The shared menu surface: a check on the current row, quiet
//!   hint text at a row's end, the longer story in a tooltip. It opens on top
//!   of everything (a deferred layer), so it is not clipped by the surface it
//!   sits in, and closes on a click anywhere else, Escape (which stays inside
//!   the dropdown: an open dialog under it keeps open), or a choice.
//! * **Keys.** Up and Down move, Enter chooses, Escape closes (bound in the
//!   [`CONTEXT`], so it works wherever the dropdown sits, not only inside an
//!   overlay).
//! * **Focus.** Opening takes the keyboard; the dropdown remembers where it
//!   was and hands it back when the menu is chosen from or closed, so typing
//!   goes on where it was. A menu whose dropdown lost the keyboard to
//!   something else (a shortcut, another surface) closes with it.
//! * **Unavailable.** A dropdown that cannot be used is [disabled] with the
//!   reason, which becomes its tooltip: it never just goes grey.
//! * **Header.** A dropdown whose choices belong to one harness says which
//!   ([`Dropdown::set_header`]): the harness's mark leads the trigger and the
//!   menu opens with a `[mark] [name]` row. The header is no choice: the
//!   keyboard skips it and a click on it does nothing.
//!
//! The owner holds the options and the value and tells the dropdown through
//! the setters (they notify only when something changed, so calling them from
//! an observer does not loop); the dropdown tells the owner with
//! [`DropdownEvent::Changed`] and does **not** change its own value, so the
//! owner stays the source of truth (an action that fails leaves the old value
//! showing).
//!
//! [disabled]: Dropdown::set_disabled

use std::cell::Cell;
use std::rc::Rc;

use fleet_core::model::HarnessRef;
use gpui::{
    App, AppContext as _, Bounds, ClickEvent, Context, ElementId, Entity, EventEmitter,
    FocusHandle, Focusable, InteractiveElement as _, IntoElement, KeyBinding, MouseButton,
    MouseDownEvent, ParentElement as _, Pixels, Render, SharedString,
    StatefulInteractiveElement as _, Styled as _, Subscription, Window, actions, canvas, deferred,
    div, prelude::FluentBuilder as _, px,
};

use super::harness_mark::HarnessMark;
use super::icon::{Icon, IconName, IconSize};
use super::overlay::{MENU_ROW_HEIGHT, MenuItem, MenuSurface, menu_divider, menu_label};
use super::page_header::space;
use super::text_input::{Cancel, TextInput, TextInputEvent};
use super::tooltip::Tooltip;
use crate::theme::{Hairline as _, TextStyle as _, Theme, hairline, radius};

actions!(dropdown, [MoveUp, MoveDown, Choose]);

/// Key context of a focused dropdown.
pub const CONTEXT: &str = "Dropdown";

/// Registers the dropdown's key bindings.
pub fn bind_keys(cx: &mut gpui::App) {
    cx.bind_keys([
        KeyBinding::new("up", MoveUp, Some(CONTEXT)),
        KeyBinding::new("down", MoveDown, Some(CONTEXT)),
        KeyBinding::new("enter", Choose, Some(CONTEXT)),
        // Outside an overlay nothing else binds Escape for a focused
        // dropdown (the composer's footer).
        KeyBinding::new("escape", Cancel, Some(CONTEXT)),
    ]);
}

/// Height of a field trigger.
pub const FIELD_HEIGHT: f32 = 28.0;
/// Height of a chip trigger.
pub const CHIP_HEIGHT: f32 = 24.0;
/// Gap between the trigger and its menu.
const MENU_GAP: f32 = 4.0;
/// Most rows shown before the list scrolls.
const MAX_LIST_HEIGHT: f32 = 280.0;

/// One choice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropdownOption {
    /// What the owner gets when it is chosen.
    pub value: SharedString,
    /// The row's text.
    pub label: SharedString,
    /// Quiet text at the end of the row (an id when the label is a name).
    pub hint: Option<SharedString>,
    /// The longer description, in a tooltip.
    pub detail: Option<SharedString>,
    /// A harness mark before the label, for menus that pick a harness.
    pub harness: Option<HarnessRef>,
}

impl DropdownOption {
    /// An option whose label is its value's name.
    #[must_use]
    pub fn new(value: impl Into<SharedString>, label: impl Into<SharedString>) -> Self {
        Self {
            value: value.into(),
            label: label.into(),
            hint: None,
            detail: None,
            harness: None,
        }
    }

    /// Quiet text at the end of the row.
    #[must_use]
    pub fn hint(mut self, hint: impl Into<SharedString>) -> Self {
        self.hint = Some(hint.into());
        self
    }

    /// The description shown in a tooltip.
    #[must_use]
    pub fn detail(mut self, detail: impl Into<SharedString>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    /// Gives this choice its harness mark.
    #[must_use]
    pub fn harness(mut self, harness: HarnessRef) -> Self {
        self.harness = Some(harness);
        self
    }
}

/// What a dropdown tells its owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DropdownEvent {
    /// A row was chosen (`Some(value)`), the default row was (`None`), or a
    /// custom value was entered. The dropdown still shows the old value until
    /// the owner sets the new one.
    Changed(Option<SharedString>),
}

/// How the trigger looks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DropdownStyle {
    /// A form field: full width, 28px, the field surface.
    #[default]
    Field,
    /// A toolbar capsule: as wide as its text, 24px.
    Chip,
}

/// Which side of the trigger the menu opens on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DropdownSide {
    /// Under the trigger.
    #[default]
    Below,
    /// Over it (a control at the bottom of the window).
    Above,
}

/// The harness a dropdown's choices belong to: its mark leads the trigger, and
/// the menu's first row reads `[mark] [name]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropdownHeader {
    pub harness: HarnessRef,
    /// The harness's name, as the row says it.
    pub name: SharedString,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DefaultRow {
    label: SharedString,
    hint: Option<SharedString>,
}

struct CustomEntry {
    heading: SharedString,
    input: Entity<TextInput>,
}

/// The dropdown entity.
pub struct Dropdown {
    id: ElementId,
    options: Vec<DropdownOption>,
    value: Option<SharedString>,
    trigger_choice: Option<DropdownOption>,
    default_row: Option<DefaultRow>,
    custom: Option<CustomEntry>,
    custom_enabled: bool,
    style: DropdownStyle,
    side: DropdownSide,
    menu_width: f32,
    leading: Option<IconName>,
    mono: bool,
    disabled: Option<SharedString>,
    footer: Option<SharedString>,
    warning: Option<SharedString>,
    header: Option<DropdownHeader>,
    open: bool,
    highlight: usize,
    trigger_bounds: Rc<Cell<Bounds<Pixels>>>,
    focus: FocusHandle,
    /// Where the keyboard was when the menu opened, to hand it back to.
    restore: Option<FocusHandle>,
    /// The menu went away while this dropdown held the keyboard: the next
    /// render (which has the window) gives it back.
    release: bool,
    subs: Vec<Subscription>,
}

impl EventEmitter<DropdownEvent> for Dropdown {}

impl Focusable for Dropdown {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl Dropdown {
    /// A closed dropdown with no options. `id` must be unique among the
    /// dropdowns on screen.
    pub fn new(id: impl Into<ElementId>, cx: &mut Context<'_, Self>) -> Self {
        Self {
            id: id.into(),
            options: Vec::new(),
            value: None,
            trigger_choice: None,
            default_row: None,
            custom: None,
            custom_enabled: true,
            style: DropdownStyle::Field,
            side: DropdownSide::Below,
            menu_width: 240.0,
            leading: None,
            mono: false,
            disabled: None,
            footer: None,
            warning: None,
            header: None,
            open: false,
            highlight: 0,
            trigger_bounds: Rc::new(Cell::new(Bounds::default())),
            focus: cx.focus_handle(),
            restore: None,
            release: false,
            subs: Vec::new(),
        }
    }

    /// Sets the trigger style.
    #[must_use]
    pub const fn style(mut self, style: DropdownStyle) -> Self {
        self.style = style;
        self
    }

    /// Sets the side the menu opens on.
    #[must_use]
    pub const fn side(mut self, side: DropdownSide) -> Self {
        self.side = side;
        self
    }

    /// Sets the menu width in px.
    #[must_use]
    pub const fn menu_width(mut self, width: f32) -> Self {
        self.menu_width = width;
        self
    }

    /// A glyph before the trigger's text.
    #[must_use]
    pub const fn leading(mut self, icon: IconName) -> Self {
        self.leading = Some(icon);
        self
    }

    /// The trigger's text is an identifier.
    #[must_use]
    pub const fn mono(mut self) -> Self {
        self.mono = true;
        self
    }

    /// Adds a first row for "no choice", reading `label`.
    #[must_use]
    pub fn with_default_row(mut self, label: impl Into<SharedString>) -> Self {
        self.default_row = Some(DefaultRow {
            label: label.into(),
            hint: None,
        });
        self
    }

    /// Adds a text entry under the options, for a value nobody listed. Enter
    /// in it chooses the text.
    #[must_use]
    pub fn with_custom_entry(
        mut self,
        heading: impl Into<SharedString>,
        placeholder: &str,
        cx: &mut Context<'_, Self>,
    ) -> Self {
        let input = cx.new(|cx| {
            let mut input = TextInput::single_line(cx);
            input.set_placeholder(placeholder.to_owned(), cx);
            input
        });
        self.subs.push(cx.subscribe(
            &input,
            |this, input, event: &TextInputEvent, cx| match event {
                TextInputEvent::Submit if this.custom_enabled => {
                    let text = input.read(cx).text().trim().to_owned();
                    if !text.is_empty() {
                        input.update(cx, TextInput::clear);
                        this.choose(Some(text.into()), cx);
                    }
                }
                TextInputEvent::Cancel => this.close(cx),
                TextInputEvent::Changed | TextInputEvent::Submit => {}
            },
        ));
        self.custom = Some(CustomEntry {
            heading: heading.into(),
            input,
        });
        self
    }

    // -- state the owner sets ---------------------------------------------------

    /// Shows the custom entry when enabled. Disabling it closes an open menu.
    pub fn set_custom_entry_enabled(&mut self, enabled: bool, cx: &mut Context<'_, Self>) {
        if self.custom_enabled != enabled {
            self.custom_enabled = enabled;
            if !enabled {
                self.close(cx);
            }
            cx.notify();
        }
    }

    /// Replaces the options.
    pub fn set_options(&mut self, options: Vec<DropdownOption>, cx: &mut Context<'_, Self>) {
        if self.options != options {
            self.options = options;
            cx.notify();
        }
    }

    /// Sets the current value (`None`: the default row).
    pub fn set_value(&mut self, value: Option<SharedString>, cx: &mut Context<'_, Self>) {
        if self.value != value {
            self.value = value;
            cx.notify();
        }
    }

    /// Says what the default row stands for (`Opus` for "Default").
    pub fn set_default_hint(&mut self, hint: Option<SharedString>, cx: &mut Context<'_, Self>) {
        if let Some(row) = &mut self.default_row
            && row.hint != hint
        {
            row.hint = hint;
            cx.notify();
        }
    }

    /// Makes the dropdown unusable, with the reason (its tooltip); `None`
    /// makes it usable again. Disabling closes an open menu.
    pub fn set_disabled(&mut self, reason: Option<SharedString>, cx: &mut Context<'_, Self>) {
        if self.disabled != reason {
            if reason.is_some() {
                self.close(cx);
            }
            self.disabled = reason;
            cx.notify();
        }
    }

    /// A quiet line at the bottom of the menu ("Applies at the next turn").
    pub fn set_footer(&mut self, footer: Option<SharedString>, cx: &mut Context<'_, Self>) {
        if self.footer != footer {
            self.footer = footer;
            cx.notify();
        }
    }

    /// Names the harness the choices belong to (`None`: no header).
    pub fn set_header(&mut self, header: Option<DropdownHeader>, cx: &mut Context<'_, Self>) {
        if self.header != header {
            self.header = header;
            cx.notify();
        }
    }

    /// Shows the current choice in the trigger even when it is not offered in the menu.
    pub fn set_trigger_choice(&mut self, choice: DropdownOption, cx: &mut Context<'_, Self>) {
        self.set_value(Some(choice.value.clone()), cx);
        if self.trigger_choice.as_ref() != Some(&choice) {
            self.trigger_choice = Some(choice);
            cx.notify();
        }
    }

    /// Shows a warning above the choices. It does not take keyboard focus.
    pub fn set_warning(&mut self, warning: Option<SharedString>, cx: &mut Context<'_, Self>) {
        if self.warning != warning {
            self.warning = warning;
            cx.notify();
        }
    }

    // -- reading ----------------------------------------------------------------

    /// The current value.
    #[must_use]
    pub const fn value(&self) -> Option<&SharedString> {
        self.value.as_ref()
    }

    /// Whether the menu is open.
    #[must_use]
    pub const fn is_open(&self) -> bool {
        self.open
    }

    /// Whether the dropdown cannot be used, and why.
    #[must_use]
    pub const fn disabled(&self) -> Option<&SharedString> {
        self.disabled.as_ref()
    }

    /// What the trigger reads: the current option's label, the default row's
    /// label, or the raw custom value.
    #[must_use]
    pub fn trigger_text(&self) -> SharedString {
        if let Some(choice) = &self.trigger_choice {
            return choice.label.clone();
        }
        match &self.value {
            Some(v) => self
                .options
                .iter()
                .find(|o| o.value == *v)
                .map_or_else(|| v.clone(), |o| o.label.clone()),
            None => self
                .default_row
                .as_ref()
                .map_or_else(|| SharedString::from("Choose"), |d| d.label.clone()),
        }
    }

    /// Rows the keyboard walks: the default row (if any), then the options.
    fn row_count(&self) -> usize {
        row_count(self.default_row.is_some(), &self.options)
    }

    /// The value row `ix` stands for.
    fn row_value(&self, ix: usize) -> Option<Row> {
        row_value(self.default_row.is_some(), &self.options, ix)
    }

    /// Row index of the current value, for the highlight to start on.
    fn current_row(&self) -> usize {
        row_of(
            self.default_row.is_some(),
            &self.options,
            self.value.as_ref(),
        )
    }

    // -- opening, closing, choosing ---------------------------------------------

    /// Opens the menu (no-op when disabled).
    pub fn open(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) {
        if self.disabled.is_some() || self.open {
            return;
        }
        self.open = true;
        self.highlight = self.current_row();
        if !self.focus.contains_focused(window, cx) {
            self.restore = window.focused(cx);
        }
        window.focus(&self.focus, cx);
        cx.notify();
    }

    /// Closes the menu and gives the keyboard back to where it was.
    pub fn close(&mut self, cx: &mut Context<'_, Self>) {
        if self.open {
            self.open = false;
            self.release = true;
            cx.notify();
        }
    }

    /// Closes the menu and hands the keyboard back now (the caller has the
    /// window).
    fn dismiss(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) {
        self.close(cx);
        self.hand_back(window, cx);
    }

    /// Gives the keyboard back to where it was before the menu opened, if
    /// this dropdown still holds it (nothing else took it meanwhile).
    fn hand_back(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) {
        self.release = false;
        let back = self.restore.take();
        if self.focus.contains_focused(window, cx) {
            match back {
                Some(handle) => window.focus(&handle, cx),
                None => window.blur(cx),
            }
        }
    }

    fn toggle(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) {
        if self.open {
            self.dismiss(window, cx);
        } else {
            self.open(window, cx);
        }
    }

    fn choose(&mut self, value: Option<SharedString>, cx: &mut Context<'_, Self>) {
        self.open = false;
        self.release = true;
        cx.emit(DropdownEvent::Changed(value));
        cx.notify();
    }

    /// A choice made with the pointer or the keyboard: the owner hears it and
    /// the keyboard goes back to where it was.
    fn pick(
        &mut self,
        value: Option<SharedString>,
        window: &mut Window,
        cx: &mut Context<'_, Self>,
    ) {
        self.choose(value, cx);
        self.hand_back(window, cx);
    }

    fn move_highlight(&mut self, delta: isize, cx: &mut Context<'_, Self>) {
        let count = self.row_count();
        if count == 0 {
            return;
        }
        self.highlight = step(self.highlight, delta, count);
        cx.notify();
    }

    fn choose_highlighted(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) {
        match self.row_value(self.highlight) {
            Some(Row::Default) => self.pick(None, window, cx),
            Some(Row::Value(value)) => self.pick(Some(value), window, cx),
            None => {}
        }
    }

    // -- drawing ----------------------------------------------------------------

    fn trigger(&self, window: &Window, cx: &mut Context<'_, Self>) -> impl IntoElement + use<> {
        let t = *cx.global::<Theme>();
        let hw = hairline(window);
        let disabled = self.disabled.clone();
        let usable = disabled.is_none();
        let ink = if usable { t.fg_primary } else { t.fg_disabled };
        let bounds = Rc::clone(&self.trigger_bounds);
        let chip = self.style == DropdownStyle::Chip;
        let text = self.trigger_text();
        let leading_ink = if usable { t.fg_tertiary } else { t.fg_disabled };
        div()
            .id(self.id.clone())
            .debug_selector(|| self.id.to_string())
            .relative()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(space::TIGHT + 2.))
            .hairline(hw)
            .type_xs()
            .text_color(ink)
            .when(self.mono, crate::theme::TextStyle::mono)
            .when(chip, |d| {
                d.flex_none()
                    .h(px(CHIP_HEIGHT))
                    .px(px(10.))
                    .rounded_full()
                    .border_color(t.line_secondary)
            })
            .when(!chip, |d| {
                d.w_full()
                    .h(px(FIELD_HEIGHT))
                    .px(px(space::INLINE))
                    .rounded(px(radius::MD))
                    .bg(t.bg_primary)
                    .border_color(if self.open {
                        t.line_focus
                    } else {
                        t.line_secondary
                    })
            })
            .when(usable, |d| {
                let hover = t.bg_subtle;
                d.cursor_pointer().hover(move |s| s.bg(hover))
            })
            .when(!usable, gpui::Styled::cursor_not_allowed)
            .when_some(self.leading, |d, icon| {
                d.child(Icon::new(icon).size(IconSize::Xs).color(leading_ink))
            })
            .when_some(self.header.as_ref(), |d, header| {
                d.child(HarnessMark::new(&header.harness).ended(!usable))
            })
            .when_some(
                self.trigger_choice
                    .as_ref()
                    .and_then(|choice| choice.harness.as_ref()),
                |d, harness| d.child(HarnessMark::new(harness).ended(!usable)),
            )
            .child(div().min_w_0().flex_1().truncate().child(text))
            .child(
                Icon::new(IconName::ChevronDown)
                    .size(IconSize::Xs)
                    .color(if usable {
                        t.fg_quaternary
                    } else {
                        t.fg_disabled
                    }),
            )
            // The trigger's own bounds, so a press on it is not also "a click
            // outside the menu".
            .child(
                canvas(move |b, _, _| bounds.set(b), |_, (), _, _| {})
                    .absolute()
                    .size_full(),
            )
            .when_some(disabled, |d, reason| d.tooltip(Tooltip::text(reason)))
            .on_click(cx.listener(|this, _: &ClickEvent, window, cx| this.toggle(window, cx)))
    }

    fn menu(&self, window: &Window, cx: &mut Context<'_, Self>) -> impl IntoElement + use<> {
        let t = *cx.global::<Theme>();
        let mut rows = div()
            .id((self.id.clone(), "rows"))
            .flex()
            .flex_col()
            .max_h(px(MAX_LIST_HEIGHT))
            .overflow_y_scroll();
        let offset = usize::from(self.default_row.is_some());
        if let Some(row) = &self.default_row {
            let mut item = MenuItem::new((self.id.clone(), "default"), row.label.clone())
                .selected(self.value.is_none())
                .highlighted(self.highlight == 0)
                .on_click(cx.listener(|this, _: &ClickEvent, window, cx| {
                    this.pick(None, window, cx);
                }));
            if let Some(hint) = &row.hint {
                item = item.hint(hint.clone());
            }
            rows = rows.child(item);
        }
        for (ix, option) in self.options.iter().enumerate() {
            let value = option.value.clone();
            let mut item = MenuItem::new(
                (self.id.clone(), SharedString::from(format!("option-{ix}"))),
                option.label.clone(),
            )
            .selected(self.value.as_ref() == Some(&option.value))
            .highlighted(self.highlight == ix + offset)
            .on_click(cx.listener(move |this, _: &ClickEvent, window, cx| {
                this.pick(Some(value.clone()), window, cx);
            }));
            if let Some(hint) = &option.hint {
                item = item.hint(hint.clone());
            }
            if let Some(detail) = &option.detail {
                item = item.tooltip(detail.clone());
            }
            if let Some(harness) = &option.harness {
                item = item.leading(HarnessMark::new(harness));
            }
            rows = rows.child(item);
        }
        let mut menu = MenuSurface::new(self.menu_width);
        if let Some(header) = &self.header {
            menu = menu.child(header_row(header, cx));
        }
        if let Some(warning) = &self.warning {
            menu = menu.child(
                div()
                    .px(px(space::INLINE))
                    .py(px(space::TIGHT))
                    .type_xs()
                    .text_color(t.fg_warning)
                    .child(warning.clone()),
            );
        }
        menu = menu.child(rows);
        // A value typed in earlier is not an option: show it as the current
        // one so the check has somewhere to be.
        if self.trigger_choice.is_none()
            && let Some(v) = &self.value
            && !self.options.iter().any(|o| o.value == *v)
        {
            menu = menu.child(
                MenuItem::new((self.id.clone(), "custom-current"), v.clone())
                    .selected(true)
                    .hint("typed"),
            );
        }
        if self.custom_enabled
            && let Some(custom) = &self.custom
        {
            let focused = custom.input.focus_handle(cx).is_focused(window);
            menu = menu
                .child(menu_divider(window, cx))
                .child(menu_label(custom.heading.clone(), cx))
                .child(
                    div().px(px(space::INLINE)).pb(px(space::INLINE)).child(
                        super::form::Field::new(custom.input.clone())
                            .mono()
                            .focused(focused),
                    ),
                );
        }
        if let Some(footer) = &self.footer {
            menu = menu.child(
                div()
                    .px(px(space::INLINE))
                    .pt(px(space::TIGHT))
                    .pb(px(space::TIGHT))
                    .type_2xs()
                    .text_color(t.fg_quaternary)
                    .child(footer.clone()),
            );
        }
        menu
    }
}

impl Dropdown {
    /// Settles the keyboard before drawing: an open menu whose dropdown lost
    /// the keyboard to something else closes (and does not take it back); a
    /// menu that just went away hands it back to where it came from.
    fn settle_focus(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) {
        if self.open && !self.focus.contains_focused(window, cx) {
            self.open = false;
            self.restore = None;
        }
        if self.release {
            self.hand_back(window, cx);
        }
    }
}

impl Render for Dropdown {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        self.settle_focus(window, cx);
        let chip = self.style == DropdownStyle::Chip;
        let trigger_height = if chip { CHIP_HEIGHT } else { FIELD_HEIGHT };
        let trigger_bounds = Rc::clone(&self.trigger_bounds);
        let popup = self.open.then(|| {
            let menu = self.menu(window, cx);
            deferred(
                div()
                    .absolute()
                    .left_0()
                    .when(self.side == DropdownSide::Below, |d| {
                        d.top(px(trigger_height + MENU_GAP))
                    })
                    .when(self.side == DropdownSide::Above, |d| {
                        d.bottom(px(trigger_height + MENU_GAP))
                    })
                    // A press anywhere else closes the menu, but a press on
                    // the trigger is its own toggle.
                    .on_mouse_down_out(cx.listener(
                        move |this, event: &MouseDownEvent, window, cx| {
                            if !trigger_bounds.get().contains(&event.position) {
                                this.dismiss(window, cx);
                            }
                        },
                    ))
                    .on_mouse_down(MouseButton::Left, |_, _, cx| cx.stop_propagation())
                    .child(menu),
            )
            .with_priority(1)
        });
        div()
            .key_context(CONTEXT)
            .track_focus(&self.focus)
            .on_action(cx.listener(|this, _: &Cancel, window, cx| {
                // Escape belongs to the open menu; with none open it goes on
                // to whatever dialog this sits in.
                if this.open {
                    this.dismiss(window, cx);
                } else {
                    cx.propagate();
                }
            }))
            .on_action(cx.listener(|this, _: &MoveUp, _, cx| this.move_highlight(-1, cx)))
            .on_action(cx.listener(|this, _: &MoveDown, window, cx| {
                if this.open {
                    this.move_highlight(1, cx);
                } else {
                    this.open(window, cx);
                }
            }))
            .on_action(cx.listener(|this, _: &Choose, window, cx| {
                if this.open {
                    this.choose_highlighted(window, cx);
                } else {
                    this.open(window, cx);
                }
            }))
            .relative()
            .when(!chip, gpui::Styled::w_full)
            .when(chip, gpui::Styled::flex_none)
            .child(self.trigger(window, cx))
            .children(popup)
    }
}

/// Rows the keyboard walks: the default row (if any), then the options.
fn row_count(has_default: bool, options: &[DropdownOption]) -> usize {
    usize::from(has_default) + options.len()
}

/// What a menu row stands for.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Row {
    /// The default row: no value of its own.
    Default,
    /// An option.
    Value(SharedString),
}

/// The row `ix` stands for, if there is one.
fn row_value(has_default: bool, options: &[DropdownOption], ix: usize) -> Option<Row> {
    let offset = usize::from(has_default);
    if ix < offset {
        return Some(Row::Default);
    }
    options
        .get(ix - offset)
        .map(|o| Row::Value(o.value.clone()))
}

/// The row of `value` (the default row for `None`, row 0 for a value that is
/// not listed).
fn row_of(has_default: bool, options: &[DropdownOption], value: Option<&SharedString>) -> usize {
    let offset = usize::from(has_default);
    value.map_or(0, |v| {
        options
            .iter()
            .position(|o| o.value == *v)
            .map_or(0, |ix| ix + offset)
    })
}

/// `highlight` moved by `delta`, kept within `count` rows (no wrap-around).
fn step(highlight: usize, delta: isize, count: usize) -> usize {
    highlight
        .saturating_add_signed(delta)
        .min(count.saturating_sub(1))
}

/// The menu's first row: the harness's mark and name. It is not one of the
/// rows the keyboard walks (those are counted without it) and has no click.
fn header_row(header: &DropdownHeader, cx: &App) -> impl IntoElement + use<> {
    let t = *cx.global::<Theme>();
    div()
        .flex()
        .flex_row()
        .items_center()
        .gap(px(space::INLINE))
        .h(px(MENU_ROW_HEIGHT))
        .px(px(space::INLINE))
        .type_xs()
        .medium()
        .text_color(t.fg_primary)
        .child(HarnessMark::new(&header.harness))
        .child(header.name.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options() -> Vec<DropdownOption> {
        vec![
            DropdownOption::new("opus", "Opus"),
            DropdownOption::new("sonnet", "Sonnet"),
        ]
    }

    #[test]
    fn the_default_row_comes_first_and_counts() {
        assert_eq!(row_count(true, &options()), 3);
        assert_eq!(row_count(false, &options()), 2);
        assert_eq!(row_value(true, &options(), 0), Some(Row::Default));
        assert_eq!(
            row_value(true, &options(), 1),
            Some(Row::Value("opus".into()))
        );
        assert_eq!(
            row_value(false, &options(), 0),
            Some(Row::Value("opus".into()))
        );
        assert_eq!(row_value(true, &options(), 3), None);
    }

    #[test]
    fn the_highlight_starts_on_the_current_value() {
        let sonnet: SharedString = "sonnet".into();
        assert_eq!(row_of(true, &options(), None), 0);
        assert_eq!(row_of(true, &options(), Some(&sonnet)), 2);
        assert_eq!(row_of(false, &options(), Some(&sonnet)), 1);
        // A typed-in value is not a row: the list starts at the top.
        let typed: SharedString = "my-model".into();
        assert_eq!(row_of(true, &options(), Some(&typed)), 0);
    }

    #[test]
    fn the_highlight_stops_at_the_ends() {
        assert_eq!(step(0, -1, 3), 0);
        assert_eq!(step(0, 1, 3), 1);
        assert_eq!(step(2, 1, 3), 2);
        assert_eq!(step(1, -1, 3), 0);
    }
}
