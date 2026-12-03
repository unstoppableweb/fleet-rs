//! The managed MCP server's dialogs: add or edit one, and confirm a removal.
//!
//! Each is an entity that emits [`DismissEvent`] when it is done; the
//! workspace places it and drops it. What the user types is held by
//! [`McpForm`] (pure, tested in the model, which also says what is wrong with
//! it); the daemon's answer arrives through [`AppState::mcp`], which this view
//! only watches. A refusal stays in the dialog with the fields intact; a save
//! closes it and the page shows the outcome.
//!
//! A secret value is typed into a masked field and is write-only: on submit
//! it leaves with the save request and every masked field is emptied at once,
//! so no typed value stays in the view or the form; closing the dialog
//! forgets them too.

use fleet_core::mcp_servers::{CallbackHost, McpServerEntry};
use gpui::{
    AnyElement, AppContext as _, Context, DismissEvent, Entity, EventEmitter, FocusHandle,
    Focusable, InteractiveElement as _, IntoElement, ParentElement as _, Render, SharedString,
    StatefulInteractiveElement as _, Styled as _, Subscription, Window, div, px,
};

use crate::actions::OVERLAY_CONTEXT;
use crate::model::{
    McpAuthKind, McpForm, McpFormErrors, PairList, SlotField, SlotKey, SlotMode, TransportKind,
};
use crate::state::AppState;
use crate::theme::{TextStyle as _, Theme};
use crate::ui::text_input::Cancel;
use crate::ui::{
    Button, ButtonSize, ButtonVariant, Checkbox, Choice, Dialog, Field, Icon, IconName, InlineNote,
    NoteTone, Notice, NoticeIntent, TextInput, TextInputEvent, space,
};

/// Width of the form.
const WIDTH: f32 = 560.0;
/// The dialog's title, subtitle, notices and buttons around the fields, plus
/// the room kept above and below the dialog.
const CHROME: f32 = 280.0;
/// The fields scroll within the window's height less [`CHROME`], at least
/// this tall...
const BODY_MIN_HEIGHT: f32 = 320.0;
/// ...and at most this tall (a whole OAuth server fits).
const BODY_MAX_HEIGHT: f32 = 960.0;
/// The placeholder of a slot's reference field.
const REFERENCE_HINT: &str = "env:NAME, file:PATH or keychain:SERVICE/ACCOUNT";

fn input(placeholder: &str, text: &str, cx: &mut gpui::App) -> Entity<TextInput> {
    cx.new(|cx| {
        let mut input = TextInput::single_line(cx);
        input.set_placeholder(placeholder.to_owned(), cx);
        input.set_text(text, cx);
        input
    })
}

/// An argument's field: one argument, Shift+Enter for a line break in it.
fn arg_input(text: &str, cx: &mut gpui::App) -> Entity<TextInput> {
    cx.new(|cx| {
        let mut input = TextInput::multi_line(4, cx);
        input.set_placeholder("Argument".to_owned(), cx);
        input.set_text(text, cx);
        input
    })
}

const fn value_hint(stored: bool) -> &'static str {
    if stored {
        "Stored by fleet: type to replace"
    } else {
        "Not set"
    }
}

/// The two fields of one secret slot: a masked value, or a reference.
struct SlotInputs {
    value: Entity<TextInput>,
    reference: Entity<TextInput>,
}

impl SlotInputs {
    fn new(form: &McpForm, key: SlotKey, cx: &mut gpui::App) -> Self {
        let (stored, reference) = form
            .slot(key)
            .map_or((false, ""), |s| (s.stored(), s.reference.as_str()));
        let value = input(value_hint(stored), "", cx);
        value.update(cx, |i, cx| i.set_masked(true, cx));
        Self {
            value,
            reference: input(REFERENCE_HINT, reference, cx),
        }
    }
}

/// A variable or header row: its name and its slot.
struct PairRow {
    key: Entity<TextInput>,
    slot: SlotInputs,
}

/// The dialog behind **Add server** and a server's pencil.
pub(super) struct McpFormDialog {
    state: Entity<AppState>,
    form: McpForm,
    name: Entity<TextInput>,
    description: Entity<TextInput>,
    command: Entity<TextInput>,
    /// One field per argument, so each keeps exactly what it holds.
    args: Vec<Entity<TextInput>>,
    url: Entity<TextInput>,
    scopes: Entity<TextInput>,
    client_id: Entity<TextInput>,
    port: Entity<TextInput>,
    path: Entity<TextInput>,
    env: Vec<PairRow>,
    headers: Vec<PairRow>,
    bearer: SlotInputs,
    client_secret: SlotInputs,
    /// The save this dialog started and waits for.
    waiting: Option<u64>,
    /// Whether that save carried typed values (a refusal asks for them again).
    sent_values: bool,
    error: Option<String>,
    focus: FocusHandle,
    /// Kept alive for the events of the inputs and the state.
    subs: Vec<Subscription>,
}

impl EventEmitter<DismissEvent> for McpFormDialog {}

impl Focusable for McpFormDialog {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl McpFormDialog {
    /// The dialog for the form staged in the state.
    pub(super) fn new(state: &Entity<AppState>, cx: &mut Context<'_, Self>) -> Self {
        let form = state
            .update(cx, |s, _| s.mcp.take_form())
            .unwrap_or_else(|| McpForm::new(Vec::new()));
        let name = input("github", &form.name, cx);
        if form.editing().is_some() {
            name.update(cx, |i, cx| i.set_disabled(true, cx));
        }
        let args = form.args.iter().map(|a| arg_input(a, cx)).collect();
        let env = Self::rows_of(&form, PairList::Env, cx);
        let headers = Self::rows_of(&form, PairList::Headers, cx);
        let mut this = Self {
            state: state.clone(),
            description: input("What it gives an agent", &form.description, cx),
            command: input("npx", &form.command, cx),
            url: input("https://mcp.example.com/mcp", &form.url, cx),
            scopes: input("read write", &form.scopes, cx),
            client_id: input("Only if the provider gave you one", &form.client_id, cx),
            port: input("3118", &form.callback_port, cx),
            path: input("/callback", &form.callback_path, cx),
            bearer: SlotInputs::new(&form, SlotKey::Bearer, cx),
            client_secret: SlotInputs::new(&form, SlotKey::ClientSecret, cx),
            name,
            args,
            env,
            headers,
            form,
            waiting: None,
            sent_values: false,
            error: None,
            focus: cx.focus_handle(),
            subs: Vec::new(),
        };
        let mut subs = vec![cx.observe(state, |this, _, cx| {
            this.settle(cx);
            cx.notify();
        })];
        for field in this.inputs() {
            subs.push(Self::watch(&field, cx));
        }
        this.subs = subs;
        this
    }

    /// Every text field of the dialog, masked ones included.
    fn inputs(&self) -> Vec<Entity<TextInput>> {
        let mut all = vec![
            self.name.clone(),
            self.description.clone(),
            self.command.clone(),
            self.url.clone(),
            self.scopes.clone(),
            self.client_id.clone(),
            self.port.clone(),
            self.path.clone(),
        ];
        for slot in self.slots() {
            all.push(slot.value.clone());
            all.push(slot.reference.clone());
        }
        all.extend(self.env.iter().chain(&self.headers).map(|r| r.key.clone()));
        all.extend(self.args.iter().cloned());
        all
    }

    fn slots(&self) -> impl Iterator<Item = &SlotInputs> {
        self.env
            .iter()
            .chain(&self.headers)
            .map(|r| &r.slot)
            .chain([&self.bearer, &self.client_secret])
    }

    fn watch(input: &Entity<TextInput>, cx: &mut Context<'_, Self>) -> Subscription {
        cx.subscribe(input, |this, _, event: &TextInputEvent, cx| match event {
            TextInputEvent::Submit => this.submit(cx),
            TextInputEvent::Cancel => this.cancel(cx),
            TextInputEvent::Changed => {
                this.read_fields(cx);
                cx.notify();
            }
        })
    }

    fn rows_of(form: &McpForm, list: PairList, cx: &mut Context<'_, Self>) -> Vec<PairRow> {
        let len = match list {
            PairList::Env => form.env.len(),
            PairList::Headers => form.headers.len(),
        };
        (0..len)
            .map(|ix| Self::new_row(form, list, ix, cx))
            .collect()
    }

    fn new_row(form: &McpForm, list: PairList, ix: usize, cx: &mut Context<'_, Self>) -> PairRow {
        let (key, placeholder, slot) = match list {
            PairList::Env => (form.env.get(ix), "API_KEY", SlotKey::Env(ix)),
            PairList::Headers => (form.headers.get(ix), "X-Api-Key", SlotKey::Header(ix)),
        };
        PairRow {
            key: input(placeholder, key.map_or("", |p| p.key.as_str()), cx),
            slot: SlotInputs::new(form, slot, cx),
        }
    }

    /// The field to focus when the dialog opens.
    #[must_use]
    pub(super) fn first_focus(&self, cx: &gpui::App) -> FocusHandle {
        if self.form.editing().is_some() {
            self.description.focus_handle(cx)
        } else {
            self.name.focus_handle(cx)
        }
    }

    /// Copies what the inputs hold into the form.
    fn read_fields(&mut self, cx: &mut Context<'_, Self>) {
        let read = |input: &Entity<TextInput>| input.read(cx).text().to_owned();
        let f = &mut self.form;
        if f.editing().is_none() {
            f.name = read(&self.name);
        }
        f.description = read(&self.description);
        f.command = read(&self.command);
        f.args = self.args.iter().map(read).collect();
        f.url = read(&self.url);
        f.scopes = read(&self.scopes);
        f.client_id = read(&self.client_id);
        f.callback_port = read(&self.port);
        f.callback_path = read(&self.path);
        let mut slots: Vec<(SlotKey, &SlotInputs)> = vec![
            (SlotKey::Bearer, &self.bearer),
            (SlotKey::ClientSecret, &self.client_secret),
        ];
        // A stored row renamed away from (or back to) its name changes hint.
        let mut renamed = Vec::new();
        for (ix, row) in self.env.iter().enumerate() {
            if f.set_key(PairList::Env, ix, row.key.read(cx).text()) {
                renamed.push(SlotKey::Env(ix));
            }
            slots.push((SlotKey::Env(ix), &row.slot));
        }
        for (ix, row) in self.headers.iter().enumerate() {
            if f.set_key(PairList::Headers, ix, row.key.read(cx).text()) {
                renamed.push(SlotKey::Header(ix));
            }
            slots.push((SlotKey::Header(ix), &row.slot));
        }
        for (key, inputs) in slots {
            f.set_value(key, inputs.value.read(cx).text());
            f.set_reference(key, inputs.reference.read(cx).text());
        }
        self.error = None;
        for key in renamed {
            self.show_stored(key, cx);
        }
    }

    fn slot_inputs(&self, key: SlotKey) -> Option<&SlotInputs> {
        match key {
            SlotKey::Env(ix) => self.env.get(ix).map(|r| &r.slot),
            SlotKey::Header(ix) => self.headers.get(ix).map(|r| &r.slot),
            SlotKey::Bearer => Some(&self.bearer),
            SlotKey::ClientSecret => Some(&self.client_secret),
        }
    }

    /// Has the slot's value field say whether fleet holds its value.
    fn show_stored(&self, key: SlotKey, cx: &mut Context<'_, Self>) {
        let stored = self.form.slot(key).is_some_and(SlotField::stored);
        if let Some(value) = self.slot_inputs(key).map(|s| s.value.clone()) {
            value.update(cx, |i, cx| i.set_placeholder(value_hint(stored), cx));
        }
    }

    /// Empties every masked field (the form drops its values separately).
    fn clear_values(&self, cx: &mut Context<'_, Self>) {
        let values: Vec<Entity<TextInput>> = self.slots().map(|s| s.value.clone()).collect();
        for value in values {
            value.update(cx, TextInput::clear);
        }
    }

    fn cancel(&mut self, cx: &mut Context<'_, Self>) {
        self.form.forget_values();
        self.clear_values(cx);
        cx.emit(DismissEvent);
    }

    fn add_row(&mut self, list: PairList, cx: &mut Context<'_, Self>) {
        self.form.add_pair(list);
        let ix = match list {
            PairList::Env => self.env.len(),
            PairList::Headers => self.headers.len(),
        };
        let row = Self::new_row(&self.form, list, ix, cx);
        for field in [
            row.key.clone(),
            row.slot.value.clone(),
            row.slot.reference.clone(),
        ] {
            let sub = Self::watch(&field, cx);
            self.subs.push(sub);
        }
        match list {
            PairList::Env => self.env.push(row),
            PairList::Headers => self.headers.push(row),
        }
        cx.notify();
    }

    fn add_arg(&mut self, cx: &mut Context<'_, Self>) {
        let arg = arg_input("", cx);
        let sub = Self::watch(&arg, cx);
        self.subs.push(sub);
        self.args.push(arg);
        self.form.args.push(String::new());
        cx.notify();
    }

    fn remove_arg(&mut self, ix: usize, cx: &mut Context<'_, Self>) {
        if ix < self.args.len() {
            self.args.remove(ix);
            self.form.args.remove(ix);
            cx.notify();
        }
    }

    fn remove_row(&mut self, list: PairList, ix: usize, cx: &mut Context<'_, Self>) {
        let rows = match list {
            PairList::Env => &mut self.env,
            PairList::Headers => &mut self.headers,
        };
        if ix < rows.len() {
            rows.remove(ix);
            self.form.remove_pair(list, ix);
            self.error = None;
            cx.notify();
        }
    }

    /// **Clear** of a stored value: the save deletes what fleet holds.
    fn clear_stored(&mut self, key: SlotKey, cx: &mut Context<'_, Self>) {
        self.form.clear_value(key);
        if let Some(value) = self.slot_inputs(key).map(|s| s.value.clone()) {
            value.update(cx, TextInput::clear);
        }
        self.show_stored(key, cx);
        cx.notify();
    }

    fn busy(&self, cx: &Context<'_, Self>) -> bool {
        self.waiting.is_some() || self.state.read(cx).mcp.is_busy()
    }

    fn submit(&mut self, cx: &mut Context<'_, Self>) {
        self.read_fields(cx);
        // An unchanged edit sends nothing; an empty add shows what it needs.
        if self.busy(cx) || (self.form.editing().is_some() && !self.form.dirty()) {
            return;
        }
        match self.form.submit() {
            Err(_) => cx.notify(),
            Ok(save) => {
                self.sent_values = !save.secrets.is_empty();
                // The values left with `save`; none may stay on screen.
                self.clear_values(cx);
                self.waiting = self.state.update(cx, |s, cx| s.save_mcp_server(save, cx));
                cx.notify();
            }
        }
    }

    /// Takes the daemon's answer to the save this dialog started, if it came.
    fn settle(&mut self, cx: &mut Context<'_, Self>) {
        let Some(id) = self.waiting else { return };
        let finished = self.state.read(cx).mcp.outcome_of(id).cloned();
        let Some(finished) = finished else { return };
        self.waiting = None;
        match finished.outcome {
            Ok(_) => cx.emit(DismissEvent),
            Err(reason) => {
                // Said here, with the fields intact, and not again on the page.
                self.state.update(cx, AppState::dismiss_mcp_outcome);
                self.read_fields(cx);
                if let Some(entry) = finished.stored {
                    self.save_onto(&entry, cx);
                }
                self.error = Some(if self.sent_values {
                    format!(
                        "{}. fleet did not keep the values you typed: type them again.",
                        reason.trim_end_matches('.')
                    )
                } else {
                    reason
                });
            }
        }
    }

    /// A save stored the config but not every value: the next save replaces
    /// that revision, and each slot shows whether fleet now holds its value.
    fn save_onto(&mut self, entry: &McpServerEntry, cx: &mut Context<'_, Self>) {
        self.form.rebase(entry);
        self.name.update(cx, |i, cx| i.set_disabled(true, cx));
        let keys: Vec<SlotKey> = (0..self.env.len())
            .map(SlotKey::Env)
            .chain((0..self.headers.len()).map(SlotKey::Header))
            .chain([SlotKey::Bearer, SlotKey::ClientSecret])
            .collect();
        for key in keys {
            self.show_stored(key, cx);
        }
    }

    // -- pieces --

    fn choice<T: Copy + PartialEq + 'static>(
        id: (&'static str, usize),
        label: &'static str,
        current: T,
        value: T,
        cx: &mut Context<'_, Self>,
        apply: impl Fn(&mut Self, T, &mut Context<'_, Self>) + 'static,
    ) -> AnyElement {
        Choice::new(id, label, current == value)
            .on_click(cx.listener(move |this, _, _, cx| {
                apply(this, value, cx);
                this.error = None;
                cx.notify();
            }))
            .into_any_element()
    }

    fn row_of(children: Vec<AnyElement>) -> AnyElement {
        div()
            .flex()
            .flex_row()
            .items_center()
            .gap(px(6.))
            .children(children)
            .into_any_element()
    }

    fn labelled(label: &'static str, body: AnyElement, t: &Theme) -> AnyElement {
        div()
            .w_full()
            .flex()
            .flex_col()
            .gap(px(space::TIGHT))
            .child(
                div()
                    .type_xs()
                    .medium()
                    .text_color(t.fg_primary)
                    .child(label),
            )
            .child(body)
            .into_any_element()
    }

    /// A labelled field; its error, when it has one, in place of its
    /// description.
    fn field(
        window: &Window,
        cx: &Context<'_, Self>,
        input: &Entity<TextInput>,
        label: &'static str,
        description: Option<&'static str>,
        error: Option<&str>,
        mono: bool,
    ) -> AnyElement {
        let mut field = Field::new(input.clone())
            .label(label)
            .focused(input.focus_handle(cx).is_focused(window))
            .error(error.map(str::to_owned));
        if let Some(description) = description {
            field = field.description(description);
        }
        if mono {
            field = field.mono();
        }
        field.into_any_element()
    }

    /// One slot: Value or Reference, then the masked value (with **Clear**
    /// while fleet holds one) or the reference, and its problem.
    fn slot_body(
        &self,
        key: SlotKey,
        id: usize,
        errors: &McpFormErrors,
        window: &Window,
        cx: &mut Context<'_, Self>,
    ) -> AnyElement {
        let Some(slot) = self.form.slot(key) else {
            return div().into_any_element();
        };
        let (mode, stored) = (slot.mode, slot.stored());
        let inputs = match key {
            SlotKey::Env(ix) => self.env.get(ix).map(|r| &r.slot),
            SlotKey::Header(ix) => self.headers.get(ix).map(|r| &r.slot),
            SlotKey::Bearer => Some(&self.bearer),
            SlotKey::ClientSecret => Some(&self.client_secret),
        };
        let Some(inputs) = inputs else {
            return div().into_any_element();
        };
        let set = move |this: &mut Self, mode: SlotMode, _: &mut Context<'_, Self>| {
            this.form.set_mode(key, mode);
        };
        let modes = Self::row_of(vec![
            Self::choice(("slot-value", id), "Value", mode, SlotMode::Value, cx, set),
            Self::choice(
                ("slot-ref", id),
                "Reference",
                mode,
                SlotMode::Reference,
                cx,
                set,
            ),
        ]);
        let error = errors.slot(key).map(str::to_owned);
        let field = match mode {
            SlotMode::Value => {
                let mut field = Field::new(inputs.value.clone())
                    .focused(inputs.value.focus_handle(cx).is_focused(window))
                    .error(error);
                if stored {
                    field = field.trailing(
                        Button::new(("clear-slot", id), "Clear")
                            .size(ButtonSize::Compact)
                            .variant(ButtonVariant::GhostQuiet)
                            .on_click(
                                cx.listener(move |this, _, _, cx| this.clear_stored(key, cx)),
                            ),
                    );
                }
                field
            }
            SlotMode::Reference => Field::new(inputs.reference.clone())
                .mono()
                .focused(inputs.reference.focus_handle(cx).is_focused(window))
                .error(error),
        };
        div()
            .w_full()
            .flex()
            .flex_col()
            .gap(px(space::TIGHT))
            .child(modes)
            .child(field)
            .into_any_element()
    }

    /// Environment variables or headers: rows of a name and a slot, and the
    /// button that adds one.
    fn pairs(
        &self,
        list: PairList,
        errors: &McpFormErrors,
        t: &Theme,
        window: &Window,
        cx: &mut Context<'_, Self>,
    ) -> AnyElement {
        let (title, description, add, rows) = match list {
            PairList::Env => (
                "Environment",
                "Variables the command starts with. Their values are kept by fleet or read from a reference.",
                "Add variable",
                &self.env,
            ),
            PairList::Headers => (
                "Headers",
                "Sent with every request. Their values are kept by fleet or read from a reference.",
                "Add header",
                &self.headers,
            ),
        };
        let base = match list {
            PairList::Env => 0,
            PairList::Headers => 1000,
        };
        let mut out: Vec<AnyElement> = Vec::new();
        for (ix, row) in rows.iter().enumerate() {
            let key = match list {
                PairList::Env => SlotKey::Env(ix),
                PairList::Headers => SlotKey::Header(ix),
            };
            let key_input = row.key.clone();
            let key_field = Field::new(key_input.clone())
                .mono()
                .focused(key_input.focus_handle(cx).is_focused(window))
                .error(errors.key(list, ix).map(str::to_owned))
                .trailing(
                    Button::icon_only(("remove-pair", base + ix), IconName::X)
                        .variant(ButtonVariant::GhostQuiet)
                        .on_click(cx.listener(move |this, _, _, cx| this.remove_row(list, ix, cx))),
                );
            out.push(
                div()
                    .w_full()
                    .flex()
                    .flex_col()
                    .gap(px(space::TIGHT))
                    .child(key_field)
                    .child(self.slot_body(key, base + ix, errors, window, cx))
                    .into_any_element(),
            );
        }
        div()
            .w_full()
            .flex()
            .flex_col()
            .gap(px(space::TIGHT))
            .child(
                div()
                    .type_xs()
                    .medium()
                    .text_color(t.fg_primary)
                    .child(title),
            )
            .child(
                div()
                    .type_2xs()
                    .text_color(t.fg_tertiary)
                    .child(description),
            )
            .children(out)
            .child(
                div().flex().flex_row().child(
                    Button::new(("add-pair", base), add)
                        .icon(IconName::Plus)
                        .size(ButtonSize::Compact)
                        .variant(ButtonVariant::Secondary)
                        .on_click(cx.listener(move |this, _, _, cx| this.add_row(list, cx))),
                ),
            )
            .into_any_element()
    }

    /// The command's arguments: a row each, sent exactly as typed, and the
    /// button that adds one.
    fn arguments(&self, t: &Theme, window: &Window, cx: &mut Context<'_, Self>) -> AnyElement {
        let rows = self.args.iter().enumerate().map(|(ix, arg)| {
            Field::new(arg.clone())
                .mono()
                .focused(arg.focus_handle(cx).is_focused(window))
                .trailing(
                    Button::icon_only(("remove-arg", ix), IconName::X)
                        .variant(ButtonVariant::GhostQuiet)
                        .on_click(cx.listener(move |this, _, _, cx| this.remove_arg(ix, cx))),
                )
                .into_any_element()
        });
        div()
            .w_full()
            .flex()
            .flex_col()
            .gap(px(space::TIGHT))
            .child(
                div()
                    .type_xs()
                    .medium()
                    .text_color(t.fg_primary)
                    .child("Arguments"),
            )
            .child(
                div()
                    .type_2xs()
                    .text_color(t.fg_tertiary)
                    .child("Passed to the command in this order, each exactly as typed."),
            )
            .children(rows.collect::<Vec<_>>())
            .child(
                div().flex().flex_row().child(
                    Button::new("add-arg", "Add argument")
                        .icon(IconName::Plus)
                        .size(ButtonSize::Compact)
                        .variant(ButtonVariant::Secondary)
                        .on_click(cx.listener(|this, _, _, cx| this.add_arg(cx))),
                ),
            )
            .into_any_element()
    }

    fn oauth_fields(
        &self,
        errors: &McpFormErrors,
        t: &Theme,
        window: &Window,
        cx: &mut Context<'_, Self>,
    ) -> Vec<AnyElement> {
        let f = &self.form;
        let mut out = vec![
            Self::field(
                window,
                cx,
                &self.scopes,
                "Scopes",
                Some("Separated by spaces. Leave empty for the server's defaults."),
                None,
                true,
            ),
            Self::field(
                window,
                cx,
                &self.client_id,
                "Client ID (optional)",
                Some("For a provider that does not let fleet register itself."),
                None,
                true,
            ),
        ];
        if !f.client_id.trim().is_empty() {
            out.push(Self::labelled(
                "Client secret",
                self.slot_body(SlotKey::ClientSecret, 2001, errors, window, cx),
                t,
            ));
        }
        let fixed = f.fixed_callback;
        out.push(
            Checkbox::new("mcp-fixed-callback", "Fixed callback", fixed)
                .description("The provider only accepts the loopback address it registered.")
                .on_click(cx.listener(|this, _, _, cx| {
                    this.form.fixed_callback = !this.form.fixed_callback;
                    cx.notify();
                }))
                .into_any_element(),
        );
        if fixed {
            let host = f.callback_host;
            let set = |this: &mut Self, h: CallbackHost, _: &mut Context<'_, Self>| {
                this.form.callback_host = h;
            };
            out.push(Self::labelled(
                "Callback host",
                Self::row_of(vec![
                    Self::choice(
                        ("cb-host", 0),
                        "127.0.0.1",
                        host,
                        CallbackHost::Loopback127,
                        cx,
                        set,
                    ),
                    Self::choice(
                        ("cb-host", 1),
                        "localhost",
                        host,
                        CallbackHost::Localhost,
                        cx,
                        set,
                    ),
                ]),
                t,
            ));
            out.push(
                div()
                    .w_full()
                    .flex()
                    .flex_row()
                    .gap(px(space::INLINE))
                    .child(div().w(px(120.)).child(Self::field(
                        window, cx, &self.port, "Port", None, None, true,
                    )))
                    .child(div().min_w_0().flex_1().child(Self::field(
                        window, cx, &self.path, "Path", None, None, true,
                    )))
                    .into_any_element(),
            );
            if let Some(error) = &errors.callback {
                out.push(InlineNote::new(NoteTone::Destructive, error.clone()).into_any_element());
            }
        }
        out
    }

    fn fields(&self, t: &Theme, window: &Window, cx: &mut Context<'_, Self>) -> Vec<AnyElement> {
        let f = &self.form;
        let editing = f.editing().is_some();
        let errors = f.errors();
        let mut out = vec![
            Self::field(
                window,
                cx,
                &self.name,
                "Name",
                Some(if editing {
                    "A server's name cannot change."
                } else {
                    "Lower-case letters, digits and -. Sessions see its tools under this name."
                }),
                errors.name.as_deref(),
                true,
            ),
            Self::field(
                window,
                cx,
                &self.description,
                "Description",
                Some("Optional."),
                None,
                false,
            ),
        ];
        let transport = f.transport;
        let set_transport = |this: &mut Self, v: TransportKind, _: &mut Context<'_, Self>| {
            this.form.transport = v;
        };
        out.push(Self::labelled(
            "Transport",
            Self::row_of(vec![
                Self::choice(
                    ("transport", 0),
                    "HTTP",
                    transport,
                    TransportKind::Http,
                    cx,
                    set_transport,
                ),
                Self::choice(
                    ("transport", 1),
                    "Stdio",
                    transport,
                    TransportKind::Stdio,
                    cx,
                    set_transport,
                ),
            ]),
            t,
        ));
        match transport {
            TransportKind::Stdio => {
                out.push(Self::field(
                    window,
                    cx,
                    &self.command,
                    "Command",
                    Some("The executable the harness starts, such as npx or uvx."),
                    errors.command.as_deref(),
                    true,
                ));
                out.push(self.arguments(t, window, cx));
                out.push(self.pairs(PairList::Env, &errors, t, window, cx));
            }
            TransportKind::Http => {
                out.push(Self::field(
                    window,
                    cx,
                    &self.url,
                    "URL",
                    Some("The server's streamable HTTP address."),
                    errors.url.as_deref(),
                    true,
                ));
                out.push(self.pairs(PairList::Headers, &errors, t, window, cx));
                let auth = f.auth;
                let set_auth = |this: &mut Self, v: McpAuthKind, _: &mut Context<'_, Self>| {
                    this.form.auth = v;
                };
                out.push(Self::labelled(
                    "Authentication",
                    Self::row_of(vec![
                        Self::choice(("auth", 0), "None", auth, McpAuthKind::None, cx, set_auth),
                        Self::choice(
                            ("auth", 1),
                            "Bearer token",
                            auth,
                            McpAuthKind::Bearer,
                            cx,
                            set_auth,
                        ),
                        Self::choice(("auth", 2), "OAuth", auth, McpAuthKind::OAuth, cx, set_auth),
                    ]),
                    t,
                ));
                match auth {
                    McpAuthKind::None => {}
                    McpAuthKind::Bearer => out.push(Self::labelled(
                        "Bearer token",
                        self.slot_body(SlotKey::Bearer, 2000, &errors, window, cx),
                        t,
                    )),
                    McpAuthKind::OAuth => out.extend(self.oauth_fields(&errors, t, window, cx)),
                }
            }
        }
        if f.clears_stored() {
            out.push(
                InlineNote::new(
                    NoteTone::Warning,
                    match f.transport {
                        TransportKind::Stdio => {
                            "Changing the command or its arguments clears the values fleet stores for this server."
                        }
                        TransportKind::Http => {
                            "Changing the URL clears the values fleet stores for this server and signs it out."
                        }
                    },
                )
                .into_any_element(),
            );
        }
        if let Some(problem) = &errors.config {
            out.push(InlineNote::new(NoteTone::Destructive, problem.clone()).into_any_element());
        }
        out
    }
}

impl Render for McpFormDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let editing = self.form.editing().is_some();
        let busy = self.busy(cx);
        let fields = self.fields(&t, window, cx);
        let mut dialog = Dialog::new(if editing { "Edit MCP server" } else { "Add MCP server" })
            .subtitle(
                "fleet keeps the server and its values, and gives it to the sessions you turn it on for.",
            )
            .width(WIDTH)
            .body(
                div()
                    .id("mcp-form-fields")
                    .w_full()
                    .max_h(
                        (window.viewport_size().height - px(CHROME))
                            .clamp(px(BODY_MIN_HEIGHT), px(BODY_MAX_HEIGHT)),
                    )
                    .overflow_y_scroll()
                    .flex()
                    .flex_col()
                    .gap(px(space::GROUP))
                    .children(fields),
            );
        if let Some(error) = &self.error {
            dialog = dialog.body(
                Notice::new(
                    NoticeIntent::Destructive,
                    if editing {
                        "Could not save the server"
                    } else {
                        "Could not add the server"
                    },
                )
                .body(error.clone()),
            );
        }
        if self.waiting.is_some() {
            dialog = dialog.body(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(px(space::INLINE))
                    .type_xs()
                    .text_color(t.fg_secondary)
                    .child(
                        Icon::new(IconName::LoaderCircle)
                            .spin()
                            .color(t.fg_tertiary),
                    )
                    .child(SharedString::from(format!(
                        "Saving {}",
                        self.form.name.trim()
                    ))),
            );
        }
        let ready = !busy && self.form.can_save();
        dialog = dialog
            .action(
                Button::new("cancel-mcp-server", "Cancel")
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|this, _, _, cx| this.cancel(cx))),
            )
            .action(
                Button::new(
                    "save-mcp-server",
                    if editing {
                        "Save changes"
                    } else {
                        "Add server"
                    },
                )
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::Primary)
                .disabled(!ready)
                .on_click(cx.listener(|this, _, _, cx| this.submit(cx))),
            );
        div()
            .key_context(OVERLAY_CONTEXT)
            .track_focus(&self.focus)
            .on_action(cx.listener(|this, _: &Cancel, _, cx| this.cancel(cx)))
            .child(dialog)
    }
}

/// The confirmation that removes a managed server.
pub(super) struct ConfirmRemoveMcpServer {
    state: Entity<AppState>,
    focus: FocusHandle,
    /// Redraws when the usage arrives.
    _watch: Subscription,
}

impl EventEmitter<DismissEvent> for ConfirmRemoveMcpServer {}

impl Focusable for ConfirmRemoveMcpServer {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

fn plural(n: u64, noun: &str) -> String {
    format!(
        "{} {noun}{}",
        crate::format::int(n),
        if n == 1 { "" } else { "s" }
    )
}

impl ConfirmRemoveMcpServer {
    /// The confirmation for the removal staged in the state.
    pub(super) fn new(state: Entity<AppState>, cx: &mut Context<'_, Self>) -> Self {
        Self {
            _watch: cx.observe(&state, |_, _, cx| cx.notify()),
            state,
            focus: cx.focus_handle(),
        }
    }

    /// Cancel, or Escape: nothing is removed.
    fn cancel(&self, cx: &mut Context<'_, Self>) {
        self.state.update(cx, AppState::cancel_mcp_removal);
        cx.emit(DismissEvent);
    }

    fn confirm(&self, cx: &mut Context<'_, Self>) {
        self.state.update(cx, AppState::remove_mcp_server);
        cx.emit(DismissEvent);
    }
}

impl Render for ConfirmRemoveMcpServer {
    fn render(&mut self, _: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let app = self.state.read(cx);
        let removal = app.mcp.removal();
        let name = removal.map_or_else(|| "this server".to_owned(), |r| r.server.to_string());
        let mut dialog = Dialog::new(format!("Remove {name}?")).body(
            div()
                .type_xs()
                .text_color(t.fg_secondary)
                .child("fleet deletes the values it stores for this server and its sign-in, and turns it off in every project and session that uses it."),
        );
        match removal.and_then(|r| r.usage.as_ref()) {
            None if removal.is_some() => {
                dialog = dialog.body(InlineNote::new(
                    NoteTone::Working,
                    "Checking where it is used\u{2026}",
                ));
            }
            None => {}
            Some(Ok(usage)) => {
                let projects = u64::try_from(usage.project_defaults.len()).unwrap_or(u64::MAX);
                if projects > 0 || usage.session_total > 0 {
                    dialog = dialog.body(
                        Notice::new(
                            NoticeIntent::Attention,
                            format!(
                                "Turned on for {} and {}",
                                plural(projects, "project default"),
                                plural(usage.session_total, "session")
                            ),
                        )
                        .body(format!(
                            "{} of those sessions {} live.",
                            crate::format::int(usage.live_sessions),
                            if usage.live_sessions == 1 {
                                "is"
                            } else {
                                "are"
                            }
                        )),
                    );
                } else {
                    dialog = dialog.body(InlineNote::new(
                        NoteTone::Info,
                        "No project or session has it turned on.",
                    ));
                }
            }
            Some(Err(error)) => {
                dialog = dialog.body(InlineNote::new(
                    NoteTone::Warning,
                    format!("Could not check where it is used: {error}. You can still remove it."),
                ));
            }
        }
        let busy = app.mcp.is_busy();
        dialog = dialog
            .action(
                Button::new("cancel-remove-mcp-server", "Cancel")
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|this, _, _, cx| this.cancel(cx))),
            )
            .action(
                Button::new("confirm-remove-mcp-server", "Remove server")
                    .variant(ButtonVariant::Destructive)
                    .size(ButtonSize::Compact)
                    .disabled(removal.is_none() || busy)
                    .on_click(cx.listener(|this, _, _, cx| this.confirm(cx))),
            );
        div()
            .key_context(OVERLAY_CONTEXT)
            .track_focus(&self.focus)
            .on_action(cx.listener(|this, _: &Cancel, _, cx| this.cancel(cx)))
            .child(dialog)
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::mcp_servers::McpServerName;
    use gpui::{TestAppContext, WindowAppearance, px, size};

    use super::*;
    use crate::bridge::{MAILBOX_CAPACITY, Mailbox, demo_mcp_servers};
    use crate::model::{ExpandDefaults, McpDone};
    use crate::theme::ThemeMode;

    /// The form dialog editing the demo's `github` (a stored bearer token).
    fn editing_github(
        cx: &mut TestAppContext,
    ) -> (Entity<AppState>, gpui::WindowHandle<McpFormDialog>) {
        let github = demo_mcp_servers()
            .into_iter()
            .find(|e| e.config.name.as_str() == "github")
            .expect("the demo has github");
        editing(github, cx)
    }

    /// The form dialog editing `github`, listed alone.
    fn editing(
        github: McpServerEntry,
        cx: &mut TestAppContext,
    ) -> (Entity<AppState>, gpui::WindowHandle<McpFormDialog>) {
        let state = cx.update(|cx| {
            cx.set_global(Theme::resolve(ThemeMode::Dark, WindowAppearance::Dark));
            cx.new(|cx| {
                let mut state = AppState::new(
                    cx,
                    Mailbox::new(MAILBOX_CAPACITY),
                    ExpandDefaults::default(),
                    true,
                );
                state.mcp.stage_form(McpForm::edit(&github, Vec::new()));
                state.mcp.set_list(Ok(vec![github]));
                state
            })
        });
        let window = cx.open_window(size(px(800.), px(900.)), |_, cx| {
            McpFormDialog::new(&state, cx)
        });
        (state, window)
    }

    #[gpui::test]
    fn a_typed_value_leaves_with_the_save_and_its_field_empties(cx: &mut TestAppContext) {
        let (state, window) = editing_github(cx);
        window
            .update(cx, |d, _, cx| {
                d.bearer
                    .value
                    .update(cx, |i, cx| i.set_text("example-typed-value", cx));
            })
            .expect("the window is open");
        cx.run_until_parked();
        let typed = window
            .read_with(cx, |d, _| d.form.holds_values() && d.form.can_save())
            .expect("the window is open");
        assert!(typed, "the typed value did not reach the form");
        window
            .update(cx, |d, _, cx| d.submit(cx))
            .expect("the window is open");
        cx.run_until_parked();
        let (held, shown, waiting) = window
            .read_with(cx, |d, cx| {
                (
                    d.form.holds_values(),
                    d.bearer.value.read(cx).text().to_owned(),
                    d.waiting,
                )
            })
            .expect("the window is open");
        assert!(!held, "the form kept the value after submit");
        assert_eq!(shown, "", "the masked field kept the value after submit");
        let op = state.read_with(cx, |s, _| s.mcp.op().map(|o| o.id));
        assert!(waiting.is_some() && waiting == op, "no save went out");
    }

    #[gpui::test]
    fn a_partly_failed_save_is_retried_from_the_same_dialog(cx: &mut TestAppContext) {
        let (state, window) = editing_github(cx);
        let type_token = |cx: &mut TestAppContext| {
            window
                .update(cx, |d, _, cx| {
                    d.bearer
                        .value
                        .update(cx, |i, cx| i.set_text("example-typed-value", cx));
                })
                .expect("the window is open");
            cx.run_until_parked();
        };
        type_token(cx);
        window
            .update(cx, |d, _, cx| d.submit(cx))
            .expect("the window is open");
        cx.run_until_parked();
        let id = window
            .read_with(cx, |d, _| d.waiting)
            .expect("the window is open")
            .expect("a save went out");
        // The daemon stored the config (a new revision), then refused the token.
        let mut stored = state.read_with(cx, |s, _| {
            s.mcp
                .get(&McpServerName::new("github").unwrap())
                .cloned()
                .expect("listed")
        });
        stored.revision += 1;
        let revision = stored.revision;
        state.update(cx, |s, cx| {
            let reason =
                "The server was saved without the bearer token: busy. Enter it again and save.";
            s.mcp.finish_op(
                id,
                Ok(McpDone::PartlySaved(Box::new(stored), reason.into())),
            );
            cx.notify();
        });
        cx.run_until_parked();
        let (error, open) = window
            .read_with(cx, |d, _| (d.error.clone(), d.waiting))
            .expect("the window is open");
        assert!(error.is_some() && open.is_none(), "the dialog says why");
        type_token(cx);
        let retry = window
            .read_with(cx, |d, _| d.form.clone().submit().ok())
            .expect("the window is open")
            .expect("the retry is valid");
        assert_eq!(
            retry.expected_revision,
            Some(revision),
            "the retry replaces the revision the failed save stored"
        );
        assert_eq!(retry.secrets.len(), 1, "with the token typed again");
        let listed = state.read_with(cx, |s, _| {
            s.mcp
                .get(&McpServerName::new("github").unwrap())
                .map(|e| e.revision)
        });
        assert_eq!(listed, Some(revision), "the page lists what is stored");
    }

    /// The headless harness records every command a click sends; a save is
    /// recorded with its slots and without the values typed for them.
    #[cfg(feature = "headless")]
    #[gpui::test]
    fn the_recorded_save_keeps_no_typed_value(cx: &mut TestAppContext) {
        use crate::bridge::Command;
        let (state, window) = editing_github(cx);
        window
            .update(cx, |d, _, cx| {
                d.bearer
                    .value
                    .update(cx, |i, cx| i.set_text("example-typed-value", cx));
                d.submit(cx);
            })
            .expect("the window is open");
        cx.run_until_parked();
        let sent = state.read_with(cx, |s, _| s.commands.clone());
        let saves: Vec<_> = sent
            .iter()
            .filter_map(|c| match c {
                Command::SaveMcpServer { save, .. } => Some(save),
                _ => None,
            })
            .collect();
        assert_eq!(saves.len(), 1, "the save is recorded");
        assert_eq!(saves[0].secrets.len(), 1, "with its slot");
        assert!(
            saves[0]
                .secrets
                .iter()
                .all(|(_, value)| !value.expose().contains("example-typed-value")),
            "and without the typed value"
        );
    }

    #[gpui::test]
    fn typing_in_one_argument_keeps_every_other_exactly(cx: &mut TestAppContext) {
        use fleet_core::mcp_servers::{McpAuth, McpServerTransport, SecretSlot};
        let mut entry = demo_mcp_servers().remove(0);
        entry.config.transport = McpServerTransport::Stdio {
            command: "tool".into(),
            args: ["", " ", "a b ", "x\ny", "--old"]
                .map(str::to_owned)
                .to_vec(),
            env: Vec::new(),
        };
        entry.config.auth = McpAuth::None;
        let (_state, window) = editing(entry, cx);
        window
            .update(cx, |d, _, cx| {
                d.args[4].update(cx, |i, cx| i.set_text("--new", cx));
                d.add_arg(cx);
                d.args[5].update(cx, |i, cx| i.set_text(" extra ", cx));
                d.add_arg(cx);
                d.remove_arg(6, cx);
            })
            .expect("the window is open");
        cx.run_until_parked();
        let save = window
            .read_with(cx, |d, _| d.form.clone().submit().ok())
            .expect("the window is open")
            .expect("the edit is valid");
        let McpServerTransport::Stdio { args, env, .. } = &save.config.transport else {
            panic!("stdio");
        };
        assert_eq!(args, &["", " ", "a b ", "x\ny", "--new", " extra "]);
        assert_eq!(env, &Vec::<(String, SecretSlot)>::new());
    }

    #[gpui::test]
    fn cancelling_forgets_a_typed_value(cx: &mut TestAppContext) {
        let (_state, window) = editing_github(cx);
        window
            .update(cx, |d, _, cx| {
                d.bearer
                    .value
                    .update(cx, |i, cx| i.set_text("example-typed-value", cx));
            })
            .expect("the window is open");
        cx.run_until_parked();
        window
            .update(cx, |d, _, cx| d.cancel(cx))
            .expect("the window is open");
        cx.run_until_parked();
        let (held, shown) = window
            .read_with(cx, |d, cx| {
                (
                    d.form.holds_values(),
                    d.bearer.value.read(cx).text().to_owned(),
                )
            })
            .expect("the window is open");
        assert!(!held && shown.is_empty(), "a cancelled form kept the value");
    }
}
