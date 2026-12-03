//! The endpoint profile's dialogs: add or edit one, and confirm a removal.
//!
//! Each is an entity that emits [`DismissEvent`] when it is done; the
//! workspace places it and drops it (see `overlay.rs`). What the user types is
//! held by [`EndpointForm`] (pure, tested in the model, which also says what is
//! wrong with it); what the daemon answers arrives through
//! [`AppState::settings`], which this view only watches. A refusal stays in
//! the dialog with the fields intact; a save closes it and the page shows the
//! outcome.
//!
//! The credential field holds a *reference* (`env:NAME`, `file:PATH`,
//! `keychain:SERVICE/ACCOUNT`), not a key. If a key is pasted into it anyway,
//! the form refuses it, drops it and the input is cleared at once.

use fleet_core::EndpointId;
use fleet_core::endpoint::{EndpointApi, EndpointVia};
use gpui::{
    AnyElement, AppContext as _, Context, DismissEvent, Entity, EventEmitter, FocusHandle,
    Focusable, InteractiveElement as _, IntoElement, ParentElement as _, Render, SharedString,
    Styled as _, Subscription, Window, div, px,
};

use crate::actions::OVERLAY_CONTEXT;
use crate::model::{AuthKind, EndpointForm, FormErrors, host_of};
use crate::state::AppState;
use crate::theme::{TextStyle as _, Theme};
use crate::ui::text_input::Cancel;
use crate::ui::{
    Button, ButtonSize, ButtonVariant, Choice, Dialog, Field, Icon, IconName, InlineNote, NoteTone,
    Notice, NoticeIntent, TextInput, TextInputEvent, space,
};

/// Width of the form.
const WIDTH: f32 = 560.0;

fn input(placeholder: &str, cx: &mut gpui::App) -> Entity<TextInput> {
    cx.new(|cx| {
        let mut input = TextInput::single_line(cx);
        input.set_placeholder(placeholder.to_owned(), cx);
        input
    })
}

/// The placeholder of the address field for a wire API.
const fn url_placeholder(api: EndpointApi) -> &'static str {
    match api {
        EndpointApi::Anthropic | EndpointApi::Gemini => "http://127.0.0.1:8317",
        EndpointApi::OpenAiResponses | EndpointApi::OpenAiChat => "http://127.0.0.1:8317/v1",
        EndpointApi::Unknown => "https://proxy.example.com",
    }
}

/// The dialog behind **Add profile** and a profile's pencil.
pub(super) struct EndpointFormDialog {
    state: Entity<AppState>,
    form: EndpointForm,
    name: Entity<TextInput>,
    url: Entity<TextInput>,
    secret: Entity<TextInput>,
    rows: Vec<(Entity<TextInput>, Entity<TextInput>)>,
    /// The save this dialog started and waits for.
    waiting: Option<u64>,
    error: Option<String>,
    focus: FocusHandle,
    /// Kept alive for the events of the inputs and the state.
    subs: Vec<Subscription>,
}

impl EventEmitter<DismissEvent> for EndpointFormDialog {}

impl Focusable for EndpointFormDialog {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl EndpointFormDialog {
    /// The dialog for the form staged in the state.
    pub(super) fn new(state: &Entity<AppState>, cx: &mut Context<'_, Self>) -> Self {
        let form = state
            .update(cx, |s, _| s.settings.endpoints.take_form())
            .unwrap_or_else(|| EndpointForm::new(Vec::new()));
        let f = form.fields().clone();
        let name = input("cpa-claude", cx);
        let url = input(url_placeholder(f.api), cx);
        let secret = input("env:CPA_CLIENT_KEY", cx);
        name.update(cx, |i, cx| i.set_text(&f.name, cx));
        url.update(cx, |i, cx| i.set_text(&f.base_url, cx));
        secret.update(cx, |i, cx| i.set_text(form.secret_text(), cx));
        let mut this = Self {
            state: state.clone(),
            form,
            name,
            url,
            secret,
            rows: Vec::new(),
            waiting: None,
            error: None,
            focus: cx.focus_handle(),
            subs: Vec::new(),
        };
        for row in &f.map {
            let pair = Self::new_row(&row.from, &row.to, cx);
            this.rows.push(pair);
        }
        let mut subs = vec![cx.observe(state, |this, _, cx| {
            this.settle(cx);
            cx.notify();
        })];
        for field in [this.name.clone(), this.url.clone(), this.secret.clone()] {
            subs.push(Self::watch(&field, cx));
        }
        for (from, to) in this.rows.clone() {
            subs.push(Self::watch(&from, cx));
            subs.push(Self::watch(&to, cx));
        }
        this.subs = subs;
        this
    }

    fn watch(input: &Entity<TextInput>, cx: &mut Context<'_, Self>) -> Subscription {
        cx.subscribe(input, |this, _, event: &TextInputEvent, cx| match event {
            TextInputEvent::Submit => this.submit(false, cx),
            TextInputEvent::Cancel => cx.emit(DismissEvent),
            TextInputEvent::Changed => {
                this.read_fields(cx);
                cx.notify();
            }
        })
    }

    fn new_row(
        from: &str,
        to: &str,
        cx: &mut Context<'_, Self>,
    ) -> (Entity<TextInput>, Entity<TextInput>) {
        let pair = (input("claude-opus-4", cx), input("gpt-5", cx));
        pair.0.update(cx, |i, cx| i.set_text(from, cx));
        pair.1.update(cx, |i, cx| i.set_text(to, cx));
        pair
    }

    /// The field to focus when the dialog opens.
    #[must_use]
    pub(super) fn first_focus(&self, cx: &gpui::App) -> FocusHandle {
        if self.form.editing().is_some() {
            self.url.focus_handle(cx)
        } else {
            self.name.focus_handle(cx)
        }
    }

    /// Fills the fields (a test or a screenshot) as if typed.
    #[cfg(feature = "headless")]
    pub(super) fn fill(&mut self, name: &str, url: &str, secret: &str, cx: &mut Context<'_, Self>) {
        self.name.update(cx, |i, cx| i.set_text(name, cx));
        self.url.update(cx, |i, cx| i.set_text(url, cx));
        self.secret.update(cx, |i, cx| i.set_text(secret, cx));
        self.read_fields(cx);
        cx.notify();
    }

    /// Adds a model-map row and fills it (headless checks).
    #[cfg(feature = "headless")]
    pub(super) fn map_model(&mut self, from: &str, to: &str, cx: &mut Context<'_, Self>) {
        self.add_row(cx);
        if let Some((f, t)) = self.rows.last() {
            f.update(cx, |i, cx| i.set_text(from, cx));
            t.update(cx, |i, cx| i.set_text(to, cx));
        }
        self.read_fields(cx);
        cx.notify();
    }

    /// Presses **Save** (`then_test: false`) or **Save and test** (headless
    /// checks).
    #[cfg(feature = "headless")]
    pub(super) fn press_save(&mut self, then_test: bool, cx: &mut Context<'_, Self>) {
        self.submit(then_test, cx);
    }

    /// What the credential field shows now (headless checks).
    #[cfg(feature = "headless")]
    pub(super) fn secret_input_text(&self, cx: &gpui::App) -> String {
        self.secret.read(cx).text().to_owned()
    }

    /// The form's problems, all of them (headless checks).
    #[cfg(feature = "headless")]
    pub(super) fn problems(&self) -> FormErrors {
        self.form.errors(true)
    }

    /// Copies what the inputs hold into the form. Only what changed is set,
    /// so an input the user has not touched stays untouched in the form too.
    fn read_fields(&mut self, cx: &mut Context<'_, Self>) {
        let read =
            |input: &Entity<TextInput>, cx: &Context<'_, Self>| input.read(cx).text().to_owned();
        let (name, url, secret) = (
            read(&self.name, cx),
            read(&self.url, cx),
            read(&self.secret, cx),
        );
        if name != self.form.fields().name {
            self.form.set_name(&name);
        }
        if url != self.form.fields().base_url {
            self.form.set_base_url(&url);
        }
        if secret != self.form.secret_text() {
            self.form.set_secret(&secret);
            if self.form.drop_pasted_key() {
                self.secret.update(cx, TextInput::clear);
            }
        }
        for (ix, (from, to)) in self.rows.iter().enumerate() {
            let (f, t) = (read(from, cx), read(to, cx));
            let row = self.form.fields().map.get(ix);
            if row.is_none_or(|r| r.from != f || r.to != t) {
                self.form.set_row(ix, &f, &t);
            }
        }
        self.error = None;
    }

    fn set_api(&mut self, api: EndpointApi, cx: &mut Context<'_, Self>) {
        self.form.set_api(api);
        self.url.update(cx, |i, cx| {
            i.set_placeholder(url_placeholder(api).to_owned(), cx);
        });
        self.error = None;
        cx.notify();
    }

    fn add_row(&mut self, cx: &mut Context<'_, Self>) {
        self.form.add_row();
        let pair = Self::new_row("", "", cx);
        for field in [pair.0.clone(), pair.1.clone()] {
            let sub = Self::watch(&field, cx);
            self.subs.push(sub);
        }
        self.rows.push(pair);
        cx.notify();
    }

    fn remove_row(&mut self, ix: usize, cx: &mut Context<'_, Self>) {
        if ix < self.rows.len() {
            self.rows.remove(ix);
            self.form.remove_row(ix);
            self.error = None;
            cx.notify();
        }
    }

    fn busy(&self, cx: &Context<'_, Self>) -> bool {
        self.waiting.is_some() || self.state.read(cx).settings.endpoints.is_busy()
    }

    fn ready(&self, cx: &Context<'_, Self>) -> bool {
        !self.busy(cx) && self.form.can_save()
    }

    fn submit(&mut self, then_test: bool, cx: &mut Context<'_, Self>) {
        self.read_fields(cx);
        if self.busy(cx) {
            return;
        }
        match self.form.submit() {
            Err(_) => cx.notify(),
            Ok(profile) => {
                self.waiting = self
                    .state
                    .update(cx, |s, cx| s.save_endpoint(profile, then_test, cx));
                // The form kept no credential; the field still shows the
                // reference so a refusal leaves everything as typed.
                cx.notify();
            }
        }
    }

    /// Takes the daemon's answer to the save this dialog started, if it came.
    fn settle(&mut self, cx: &mut Context<'_, Self>) {
        let Some(id) = self.waiting else { return };
        let outcome = self
            .state
            .read(cx)
            .settings
            .endpoints
            .outcome_of(id)
            .map(|f| f.result.clone());
        let Some(result) = outcome else { return };
        self.waiting = None;
        match result {
            Ok(_) => cx.emit(DismissEvent),
            Err(reason) => {
                // Said here, with the fields intact, and not again on the page.
                self.state.update(cx, |s, cx| {
                    s.settings.endpoints.dismiss();
                    cx.notify();
                });
                self.read_fields(cx);
                self.error = Some(reason);
            }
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
            .on_click(cx.listener(move |this, _, _, cx| apply(this, value, cx)))
            .into_any_element()
    }

    fn row_of(choices: Vec<AnyElement>) -> AnyElement {
        div()
            .flex()
            .flex_row()
            .flex_wrap()
            .gap(px(6.))
            .children(choices)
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

    /// A field with its error, if it has one, in place of its description.
    fn field(
        window: &Window,
        cx: &Context<'_, Self>,
        input: &Entity<TextInput>,
        label: &'static str,
        description: &'static str,
        error: Option<String>,
        note: Option<&'static str>,
    ) -> AnyElement {
        let mut field = Field::new(input.clone())
            .label(label)
            .mono()
            .focused(input.focus_handle(cx).is_focused(window));
        if error.is_none() {
            field = field.description(description);
        }
        div()
            .w_full()
            .flex()
            .flex_col()
            .gap(px(space::TIGHT))
            .child(field)
            .children(error.map(|e| InlineNote::new(NoteTone::Destructive, e)))
            .children(note.map(|n| InlineNote::new(NoteTone::Warning, n)))
            .into_any_element()
    }
}

impl Render for EndpointFormDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let editing = self.form.editing().is_some();
        let f = self.form.fields().clone();
        let errors: FormErrors = self.form.errors(false);
        let busy = self.busy(cx);
        let mut dialog = Dialog::new(if editing {
            "Edit profile"
        } else {
            "Add profile"
        })
        .subtitle(
            "One address a harness can send its model requests to. Each profile speaks one API.",
        )
        .width(WIDTH);

        let api = Self::row_of(vec![
            Self::choice(
                ("api", 0),
                "Anthropic (Claude)",
                f.api,
                EndpointApi::Anthropic,
                cx,
                Self::set_api,
            ),
            Self::choice(
                ("api", 1),
                "OpenAI Responses (Codex)",
                f.api,
                EndpointApi::OpenAiResponses,
                cx,
                Self::set_api,
            ),
            Self::choice(
                ("api", 2),
                "OpenAI Chat",
                f.api,
                EndpointApi::OpenAiChat,
                cx,
                Self::set_api,
            ),
            Self::choice(
                ("api", 3),
                "Gemini",
                f.api,
                EndpointApi::Gemini,
                cx,
                Self::set_api,
            ),
        ]);
        dialog = dialog.body(Self::labelled("API", api, &t));
        dialog = dialog.body(Self::field(
            window,
            cx,
            &self.name,
            "Name",
            "Shown in lists and used by fleet session new --endpoint.",
            errors.name.map(|e| e.to_string()),
            None,
        ));
        dialog = dialog.body(Self::field(
            window,
            cx,
            &self.url,
            "Address",
            "The proxy's own address, such as http://127.0.0.1:8317.",
            errors.url.map(|e| e.to_string()),
            self.form.hint(),
        ));
        let via = Self::row_of(vec![
            Self::choice(
                ("via", 0),
                "Through fleetd",
                f.via,
                EndpointVia::Gateway,
                cx,
                |this, v, cx| {
                    this.form.set_via(v);
                    cx.notify();
                },
            ),
            Self::choice(
                ("via", 1),
                "Direct",
                f.via,
                EndpointVia::Direct,
                cx,
                |this, v, cx| {
                    this.form.set_via(v);
                    cx.notify();
                },
            ),
        ]);
        dialog = dialog.body(Self::labelled("Route", via, &t));
        dialog = dialog.body(
            div()
                .type_2xs()
                .text_color(t.fg_tertiary)
                .child(match f.via {
                    EndpointVia::Gateway => "fleetd forwards each request and adds the key, so the agent never sees it.",
                    EndpointVia::Direct => "The agent is handed the address and the key. Plain http:// works only to this machine.",
                }),
        );
        let auth = Self::row_of(vec![
            Self::choice(
                ("auth", 0),
                "Bearer token",
                f.auth,
                AuthKind::Bearer,
                cx,
                |this, v, cx| {
                    this.form.set_auth(v);
                    cx.notify();
                },
            ),
            Self::choice(
                ("auth", 1),
                "API key",
                f.auth,
                AuthKind::ApiKey,
                cx,
                |this, v, cx| {
                    this.form.set_auth(v);
                    cx.notify();
                },
            ),
            Self::choice(
                ("auth", 2),
                "No key",
                f.auth,
                AuthKind::None,
                cx,
                |this, v, cx| {
                    this.form.set_auth(v);
                    cx.notify();
                },
            ),
        ]);
        dialog = dialog.body(Self::labelled("Authentication", auth, &t));
        if f.auth != AuthKind::None {
            dialog = dialog.body(Self::field(
                window,
                cx,
                &self.secret,
                "Key reference",
                "Where fleetd reads the key: env:NAME, file:/path (mode 0600) or keychain:SERVICE/ACCOUNT. fleet never stores the key itself.",
                errors.secret.map(|e| e.to_string()),
                None,
            ));
        }
        dialog = dialog.body(self.model_map(&t, &errors, cx));
        if self.form.header_count() > 0 {
            dialog = dialog.body(InlineNote::new(
                NoteTone::Info,
                format!(
                    "{} static header{} set with the command line are kept as they are; their values are never shown.",
                    self.form.header_count(),
                    if self.form.header_count() == 1 { "" } else { "s" }
                ),
            ));
        }
        if let Some(error) = &self.error {
            dialog = dialog.body(
                Notice::new(NoticeIntent::Destructive, "fleetd refused it").body(error.clone()),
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
                        host_of(&f.base_url)
                    ))),
            );
        }
        let ready = self.ready(cx);
        dialog = dialog
            .action(
                Button::new("cancel-endpoint", "Cancel")
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|_, _, _, cx| cx.emit(DismissEvent))),
            )
            .action(
                Button::new("save-test-endpoint", "Save and test")
                    .size(ButtonSize::Compact)
                    .variant(ButtonVariant::Secondary)
                    .disabled(!ready)
                    .on_click(cx.listener(|this, _, _, cx| this.submit(true, cx))),
            )
            .action(
                Button::new(
                    "save-endpoint",
                    if editing { "Save changes" } else { "Save" },
                )
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::Primary)
                .disabled(!ready || busy)
                .on_click(cx.listener(|this, _, _, cx| this.submit(false, cx))),
            );
        div()
            .key_context(OVERLAY_CONTEXT)
            .track_focus(&self.focus)
            .on_action(cx.listener(|_, _: &Cancel, _, cx| cx.emit(DismissEvent)))
            .child(dialog)
    }
}

impl EndpointFormDialog {
    /// The model map: key and value rows and the button that adds one.
    fn model_map(&self, t: &Theme, errors: &FormErrors, cx: &mut Context<'_, Self>) -> AnyElement {
        let mut rows: Vec<AnyElement> = Vec::new();
        for (ix, (from, to)) in self.rows.iter().enumerate() {
            let error = errors
                .map
                .iter()
                .find(|(i, _)| *i == ix)
                .map(|(_, e)| e.to_string());
            rows.push(
                div()
                    .w_full()
                    .flex()
                    .flex_col()
                    .gap(px(space::TIGHT))
                    .child(
                        div()
                            .w_full()
                            .flex()
                            .flex_row()
                            .items_center()
                            .gap(px(space::INLINE))
                            .child(
                                div()
                                    .min_w_0()
                                    .flex_1()
                                    .child(Field::new(from.clone()).mono()),
                            )
                            .child(
                                div()
                                    .flex_none()
                                    .type_xs()
                                    .text_color(t.fg_tertiary)
                                    .child("is sent as"),
                            )
                            .child(
                                div()
                                    .min_w_0()
                                    .flex_1()
                                    .child(Field::new(to.clone()).mono()),
                            )
                            .child(
                                Button::icon_only(("remove-map-row", ix), IconName::X)
                                    .variant(ButtonVariant::GhostQuiet)
                                    .on_click(cx.listener(move |this, _, _, cx| {
                                        this.remove_row(ix, cx);
                                    })),
                            ),
                    )
                    .children(error.map(|e| InlineNote::new(NoteTone::Destructive, e)))
                    .into_any_element(),
            );
        }
        let add = Button::new("add-map-row", "Add mapping")
            .icon(IconName::Plus)
            .size(ButtonSize::Compact)
            .variant(ButtonVariant::Secondary)
            .on_click(cx.listener(|this, _, _, cx| this.add_row(cx)));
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
                    .child("Model map"),
            )
            .child(
                div().type_2xs().text_color(t.fg_tertiary).child(
                    "Optional. Ask the endpoint for a different model than the session chose.",
                ),
            )
            .children(rows)
            .child(div().flex().flex_row().child(add))
            .into_any_element()
    }
}

/// The confirmation that removes a stored profile, or, while the account
/// proxy's disconnect is staged, that forgets the connection.
pub(super) struct ConfirmRemoveEndpoint {
    state: Entity<AppState>,
    endpoint: Option<EndpointId>,
    /// The dialog is about the account proxy connection, not a profile.
    disconnect: bool,
    focus: FocusHandle,
}

impl EventEmitter<DismissEvent> for ConfirmRemoveEndpoint {}

impl Focusable for ConfirmRemoveEndpoint {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl ConfirmRemoveEndpoint {
    /// The confirmation for what is staged in the state.
    pub(super) fn new(state: Entity<AppState>, cx: &mut Context<'_, Self>) -> Self {
        let endpoints = &state.read(cx).settings.endpoints;
        let endpoint = endpoints.removal();
        let disconnect = endpoints.proxy().disconnect_staged();
        Self {
            state,
            endpoint,
            disconnect,
            focus: cx.focus_handle(),
        }
    }

    /// Cancel, or Escape: nothing is removed, and a staged disconnect is forgotten.
    fn cancel(&self, cx: &mut Context<'_, Self>) {
        if self.disconnect {
            self.state.update(cx, |s, _| {
                s.settings.endpoints.proxy_mut().unstage_disconnect();
            });
        }
        cx.emit(DismissEvent);
    }

    /// Does what the dialog asks: disconnects the account proxy, or removes the profile.
    fn confirm(&self, cx: &mut Context<'_, Self>) {
        if self.disconnect {
            self.state.update(cx, AppState::disconnect_account_proxy);
        } else if let Some(id) = self.endpoint {
            self.state.update(cx, |s, cx| s.remove_endpoint(id, cx));
        }
        cx.emit(DismissEvent);
    }

    /// Presses the confirm button (the headless harness).
    #[cfg(feature = "headless")]
    pub(super) fn press_confirm(&mut self, cx: &mut Context<'_, Self>) {
        self.confirm(cx);
    }
}

impl Render for ConfirmRemoveEndpoint {
    fn render(&mut self, _: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        let t = *cx.global::<Theme>();
        let endpoints = &self.state.read(cx).settings.endpoints;
        let (mut dialog, confirm) = if self.disconnect {
            (
                Dialog::new("Disconnect the account proxy?")
                    .subtitle(
                        endpoints
                            .proxy()
                            .proxy()
                            .map_or_else(String::new, |p| p.url.clone()),
                    )
                    .body(
                        div()
                            .type_xs()
                            .text_color(t.fg_secondary)
                            .child("New Claude and Codex sessions go back to their own sign-in. Running sessions keep their route until they stop. The proxy itself is not touched."),
                    ),
                Button::new("confirm-disconnect-account-proxy", "Disconnect")
                    .disabled(endpoints.proxy().proxy().is_none()),
            )
        } else {
            let info = self.endpoint.and_then(|id| endpoints.get(id));
            let name =
                info.map_or_else(|| "this profile".to_owned(), |i| i.profile.name.to_string());
            let used = self
                .endpoint
                .and_then(|id| endpoints.usage(id))
                .map(|u| (u.sessions, u.live));
            let mut dialog = Dialog::new(format!("Remove {name}?"))
                .subtitle(info.map_or_else(String::new, |i| i.profile.base_url.clone()))
                .body(
                    div()
                        .type_xs()
                        .text_color(t.fg_secondary)
                        .child("fleetd stops offering this profile. The proxy itself is not touched. Running sessions keep their route until they stop."),
                );
            if let Some((sessions, live)) = used.filter(|(n, _)| *n > 0) {
                dialog = dialog.body(
                    Notice::new(
                        NoticeIntent::Attention,
                        format!(
                            "{sessions} session{} used it",
                            if sessions == 1 { "" } else { "s" }
                        ),
                    )
                    .body(format!(
                        "{live} {} live. A session that resumes later cannot route through it unless a profile with the same id exists.",
                        if live == 1 { "is" } else { "are" }
                    )),
                );
            }
            (
                dialog,
                Button::new("confirm-remove-endpoint", "Remove profile")
                    .disabled(self.endpoint.is_none()),
            )
        };
        dialog = dialog
            .action(
                Button::new("cancel-remove-endpoint", "Cancel")
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|this, _, _, cx| this.cancel(cx))),
            )
            .action(
                confirm
                    .variant(ButtonVariant::Destructive)
                    .size(ButtonSize::Compact)
                    .on_click(cx.listener(|this, _, _, cx| this.confirm(cx))),
            );
        div()
            .key_context(OVERLAY_CONTEXT)
            .track_focus(&self.focus)
            .on_action(cx.listener(|this, _: &Cancel, _, cx| this.cancel(cx)))
            .child(dialog)
    }
}
