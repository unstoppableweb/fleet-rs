//! Settings > Endpoints > Account proxy: the one `CLIProxyAPI` connection as a
//! small form (address, optional client key *reference*) and what fleetd found
//! when it checked it.
//!
//! The card is an entity because it owns two text inputs; the data is
//! [`AccountProxyModel`](crate::model::AccountProxyModel), which the card only
//! reads and tells about edits. `views/detail.rs` makes the entity while the
//! section shows and the daemon has the feature, and hands it to the page.
//!
//! The key field takes a reference (`env:NAME`, `file:PATH`,
//! `keychain:SERVICE/ACCOUNT`). Text that looks like the key itself is dropped
//! by the model at once and the input is cleared here; nothing on the card
//! prints the field's text.

use fleet_core::endpoint::{GOOGLE_ACCOUNT_RISK_NOTICE, SecretRef};
use fleet_core::model::HarnessKind;
use fleet_protocol::ProxyCheck;
use gpui::{
    AnyElement, App, AppContext as _, Context, Entity, Focusable as _, IntoElement,
    ParentElement as _, Render, Styled as _, Subscription, Window, div, px,
};

use super::settings::on_state;
use crate::model::{
    AccountProxyModel, ProxyField, ProxyLoad, ProxyOpKind, failure_copy, family_label, host_of,
};
use crate::state::AppState;
use crate::ui::{
    Button, ButtonSize, ButtonVariant, Fact, FactsSection, Field, IconName, InlineNote, NoteTone,
    TextInput, TextInputEvent, space,
};
use crate::{clock, format};

/// Room kept for the card until the daemon says whether it has one.
pub(super) const RESERVED_HEIGHT: f32 = 160.0;

fn input(placeholder: &str, cx: &mut App) -> Entity<TextInput> {
    cx.new(|cx| {
        let mut input = TextInput::single_line(cx);
        input.set_placeholder(placeholder.to_owned(), cx);
        input
    })
}

/// The card's two inputs, and what they listen to.
pub(super) struct AccountProxyCard {
    state: Entity<AppState>,
    url: Entity<TextInput>,
    key: Entity<TextInput>,
    /// Kept alive for the events of the inputs and the state.
    _subs: Vec<Subscription>,
}

impl AccountProxyCard {
    pub(super) fn new(state: Entity<AppState>, cx: &mut Context<'_, Self>) -> Self {
        let url = input("https://proxy.example.com", cx);
        let key = input("env:CPA_CLIENT_KEY", cx);
        let mut subs = vec![cx.observe(&state, |_, _, cx| cx.notify())];
        for field in [&url, &key] {
            subs.push(
                cx.subscribe(field, |this, _, event: &TextInputEvent, cx| match event {
                    TextInputEvent::Submit => {
                        this.read_fields(cx);
                        this.submit(cx);
                    }
                    TextInputEvent::Changed => this.read_fields(cx),
                    TextInputEvent::Cancel => {}
                }),
            );
        }
        Self {
            state,
            url,
            key,
            _subs: subs,
        }
    }

    /// Tells the model what the inputs hold, when that is not what it holds
    /// already (so filling the inputs from the model never counts as typing).
    /// A key-looking text is dropped by the model; the input is cleared too.
    fn read_fields(&self, cx: &mut Context<'_, Self>) {
        let url = self.url.read(cx).text().to_owned();
        let key = self.key.read(cx).text().to_owned();
        let form = self.state.read(cx).settings.endpoints.proxy().form();
        if form.url_text() == url && form.key_text() == key {
            return;
        }
        let dropped = self.state.update(cx, |s, cx| {
            let dropped = s.account_proxy_form_changed(&url, &key);
            cx.notify();
            dropped
        });
        if dropped {
            self.key.update(cx, TextInput::clear);
        }
    }

    /// Enter in a field: **Connect**, or **Save** while something changed.
    fn submit(&self, cx: &mut Context<'_, Self>) {
        let model = self.state.read(cx).settings.endpoints.proxy();
        let unchanged = model
            .proxy()
            .is_some_and(|p| !model.form().differs_from(Some(p)));
        if model.read_only() || unchanged {
            return;
        }
        self.state.update(cx, AppState::connect_account_proxy);
    }

    /// Puts the model's text into an input that shows something else (a
    /// load, a saved connection, a disconnect). A string compare when nothing
    /// changed.
    fn sync_inputs(&self, cx: &mut Context<'_, Self>) {
        let form = self.state.read(cx).settings.endpoints.proxy().form();
        let url = (self.url.read(cx).text() != form.url_text()).then(|| form.url_text().to_owned());
        let key = (self.key.read(cx).text() != form.key_text()).then(|| form.key_text().to_owned());
        if let Some(url) = url {
            self.url.update(cx, |i, cx| i.set_text(&url, cx));
        }
        if let Some(key) = key {
            self.key.update(cx, |i, cx| i.set_text(&key, cx));
        }
    }

    /// Fills both inputs as if typed (a test or a screenshot).
    #[cfg(feature = "headless")]
    pub(super) fn fill(&mut self, url: &str, key: &str, cx: &mut Context<'_, Self>) {
        self.url.update(cx, |i, cx| i.set_text(url, cx));
        self.key.update(cx, |i, cx| i.set_text(key, cx));
        self.read_fields(cx);
        cx.notify();
    }

    /// Presses Enter in a field.
    #[cfg(feature = "headless")]
    pub(super) fn press_enter(&mut self, cx: &mut Context<'_, Self>) {
        self.read_fields(cx);
        self.submit(cx);
    }

    /// What the two inputs hold: address, key reference.
    #[cfg(feature = "headless")]
    pub(super) fn input_texts(&self, cx: &App) -> (String, String) {
        (
            self.url.read(cx).text().to_owned(),
            self.key.read(cx).text().to_owned(),
        )
    }
}

fn plural(n: usize, noun: &str) -> String {
    format!(
        "{} {noun}{}",
        format::int(n as u64),
        if n == 1 { "" } else { "s" }
    )
}

/// The models a check found, one fact per owner (a provider the proxy fronts).
fn models_section(check: &ProxyCheck) -> FactsSection {
    let mut owners: Vec<(Option<&str>, Vec<&str>)> = Vec::new();
    for model in &check.models {
        let owner = model.owned_by.as_deref();
        match owners.iter_mut().find(|(o, _)| *o == owner) {
            Some((_, ids)) => ids.push(model.id.as_str()),
            None => owners.push((owner, vec![model.id.as_str()])),
        }
    }
    owners.sort_by_key(|(owner, _)| owner.is_none());
    let mut section = FactsSection::new("Models").fact(Fact::new(
        "Available",
        if check.models.is_empty() {
            "None listed".to_owned()
        } else {
            plural(check.models.len(), "model")
        },
    ));
    for (owner, ids) in owners {
        let fact = Fact::new(owner.unwrap_or("Other"), ids.join(", "))
            .mono()
            .stacked();
        section = section.fact(if owner.is_some() {
            fact.mono_label()
        } else {
            fact
        });
    }
    section
}

impl AccountProxyCard {
    /// The two fields and the buttons that act on them.
    fn form_parts(&self, window: &Window, cx: &App) -> Vec<AnyElement> {
        let app = self.state.read(cx);
        let model = app.settings.endpoints.proxy();
        let form = model.form();
        let proxy = model.proxy();
        let busy = model.is_busy();
        let op = model.op().map(|op| op.kind);
        let connected = proxy.is_some();

        // Why a field is wrong: what the form says as it is typed, else the
        // words for the check that just failed, when they belong to the field.
        let key_ref =
            (!form.key_text().trim().is_empty()).then(|| SecretRef(form.key_text().trim().into()));
        let failure = model
            .failed()
            .map(|check| failure_copy(check, form.url_text(), key_ref.as_ref()));
        let failed_at = |field: ProxyField| {
            failure
                .as_ref()
                .filter(|f| f.field == field)
                .map(|f| f.text.clone())
        };
        let url_error = form
            .url_error()
            .map(str::to_owned)
            .or_else(|| failed_at(ProxyField::Url));
        let key_error = form.key_error().or_else(|| failed_at(ProxyField::Key));

        let url_field = Field::new(self.url.clone())
            .mono()
            .focused(self.url.focus_handle(cx).is_focused(window))
            .description("The address your CLIProxyAPI answers on.")
            .error(url_error);
        let key_field = Field::new(self.key.clone())
            .mono()
            .focused(self.key.focus_handle(cx).is_focused(window))
            .description(
                "Where fleetd reads the key: env:NAME, file:PATH or keychain:SERVICE/ACCOUNT. fleet never stores the key.",
            )
            .error(key_error);
        // With nothing connected the card leads with why and what to do.
        let mut out: Vec<AnyElement> = Vec::new();
        if !connected {
            out.push(
                InlineNote::new(
                    NoteTone::Info,
                    "Connect a CLIProxyAPI you run. fleetd checks it, lists its models, and sends new Claude and Codex sessions through it.",
                )
                .into_any_element(),
            );
        }
        out.push(
            FactsSection::new("Account proxy")
                .fact(Fact::element("Proxy URL", url_field).stacked())
                .fact(Fact::element("Client key (optional)", key_field).stacked())
                .into_any_element(),
        );

        let submit_label = match (op, connected) {
            (Some(ProxyOpKind::Connect), _) => "Checking\u{2026}",
            (_, true) => "Save",
            (_, false) => "Connect",
        };
        let can_submit = !busy && (!connected || form.differs_from(proxy));
        let mut buttons: Vec<AnyElement> = vec![
            Button::new("connect-account-proxy", submit_label)
                .size(ButtonSize::Compact)
                .variant(ButtonVariant::Primary)
                .disabled(!can_submit)
                .on_click(on_state(&self.state, AppState::connect_account_proxy))
                .into_any_element(),
        ];
        if connected {
            buttons.push(self.refresh_button(op, busy));
            buttons.push(
                Button::new("disconnect-account-proxy", "Disconnect")
                    .size(ButtonSize::Compact)
                    .variant(ButtonVariant::Secondary)
                    .disabled(busy)
                    .on_click(on_state(
                        &self.state,
                        AppState::request_disconnect_account_proxy,
                    ))
                    .into_any_element(),
            );
        }
        out.push(button_row(buttons));

        if let Some(kind) = op {
            let text = match kind {
                ProxyOpKind::Connect => checking(form.url_text().trim()),
                ProxyOpKind::Refresh => checking(proxy.map_or("", |p| p.url.as_str())),
                ProxyOpKind::Disconnect => "Disconnecting\u{2026}".to_owned(),
            };
            out.push(InlineNote::new(NoteTone::Working, text).into_any_element());
        }
        if let Some(failure) = failure.filter(|f| f.field == ProxyField::Connection) {
            out.push(InlineNote::new(NoteTone::Destructive, failure.text).into_any_element());
        }
        out.extend(request_error(model));
        out
    }

    fn refresh_button(&self, op: Option<ProxyOpKind>, busy: bool) -> AnyElement {
        Button::new(
            "refresh-account-proxy",
            if op == Some(ProxyOpKind::Refresh) {
                "Refreshing\u{2026}"
            } else {
                "Refresh models"
            },
        )
        .icon(IconName::RefreshCw)
        .size(ButtonSize::Compact)
        .variant(ButtonVariant::Secondary)
        .disabled(busy)
        .on_click(on_state(&self.state, AppState::refresh_account_proxy))
        .into_any_element()
    }

    /// A connection `config.toml` declares: read-only facts, and only a refresh.
    fn read_only_parts(&self, cx: &App) -> Vec<AnyElement> {
        let app = self.state.read(cx);
        let model = app.settings.endpoints.proxy();
        let Some(proxy) = model.proxy() else {
            return Vec::new();
        };
        let mut section = FactsSection::new("Account proxy")
            .fact(Fact::new("Address", proxy.url.clone()).mono())
            .fact(Fact::new("Set in", "config.toml"));
        if app.settings.paths.is_some() {
            section = section.fact(Fact::element(
                "Change it",
                Button::new("account-proxy-config", "Open config.toml")
                    .icon(IconName::FilePen)
                    .size(ButtonSize::Compact)
                    .variant(ButtonVariant::Secondary)
                    .on_click(on_state(&self.state, AppState::open_config_file)),
            ));
        }
        let mut out = vec![
            section.into_any_element(),
            button_row(vec![
                self.refresh_button(model.op().map(|op| op.kind), model.is_busy()),
            ]),
        ];
        if model.is_busy() {
            out.push(InlineNote::new(NoteTone::Working, checking(&proxy.url)).into_any_element());
        }
        if let Some(check) = model.failed() {
            let copy = failure_copy(check, &proxy.url, proxy.key.as_ref());
            out.push(InlineNote::new(NoteTone::Destructive, copy.text).into_any_element());
        }
        out.extend(request_error(model));
        out
    }

    /// What the saved connection routes and what its last check found.
    fn status_parts(&self, cx: &App) -> Vec<AnyElement> {
        let app = self.state.read(cx);
        let model = app.settings.endpoints.proxy();
        let Some(proxy) = model.proxy() else {
            return Vec::new();
        };
        let routes = proxy
            .routes
            .iter()
            .map(|kind| match kind {
                HarnessKind::Acp => "Antigravity",
                kind => family_label(*kind),
            })
            .collect::<Vec<_>>()
            .join(" and ");
        // The saved address: the field may hold a typed one that failed.
        let mut section = FactsSection::new("Connection");
        if !model.read_only() {
            section = section.fact(Fact::new("Address", proxy.url.clone()).mono());
        }
        section = section.fact(Fact::new(
            "Routes",
            if routes.is_empty() {
                "Nothing yet".to_owned()
            } else {
                routes
            },
        ));
        let mut after: Vec<AnyElement> = Vec::new();
        if let Some(check) = &proxy.check {
            if let Some(version) = &check.version {
                section = section.fact(Fact::new("Version", version.clone()).mono());
            }
            let now = clock::now(cx);
            clock::redraw_in(cx, format::ago_changes_in(check.checked_at, now));
            section = section.fact(Fact::new(
                "Last checked",
                format!(
                    "{} ({})",
                    format::ago(check.checked_at, now),
                    format::utc(check.checked_at)
                ),
            ));
            if check.ok {
                after.push(models_section(check).into_any_element());
            } else if model.failed().is_none() {
                // The words for a failed check show where it was started; a
                // failing check the daemon kept shows here.
                let copy = failure_copy(check, &proxy.url, proxy.key.as_ref());
                after.push(InlineNote::new(NoteTone::Destructive, copy.text).into_any_element());
            }
        }
        let mut out = vec![section.into_any_element()];
        out.extend(after);
        out
    }
}

/// The call itself failing (not connected, an older daemon), in the daemon's words.
fn request_error(model: &AccountProxyModel) -> Option<AnyElement> {
    model
        .request_error()
        .map(|reason| InlineNote::new(NoteTone::Destructive, reason.to_owned()).into_any_element())
}

fn checking(url: &str) -> String {
    let host = host_of(url);
    if host.is_empty() {
        "Checking the proxy\u{2026}".to_owned()
    } else {
        format!("Checking {host}\u{2026}")
    }
}

pub(super) fn button_row(buttons: Vec<AnyElement>) -> AnyElement {
    div()
        .flex()
        .flex_row()
        .items_center()
        .gap(px(space::INLINE))
        .children(buttons)
        .into_any_element()
}

impl Render for AccountProxyCard {
    fn render(&mut self, window: &mut Window, cx: &mut Context<'_, Self>) -> impl IntoElement {
        self.sync_inputs(cx);
        let model = self.state.read(cx).settings.endpoints.proxy();
        let mut parts: Vec<AnyElement> = Vec::new();
        match model.load() {
            ProxyLoad::Failed(reason) => parts.push(
                InlineNote::new(
                    NoteTone::Destructive,
                    format!("Could not read the account proxy: {reason}"),
                )
                .into_any_element(),
            ),
            ProxyLoad::Unknown | ProxyLoad::Unsupported => {
                parts.push(div().w_full().h(px(RESERVED_HEIGHT)).into_any_element());
            }
            ProxyLoad::Known(_) => {
                parts.push(
                    InlineNote::new(NoteTone::Warning, GOOGLE_ACCOUNT_RISK_NOTICE)
                        .into_any_element(),
                );
                // The form, its buttons and what they say sit close together;
                // the facts below are sections of their own.
                let form = if model.read_only() {
                    self.read_only_parts(cx)
                } else {
                    self.form_parts(window, cx)
                };
                parts.push(
                    div()
                        .w_full()
                        .flex()
                        .flex_col()
                        .gap(px(space::ITEM))
                        .children(form)
                        .into_any_element(),
                );
                parts.extend(self.status_parts(cx));
            }
        }
        div()
            .w_full()
            .flex()
            .flex_col()
            .gap(px(space::SECTION))
            .children(parts)
    }
}

/// The handle the headless harness finds the card by (the workspace does not
/// expose the detail view's children).
#[cfg(feature = "headless")]
pub(crate) mod headless {
    use gpui::{App, Entity, Global, WeakEntity};

    use super::AccountProxyCard;

    struct Handle(WeakEntity<AccountProxyCard>);

    impl Global for Handle {}

    pub(in crate::views) fn register(card: &Entity<AccountProxyCard>, cx: &mut App) {
        cx.set_global(Handle(card.downgrade()));
    }

    fn card(cx: &App) -> Option<Entity<AccountProxyCard>> {
        cx.try_global::<Handle>().and_then(|h| h.0.upgrade())
    }

    /// Types an address and a key reference into the card. `false` when no
    /// card is showing.
    pub(crate) fn fill(url: &str, key: &str, cx: &mut App) -> bool {
        card(cx)
            .map(|c| c.update(cx, |c, cx| c.fill(url, key, cx)))
            .is_some()
    }

    /// Presses Enter in a field of the card.
    pub(crate) fn press_enter(cx: &mut App) -> bool {
        card(cx)
            .map(|c| c.update(cx, AccountProxyCard::press_enter))
            .is_some()
    }

    /// What the card's inputs hold: address, key reference.
    pub(crate) fn input_texts(cx: &App) -> Option<(String, String)> {
        card(cx).map(|c| c.read(cx).input_texts(cx))
    }
}
