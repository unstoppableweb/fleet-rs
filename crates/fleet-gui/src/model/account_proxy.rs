//! What the account proxy card holds: the one `CLIProxyAPI` connection as the
//! daemon reports it, what the user has typed into the card, the one check
//! (connect, refresh or disconnect) in flight, and the words for a failed
//! check. Pure Rust: no GPUI.
//!
//! The card never holds a key. The key field takes a *reference* (`env:NAME`,
//! `file:PATH`, `keychain:SERVICE/ACCOUNT`); text that looks like the key
//! itself is dropped at once, and nothing here prints the field's text.

use std::fmt;

use fleet_core::endpoint::SecretRef;
use fleet_protocol::{AccountProxy, AccountProxyResult, EndpointSource, ProxyCheck, ProxyFailure};

use super::endpoint_form::{SecretInput, SecretProblem, classify_secret};
use super::endpoint_report::host_of;

const URL_HELP: &str =
    "Enter the proxy address, such as https://proxy.example.com or http://127.0.0.1:8317.";

/// What an operation on the connection does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyOpKind {
    /// Check the typed address and key, and save the connection when it works.
    Connect,
    /// Check the saved connection again and refresh its models.
    Refresh,
    /// Forget the saved connection.
    Disconnect,
}

/// An operation waiting for the daemon.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyOp {
    /// The number the answer carries.
    pub id: u64,
    /// What it does.
    pub kind: ProxyOpKind,
}

/// What the daemon did.
#[derive(Debug, Clone, PartialEq)]
pub enum ProxyDone {
    /// A connect or refresh ran: the check, and the connection as now saved.
    Checked(Box<AccountProxyResult>),
    /// The connection is gone.
    Removed,
}

/// What is known of the connection.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum ProxyLoad {
    /// Not read yet.
    #[default]
    Unknown,
    /// The daemon predates the account proxy connection.
    Unsupported,
    /// The daemon answered: the connection, or none.
    Known(Option<Box<AccountProxy>>),
    /// Reading failed; the words say why.
    Failed(String),
}

/// What the user typed. Debug never prints the key text.
#[derive(Clone, Default)]
pub struct ProxyForm {
    url: String,
    key: String,
    /// The key field was emptied because it held what looked like the key.
    pasted_key: bool,
    touched_key: bool,
    submitted: bool,
}

impl fmt::Debug for ProxyForm {
    /// Never prints the key field: it may briefly hold a pasted key.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyForm")
            .field("url", &self.url)
            .field("key", &format_args!("<{} chars>", self.key.chars().count()))
            .field("pasted_key", &self.pasted_key)
            .field("submitted", &self.submitted)
            .finish_non_exhaustive()
    }
}

impl ProxyForm {
    /// The address field.
    #[must_use]
    pub fn url_text(&self) -> &str {
        &self.url
    }

    /// The key reference field.
    #[must_use]
    pub fn key_text(&self) -> &str {
        &self.key
    }

    /// Sets the address (the user typed).
    pub fn set_url(&mut self, text: &str) {
        text.clone_into(&mut self.url);
    }

    /// Sets the key reference (the user typed). Emptying the field keeps the
    /// pasted-key explanation: that is the view clearing its input, not a new key.
    pub fn set_key(&mut self, text: &str) {
        text.clone_into(&mut self.key);
        self.touched_key = true;
        if !text.is_empty() {
            self.pasted_key = false;
        }
    }

    /// Drops a key-looking text at once and says whether it did, so the view
    /// clears its input too. The explanation ([`SecretProblem::LooksLikeKey`])
    /// shows until a new key text is typed. Call after every edit.
    pub fn drop_pasted_key(&mut self) -> bool {
        if matches!(
            classify_secret(&self.key),
            SecretInput::Rejected(SecretProblem::LooksLikeKey)
        ) {
            self.key.clear();
            self.touched_key = true;
            self.pasted_key = true;
            return true;
        }
        false
    }

    /// Under the address field: only when it is empty after a connect attempt.
    /// The daemon normalizes and checks the rest (it adds `https://` when
    /// there is no scheme), so no parsing happens here.
    #[must_use]
    pub fn url_error(&self) -> Option<&'static str> {
        (self.submitted && self.url.trim().is_empty()).then_some(URL_HELP)
    }

    /// Under the key field: why the text is not a usable reference. An empty
    /// field is fine (the key is optional).
    #[must_use]
    pub fn key_error(&self) -> Option<String> {
        if self.pasted_key {
            return Some(SecretProblem::LooksLikeKey.to_string());
        }
        match classify_secret(&self.key) {
            SecretInput::Rejected(problem) if self.touched_key || self.submitted => {
                Some(problem.to_string())
            }
            _ => None,
        }
    }

    /// The trimmed address and the key reference, when the form can be sent;
    /// otherwise marks it submitted so the errors show.
    pub fn submit(&mut self) -> Option<(String, Option<SecretRef>)> {
        self.submitted = true;
        let key = match classify_secret(&self.key) {
            SecretInput::Empty => None,
            SecretInput::Reference(reference) => Some(reference),
            SecretInput::Rejected(_) => return None,
        };
        let url = self.url.trim();
        if url.is_empty() || self.pasted_key {
            return None;
        }
        Some((url.to_owned(), key))
    }

    /// Whether the fields differ from `proxy` (address and key reference
    /// text); with no connection, whether an address is typed.
    #[must_use]
    pub fn differs_from(&self, proxy: Option<&AccountProxy>) -> bool {
        match proxy {
            None => !self.url.trim().is_empty(),
            Some(p) => {
                self.url.trim() != p.url
                    || self.key.trim() != p.key.as_ref().map_or("", |k| k.0.as_str())
            }
        }
    }

    fn filled(proxy: &AccountProxy) -> Self {
        Self {
            url: proxy.url.clone(),
            key: proxy
                .key
                .as_ref()
                .map(|k| k.0.to_string())
                .unwrap_or_default(),
            ..Self::default()
        }
    }
}

// -- the words for a failed check ----------------------------------------------

/// Where a failure sentence shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Field {
    /// Under the address field.
    Url,
    /// Under the key field.
    Key,
    /// With the connection itself.
    Connection,
}

/// The sentence for one failed check, and where it goes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailureCopy {
    /// Where to show it.
    pub field: Field,
    /// One or two sentences: what happened, then what to do.
    pub text: String,
}

/// What a key reference names, for the words around it: the variable, the
/// path or the keychain item. Never a key value.
fn credentials_text(key: Option<&SecretRef>) -> String {
    let Some(key) = key else {
        return "fleetd could not read the key.".to_owned();
    };
    let text = key.0.as_str();
    if let Some(name) = text.strip_prefix("env:") {
        format!(
            "fleetd could not read the environment variable {name}. Set it where fleetd runs, then restart fleetd."
        )
    } else if let Some(path) = text.strip_prefix("file:") {
        format!(
            "fleetd could not read the file {path}. Check that it exists and fleetd can read it."
        )
    } else if let Some(item) = text.strip_prefix("keychain:") {
        format!(
            "fleetd could not read the keychain item {item}. Check that it exists and fleetd may read it."
        )
    } else {
        "fleetd could not read the key.".to_owned()
    }
}

/// The words for a failed `check` of the proxy at `url` with the key `key`
/// names: what happened, then what to do. A check without a reason reads as an
/// unknown one. The daemon's note on a failure carries no secret, and nothing
/// here prints the key reference beyond the name it holds.
#[must_use]
pub fn failure_copy(check: &ProxyCheck, url: &str, key: Option<&SecretRef>) -> FailureCopy {
    let host = host_of(url.trim());
    let (host, lead) = if host.is_empty() {
        ("the proxy".to_owned(), "The proxy".to_owned())
    } else {
        (host.clone(), host)
    };
    let (field, text) = match check.failure.unwrap_or(ProxyFailure::Other) {
        ProxyFailure::BadUrl => (Field::Url, URL_HELP.to_owned()),
        ProxyFailure::Dns => (
            Field::Url,
            format!("{lead} did not resolve. Check the address for typos."),
        ),
        ProxyFailure::Refused => (
            Field::Url,
            format!("Nothing answered at {host}. Check the address and that CLIProxyAPI is running."),
        ),
        ProxyFailure::Tls => (
            Field::Url,
            format!(
                "The secure connection to {host} failed. Check the scheme (https:// or http://) and the server's certificate."
            ),
        ),
        ProxyFailure::Timeout => (
            Field::Url,
            format!(
                "{lead} did not answer in time. Check that the server is running and reachable from fleetd's machine."
            ),
        ),
        ProxyFailure::NotProxy => (
            Field::Url,
            format!("{lead} answered, but it isn't a CLIProxyAPI server. Check the address and port."),
        ),
        ProxyFailure::Unauthorized => (
            Field::Key,
            if key.is_some() {
                "The proxy refused that key. Check the key it names. After 5 wrong keys the proxy blocks this machine for 30 minutes."
            } else {
                "The proxy wants a client key. Add a reference to it, such as env:CPA_CLIENT_KEY."
            }
            .to_owned(),
        ),
        ProxyFailure::Blocked => (
            Field::Key,
            "The proxy blocked this machine after too many wrong keys. Try again in 30 minutes."
                .to_owned(),
        ),
        ProxyFailure::Credentials => (Field::Key, credentials_text(key)),
        ProxyFailure::ServerError => {
            let status = check
                .status
                .map(|s| format!(" (status {s})"))
                .unwrap_or_default();
            (
                Field::Connection,
                format!("The proxy answered with an error{status}. Check its logs, then try again."),
            )
        }
        ProxyFailure::Other => {
            let mut text = "Something went wrong talking to the proxy. Try again.".to_owned();
            if let Some(note) = &check.message {
                text.push(' ');
                text.push_str(note);
            }
            (Field::Connection, text)
        }
    };
    FailureCopy { field, text }
}

// -- the card's model ----------------------------------------------------------

/// The account proxy card's data.
#[derive(Debug)]
pub struct AccountProxyModel {
    load: ProxyLoad,
    form: ProxyForm,
    /// The user has not typed since the form was last filled from the daemon.
    form_synced: bool,
    op: Option<ProxyOp>,
    next_op: u64,
    failed: Option<ProxyCheck>,
    request_error: Option<String>,
    disconnect_staged: bool,
    /// The URL and key text as they were when the connect in flight was
    /// sent; a successful answer refills the form only if they still are.
    sent_text: Option<(String, String)>,
}

impl Default for AccountProxyModel {
    fn default() -> Self {
        Self {
            load: ProxyLoad::Unknown,
            form: ProxyForm::default(),
            form_synced: true,
            op: None,
            next_op: 0,
            failed: None,
            request_error: None,
            disconnect_staged: false,
            sent_text: None,
        }
    }
}

impl AccountProxyModel {
    /// What is known of the connection.
    #[must_use]
    pub const fn load(&self) -> &ProxyLoad {
        &self.load
    }

    /// Whether the daemon has the account proxy connection (the card shows).
    #[must_use]
    pub const fn supported(&self) -> bool {
        matches!(self.load, ProxyLoad::Known(_) | ProxyLoad::Failed(_))
    }

    /// The saved connection.
    #[must_use]
    pub fn proxy(&self) -> Option<&AccountProxy> {
        match &self.load {
            ProxyLoad::Known(proxy) => proxy.as_deref(),
            _ => None,
        }
    }

    /// Whether the connection is declared in `config.toml`: it can be
    /// refreshed but not changed or removed here.
    #[must_use]
    pub fn read_only(&self) -> bool {
        self.proxy()
            .is_some_and(|p| p.source == EndpointSource::Config)
    }

    /// Takes a read of the connection (`None`: the daemon lacks the feature).
    /// A connection fills the form unless the user has typed since the last
    /// fill, so a reload never eats typing.
    pub fn loaded(&mut self, read: Option<Result<Option<AccountProxy>, String>>) {
        self.load = match read {
            None => ProxyLoad::Unsupported,
            Some(Err(message)) => ProxyLoad::Failed(message),
            Some(Ok(proxy)) => {
                if self.form_synced {
                    self.form = proxy.as_ref().map(ProxyForm::filled).unwrap_or_default();
                }
                ProxyLoad::Known(proxy.map(Box::new))
            }
        };
    }

    /// What the user typed.
    #[must_use]
    pub const fn form(&self) -> &ProxyForm {
        &self.form
    }

    /// The form, for an edit: the form counts as typed in from now on.
    pub const fn form_mut(&mut self) -> &mut ProxyForm {
        self.form_synced = false;
        &mut self.form
    }

    fn begin(&mut self, kind: ProxyOpKind) -> u64 {
        self.next_op += 1;
        self.failed = None;
        self.request_error = None;
        self.op = Some(ProxyOp {
            id: self.next_op,
            kind,
        });
        self.next_op
    }

    /// Starts a connect or save: the number, address and key reference to
    /// send. `None` while busy, for a connection `config.toml` declares, or
    /// when the form is not valid (its errors show then).
    pub fn begin_connect(&mut self) -> Option<(u64, String, Option<SecretRef>)> {
        if self.is_busy() || self.read_only() {
            return None;
        }
        let (url, key) = self.form.submit()?;
        self.sent_text = Some((
            self.form.url_text().to_owned(),
            self.form.key_text().to_owned(),
        ));
        Some((self.begin(ProxyOpKind::Connect), url, key))
    }

    /// Starts a re-check of the saved connection; `None` while busy or with
    /// no connection.
    pub fn begin_refresh(&mut self) -> Option<u64> {
        if self.is_busy() || self.proxy().is_none() {
            return None;
        }
        Some(self.begin(ProxyOpKind::Refresh))
    }

    /// Starts forgetting the connection; `None` while busy, with no
    /// connection or for one `config.toml` declares.
    pub fn begin_disconnect(&mut self) -> Option<u64> {
        if self.is_busy() || self.proxy().is_none() || self.read_only() {
            return None;
        }
        self.disconnect_staged = false;
        Some(self.begin(ProxyOpKind::Disconnect))
    }

    /// The operation in flight.
    #[must_use]
    pub const fn op(&self) -> Option<&ProxyOp> {
        self.op.as_ref()
    }

    /// Whether an operation is in flight.
    #[must_use]
    pub const fn is_busy(&self) -> bool {
        self.op.is_some()
    }

    /// Takes the answer of operation `id`; an answer for another number is
    /// stale and ignored.
    ///
    /// A check keeps what the daemon reports (a failed save reports the
    /// previous connection) and the typed values; a failed one is kept for
    /// [`failed`](Self::failed). A successful connect refills the form with
    /// the connection as saved. A request that failed outright
    /// ([`request_error`](Self::request_error)) changes nothing else.
    pub fn finish(&mut self, id: u64, result: Result<ProxyDone, String>) {
        let Some(op) = self.op.take_if(|op| op.id == id) else {
            return;
        };
        match result {
            Err(message) => self.request_error = Some(message),
            Ok(ProxyDone::Removed) => {
                self.load = ProxyLoad::Known(None);
                self.form = ProxyForm::default();
                self.form_synced = true;
            }
            Ok(ProxyDone::Checked(result)) => {
                let AccountProxyResult { check, proxy } = *result;
                if check.ok {
                    let sent = self.sent_text.take();
                    let unedited = sent.is_some_and(|(url, key)| {
                        url == self.form.url_text() && key == self.form.key_text()
                    });
                    // Edits made while the check ran are the user's; keep them.
                    if op.kind == ProxyOpKind::Connect
                        && unedited
                        && let Some(proxy) = &proxy
                    {
                        self.form = ProxyForm::filled(proxy);
                        self.form_synced = true;
                    }
                } else {
                    self.failed = Some(check);
                }
                self.load = ProxyLoad::Known(proxy.map(Box::new));
            }
        }
    }

    /// The last failed check of a connect or refresh, until the next
    /// operation starts.
    #[must_use]
    pub const fn failed(&self) -> Option<&ProxyCheck> {
        self.failed.as_ref()
    }

    /// Why the last request did not get an answer (not connected, an older
    /// daemon), until the next operation starts.
    #[must_use]
    pub fn request_error(&self) -> Option<&str> {
        self.request_error.as_deref()
    }

    /// Notes that a disconnect confirmation is open.
    pub const fn stage_disconnect(&mut self) {
        self.disconnect_staged = true;
    }

    /// Whether the open confirmation is about the connection.
    #[must_use]
    pub const fn disconnect_staged(&self) -> bool {
        self.disconnect_staged
    }

    /// The confirmation closed or is about something else.
    pub const fn unstage_disconnect(&mut self) {
        self.disconnect_staged = false;
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::Timestamp;
    use fleet_core::model::HarnessKind;
    use fleet_protocol::ProxyModel;

    use super::*;

    const PASTED: &str = "sk-ant-api03-abcdefghijklmnopqrstuvwxyzabcd";

    fn check(failure: Option<ProxyFailure>) -> ProxyCheck {
        ProxyCheck {
            ok: failure.is_none(),
            failure,
            status: None,
            version: failure.is_none().then(|| "8.0.27".to_owned()),
            models: if failure.is_none() {
                vec![ProxyModel {
                    id: "claude-sonnet-4-5".into(),
                    owned_by: Some("anthropic".into()),
                }]
            } else {
                Vec::new()
            },
            checked_at: Timestamp(0),
            elapsed_ms: 12,
            message: None,
        }
    }

    fn proxy(url: &str, key: Option<&str>, source: EndpointSource) -> AccountProxy {
        AccountProxy {
            name: "cpa".into(),
            url: url.to_owned(),
            key: key.map(|k| SecretRef(k.into())),
            source,
            routes: vec![HarnessKind::Claude, HarnessKind::Codex],
            check: Some(check(None)),
        }
    }

    fn answer(failure: Option<ProxyFailure>, saved: Option<AccountProxy>) -> ProxyDone {
        ProxyDone::Checked(Box::new(AccountProxyResult {
            check: check(failure),
            proxy: saved,
        }))
    }

    fn typed(model: &mut AccountProxyModel, url: &str, key: &str) {
        model.form_mut().set_url(url);
        model.form_mut().set_key(key);
        model.form_mut().drop_pasted_key();
    }

    #[test]
    fn connecting_from_empty_checks_then_shows_the_saved_connection() {
        let mut m = AccountProxyModel::default();
        m.loaded(Some(Ok(None)));
        assert!(m.supported() && m.proxy().is_none());
        typed(&mut m, " 127.0.0.1:8317 ", "env:CPA_CLIENT_KEY");
        let (id, url, key) = m.begin_connect().expect("valid");
        assert_eq!(url, "127.0.0.1:8317");
        assert_eq!(key, Some(SecretRef("env:CPA_CLIENT_KEY".into())));
        assert!(m.is_busy());
        assert_eq!(m.op().map(|o| o.kind), Some(ProxyOpKind::Connect));
        assert!(m.begin_connect().is_none() && m.begin_refresh().is_none());
        let saved = proxy(
            "http://127.0.0.1:8317",
            Some("env:CPA_CLIENT_KEY"),
            EndpointSource::Store,
        );
        m.finish(id, Ok(answer(None, Some(saved.clone()))));
        assert!(!m.is_busy() && m.failed().is_none() && m.request_error().is_none());
        assert_eq!(m.proxy(), Some(&saved));
        assert_eq!(m.form().url_text(), "http://127.0.0.1:8317", "as saved");
        assert!(!m.form().differs_from(m.proxy()));
    }

    #[test]
    fn edits_made_while_a_connect_runs_survive_its_success() {
        let mut m = AccountProxyModel::default();
        m.loaded(Some(Ok(None)));
        typed(&mut m, "127.0.0.1:8317", "");
        let (id, _, _) = m.begin_connect().expect("valid");
        m.form_mut().set_url("127.0.0.1:9999");
        let saved = proxy("http://127.0.0.1:8317", None, EndpointSource::Store);
        m.finish(id, Ok(answer(None, Some(saved.clone()))));
        assert_eq!(m.proxy(), Some(&saved));
        assert_eq!(m.form().url_text(), "127.0.0.1:9999", "the edit stays");
        assert!(m.form().differs_from(m.proxy()), "so Save is offered");
    }

    #[test]
    fn a_failed_save_keeps_what_was_typed_and_the_previous_connection() {
        let previous = proxy("http://old:8317", None, EndpointSource::Store);
        let mut m = AccountProxyModel::default();
        m.loaded(Some(Ok(Some(previous.clone()))));
        typed(&mut m, "http://new:8317", "env:KEY");
        let (id, ..) = m.begin_connect().expect("valid");
        m.finish(
            id,
            Ok(answer(Some(ProxyFailure::Refused), Some(previous.clone()))),
        );
        assert_eq!(m.proxy(), Some(&previous));
        assert_eq!(
            m.failed().and_then(|c| c.failure),
            Some(ProxyFailure::Refused)
        );
        assert_eq!(m.form().url_text(), "http://new:8317");
        assert_eq!(m.form().key_text(), "env:KEY");
        assert!(m.form().differs_from(m.proxy()));
        // The next operation clears the failure.
        m.begin_connect().expect("valid again");
        assert!(m.failed().is_none());
    }

    #[test]
    fn a_stale_answer_is_ignored_and_a_request_error_changes_nothing_else() {
        let mut m = AccountProxyModel::default();
        m.loaded(Some(Ok(Some(proxy(
            "http://p",
            None,
            EndpointSource::Store,
        )))));
        let id = m.begin_refresh().expect("has a connection");
        m.finish(id + 1, Ok(ProxyDone::Removed));
        assert!(m.is_busy() && m.proxy().is_some(), "stale: nothing changed");
        m.finish(id, Err("Not connected to fleetd.".into()));
        assert!(!m.is_busy() && m.proxy().is_some());
        assert_eq!(m.request_error(), Some("Not connected to fleetd."));
    }

    #[test]
    fn a_config_connection_can_be_refreshed_but_not_changed_or_removed() {
        let mut m = AccountProxyModel::default();
        m.loaded(Some(Ok(Some(proxy(
            "http://127.0.0.1:8317",
            None,
            EndpointSource::Config,
        )))));
        assert!(m.read_only());
        assert!(m.begin_connect().is_none());
        assert!(m.begin_disconnect().is_none());
        assert!(m.begin_refresh().is_some());
    }

    #[test]
    fn a_removal_forgets_the_connection_and_the_form() {
        let mut m = AccountProxyModel::default();
        m.loaded(Some(Ok(Some(proxy(
            "http://p",
            Some("env:K"),
            EndpointSource::Store,
        )))));
        m.stage_disconnect();
        assert!(m.disconnect_staged());
        let id = m.begin_disconnect().expect("stored");
        assert!(!m.disconnect_staged());
        m.finish(id, Ok(ProxyDone::Removed));
        assert_eq!(m.load(), &ProxyLoad::Known(None));
        assert_eq!((m.form().url_text(), m.form().key_text()), ("", ""));
    }

    #[test]
    fn a_pasted_key_is_dropped_never_printed_and_blocks_the_send() {
        let mut m = AccountProxyModel::default();
        m.loaded(Some(Ok(None)));
        m.form_mut().set_url("http://p:8317");
        m.form_mut().set_key(PASTED);
        assert!(m.form_mut().drop_pasted_key(), "the view clears its input");
        assert_eq!(m.form().key_text(), "");
        let explanation = m.form().key_error().expect("explained");
        assert!(explanation.contains("environment variable"));
        assert!(!explanation.contains(PASTED));
        assert!(!format!("{m:?}").contains(PASTED));
        assert!(m.begin_connect().is_none(), "blocked until a reference");
        assert!(!m.is_busy());
        // The view clearing its input is not a new key.
        m.form_mut().set_key("");
        assert!(m.form().key_error().is_some());
        m.form_mut().set_key("env:CPA_CLIENT_KEY");
        assert!(m.form().key_error().is_none());
        assert!(m.begin_connect().is_some());
    }

    #[test]
    fn the_key_is_optional_and_a_bad_reference_shows_once_touched() {
        let mut f = ProxyForm::default();
        f.set_url("http://p");
        assert!(f.key_error().is_none(), "empty is fine");
        assert!(matches!(f.submit(), Some((_, None))));
        f.set_key("nonsense");
        assert!(f.key_error().is_some());
        assert!(f.submit().is_none());
        f.set_key("");
        assert!(f.key_error().is_none());
        // The address error waits for a send.
        let mut f = ProxyForm::default();
        assert!(f.url_error().is_none());
        assert!(f.submit().is_none());
        assert!(f.url_error().is_some());
        f.set_url("  ");
        assert!(f.url_error().is_some(), "blank is empty");
    }

    #[test]
    fn a_reload_does_not_overwrite_what_the_user_is_typing() {
        let mut m = AccountProxyModel::default();
        m.loaded(Some(Ok(Some(proxy(
            "http://a",
            None,
            EndpointSource::Store,
        )))));
        assert_eq!(m.form().url_text(), "http://a", "filled while untouched");
        m.loaded(Some(Ok(Some(proxy(
            "http://b",
            None,
            EndpointSource::Store,
        )))));
        assert_eq!(m.form().url_text(), "http://b", "still untouched: follows");
        m.form_mut().set_url("http://typed");
        m.loaded(Some(Ok(Some(proxy(
            "http://c",
            None,
            EndpointSource::Store,
        )))));
        assert_eq!(m.form().url_text(), "http://typed");
        assert_eq!(m.proxy().map(|p| p.url.as_str()), Some("http://c"));
    }

    #[test]
    fn an_older_daemon_has_no_card_and_a_failed_read_keeps_it() {
        let mut m = AccountProxyModel::default();
        assert!(!m.supported() && m.load() == &ProxyLoad::Unknown);
        m.loaded(None);
        assert!(!m.supported() && m.load() == &ProxyLoad::Unsupported);
        m.loaded(Some(Err("boom".into())));
        assert!(m.supported() && m.proxy().is_none());
    }

    #[test]
    fn every_failure_has_plain_copy_in_the_right_place() {
        use ProxyFailure::*;
        let key = SecretRef("env:CPA_CLIENT_KEY".into());
        for failure in [
            BadUrl,
            Dns,
            Refused,
            Tls,
            Timeout,
            NotProxy,
            Unauthorized,
            Blocked,
            Credentials,
            ServerError,
            Other,
        ] {
            for (url, key) in [("https://proxy.example.com", Some(&key)), ("", None)] {
                let copy = failure_copy(&check(Some(failure)), url, key);
                assert!(!copy.text.is_empty(), "{failure:?}");
                assert!(!copy.text.contains('\u{2014}'), "{failure:?}: no em dash");
                assert!(!copy.text.contains('{'), "{failure:?}: filled in");
            }
        }
        let on = |failure, url| failure_copy(&check(Some(failure)), url, None);
        assert_eq!(on(Dns, "https://p.test/x").field, Field::Url);
        assert_eq!(
            on(Dns, "https://p.test/x").text,
            "p.test did not resolve. Check the address for typos."
        );
        assert!(on(Timeout, "").text.starts_with("The proxy did not answer"));
        assert_eq!(on(Blocked, "p").field, Field::Key);
        assert_eq!(on(ServerError, "p").field, Field::Connection);
        assert!(on(Unauthorized, "p").text.contains("wants a client key"));
        let with_key = failure_copy(&check(Some(Unauthorized)), "p", Some(&key));
        assert!(with_key.text.contains("refused that key"));
        let mut bad_gateway = check(Some(ServerError));
        bad_gateway.status = Some(502);
        assert!(
            failure_copy(&bad_gateway, "p", None)
                .text
                .contains("(status 502)")
        );
        let mut odd = check(Some(Other));
        odd.message = Some("The answer was not JSON.".into());
        assert!(
            failure_copy(&odd, "p", None)
                .text
                .ends_with("The answer was not JSON.")
        );
    }

    #[test]
    fn the_credentials_copy_names_what_could_not_be_read() {
        let on = |key: Option<&str>| {
            let key = key.map(|k| SecretRef(k.into()));
            failure_copy(&check(Some(ProxyFailure::Credentials)), "p", key.as_ref()).text
        };
        assert!(on(Some("env:CPA_CLIENT_KEY")).contains("environment variable CPA_CLIENT_KEY"));
        assert!(on(Some("file:/etc/cpa.key")).contains("file /etc/cpa.key"));
        assert!(on(Some("keychain:fleet/cpa")).contains("keychain item fleet/cpa"));
        assert_eq!(on(None), "fleetd could not read the key.");
    }
}
