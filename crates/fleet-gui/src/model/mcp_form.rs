//! The add/edit form of one managed MCP server. Pure Rust: no GPUI.
//!
//! Config (name, command, arguments, URL, header and variable names, OAuth
//! settings) is shown and edited as text. Every secret is a **slot**, and a
//! slot is write-only: the form says whether fleet holds a value (`stored`)
//! and lets the person set, replace or clear it, or point it at a reference
//! they manage (`env:`, `file:`, `keychain:`), but a stored value is never
//! read back or shown.
//!
//! A typed value lives in the form only until [`McpForm::submit`], which moves
//! it into the save request ([`McpSave`]) and leaves the form holding none;
//! the bridge sends it once (`set_mcp_server_secret`, after the `put`) and
//! drops it. Nothing here prints a value: the `Debug` output counts bytes.

use std::fmt;

use fleet_core::mcp_servers::{
    CallbackHost, McpAuth, McpCallback, McpSecretSlotId, McpServerConfig, McpServerEntry,
    McpServerName, McpServerSource, McpServerTransport, SecretSlot,
};
use fleet_protocol::McpSecretValue;

use super::endpoint_form::{SecretInput, SecretProblem, classify_secret};

/// How the server is reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportKind {
    /// A command the harness starts.
    Stdio,
    /// A streamable HTTP endpoint.
    Http,
}

/// How an HTTP server authenticates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthKind {
    /// Nothing beyond the headers.
    None,
    /// `Authorization: Bearer` with a slot.
    Bearer,
    /// Fleet signs in and refreshes the token.
    OAuth,
}

/// Where a slot's value comes from, as chosen in the form.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotMode {
    /// fleet keeps the value (typed here, write-only).
    Value,
    /// A reference the person manages.
    Reference,
}

/// One secret slot of the form.
#[derive(Clone, PartialEq, Eq)]
pub struct SlotField {
    /// Value or reference.
    pub mode: SlotMode,
    /// The reference as typed (`Reference` mode).
    pub reference: String,
    /// A new value typed in `Value` mode; empty keeps what fleet holds.
    value: String,
    /// fleet holds a value for this slot (and the person has not cleared it).
    stored: bool,
}

impl fmt::Debug for SlotField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SlotField")
            .field("mode", &self.mode)
            .field("reference", &self.reference)
            .field("value", &format_args!("<{} bytes>", self.value.len()))
            .field("stored", &self.stored)
            .finish()
    }
}

impl Default for SlotField {
    fn default() -> Self {
        Self {
            mode: SlotMode::Value,
            reference: String::new(),
            value: String::new(),
            stored: false,
        }
    }
}

impl SlotField {
    fn of(slot: &SecretSlot) -> Self {
        match slot {
            SecretSlot::Unset => Self::default(),
            SecretSlot::Ref(reference) => Self {
                mode: SlotMode::Reference,
                reference: reference.0.to_string(),
                ..Self::default()
            },
            SecretSlot::Stored => Self {
                stored: true,
                ..Self::default()
            },
        }
    }

    /// fleet holds a value for this slot.
    #[must_use]
    pub const fn stored(&self) -> bool {
        self.stored
    }

    /// A new value has been typed (its length only: the form never shows it).
    #[must_use]
    pub fn has_value(&self) -> bool {
        !self.value.is_empty()
    }

    /// The slot the `put` carries. A new value is set after the `put`, so a
    /// slot that was not stored goes as `unset` until then (the daemon
    /// refuses a `stored` it does not hold).
    fn slot(&self) -> Result<SecretSlot, String> {
        match self.mode {
            SlotMode::Value if self.stored => Ok(SecretSlot::Stored),
            SlotMode::Value => Ok(SecretSlot::Unset),
            SlotMode::Reference => match classify_secret(&self.reference) {
                SecretInput::Empty => Ok(SecretSlot::Unset),
                SecretInput::Reference(reference) => Ok(SecretSlot::Ref(reference)),
                SecretInput::Rejected(SecretProblem::LooksLikeKey) => Err(
                    "That looks like the value itself. Choose Value to have fleet keep it."
                        .to_owned(),
                ),
                SecretInput::Rejected(SecretProblem::BadEnv) => Err(
                    "env: needs a variable name of letters, digits and _, such as env:GITHUB_TOKEN."
                        .to_owned(),
                ),
                SecretInput::Rejected(SecretProblem::BadFile) => {
                    Err("file: needs an absolute path, or one starting with ~/.".to_owned())
                }
                SecretInput::Rejected(SecretProblem::BadKeychain) => {
                    Err("keychain: needs SERVICE/ACCOUNT.".to_owned())
                }
                SecretInput::Rejected(SecretProblem::UnknownScheme) => Err(
                    "Start with env:, file: or keychain:, such as env:GITHUB_TOKEN.".to_owned(),
                ),
            },
        }
    }
}

/// One environment variable (stdio) or header (HTTP): a name and its slot.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Pair {
    /// Variable or header name. Set it with [`McpForm::set_key`].
    pub key: String,
    /// Its value's slot.
    pub slot: SlotField,
    /// The vault key (`env/KEY`, `header/name`) fleet holds this row's value
    /// under: a row renamed away from it holds nothing.
    held: Option<String>,
}

/// The vault key of a row named `key` in `list` (a header's in lower case).
fn vault_key(list: PairList, key: &str) -> String {
    let key = key.trim().to_owned();
    match list {
        PairList::Env => McpSecretSlotId::Env { key },
        PairList::Headers => McpSecretSlotId::Header { name: key },
    }
    .key()
}

/// Which slot of the form.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotKey {
    /// An environment variable's (stdio), by row.
    Env(usize),
    /// A header's (HTTP), by row.
    Header(usize),
    /// The bearer token.
    Bearer,
    /// The OAuth client secret.
    ClientSecret,
}

/// Which list of pairs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PairList {
    /// Environment variables.
    Env,
    /// Headers.
    Headers,
}

/// What a submitted form sends: the config (slots, no values), the revision
/// it edits (`None`: a new server) and the values to set after the `put`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpSave {
    /// The config to `put`.
    pub config: McpServerConfig,
    /// The revision being replaced; `None` for a new server.
    pub expected_revision: Option<u64>,
    /// Values typed in the form, set one by one after the `put`. Their
    /// `Debug` is redacted.
    pub secrets: Vec<(McpSecretSlotId, McpSecretValue)>,
}

impl McpSave {
    /// What a typed value reads as in [`Self::redacted`].
    pub const REDACTED: &'static str = "<redacted>";

    /// A copy without the typed values: each slot is kept, its value
    /// replaced by [`Self::REDACTED`]. What may outlive the request.
    #[must_use]
    pub fn redacted(&self) -> Self {
        Self {
            config: self.config.clone(),
            expected_revision: self.expected_revision,
            secrets: self
                .secrets
                .iter()
                .map(|(slot, _)| (slot.clone(), McpSecretValue::from(Self::REDACTED)))
                .collect(),
        }
    }
}

/// Everything wrong with the form now, in words, by field.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct McpFormErrors {
    /// The name.
    pub name: Option<String>,
    /// The command (stdio).
    pub command: Option<String>,
    /// The URL (HTTP).
    pub url: Option<String>,
    /// A variable or header name, by list and row.
    pub keys: Vec<(PairList, usize, String)>,
    /// A slot's reference.
    pub slots: Vec<(SlotKey, String)>,
    /// The fixed callback's port or path.
    pub callback: Option<String>,
    /// What the daemon's own rules refuse that no field above covers.
    pub config: Option<String>,
}

impl McpFormErrors {
    /// Whether nothing is wrong.
    #[must_use]
    pub fn is_clear(&self) -> bool {
        *self == Self::default()
    }

    /// The problem with a key name, if any.
    #[must_use]
    pub fn key(&self, list: PairList, row: usize) -> Option<&str> {
        self.keys
            .iter()
            .find(|(l, r, _)| *l == list && *r == row)
            .map(|(_, _, e)| e.as_str())
    }

    /// The problem with a slot, if any.
    #[must_use]
    pub fn slot(&self, key: SlotKey) -> Option<&str> {
        self.slots
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, e)| e.as_str())
    }
}

/// The add or edit form.
#[derive(Debug, Clone)]
pub struct McpForm {
    editing: Option<(McpServerName, u64, McpServerSource)>,
    initial: Option<McpServerConfig>,
    taken: Vec<McpServerName>,
    /// A save was tried: empty required fields show their error too.
    attempted: bool,
    /// The catalog name (fixed while editing).
    pub name: String,
    /// Optional description.
    pub description: String,
    /// Stdio or HTTP.
    pub transport: TransportKind,
    /// Stdio: the executable.
    pub command: String,
    /// Stdio: the arguments, one field each, kept exactly as typed.
    pub args: Vec<String>,
    /// Stdio: environment variables.
    pub env: Vec<Pair>,
    /// HTTP: the URL.
    pub url: String,
    /// HTTP: headers.
    pub headers: Vec<Pair>,
    /// HTTP: authentication.
    pub auth: AuthKind,
    /// Bearer: the token's slot.
    pub bearer: SlotField,
    /// OAuth: scopes, separated by spaces.
    pub scopes: String,
    /// OAuth: a public client id (for providers without registration).
    pub client_id: String,
    /// OAuth: the client secret's slot (only with a client id).
    pub client_secret: SlotField,
    /// OAuth: use a fixed loopback callback the provider registered.
    pub fixed_callback: bool,
    /// The fixed callback's host.
    pub callback_host: CallbackHost,
    /// The fixed callback's port, as typed.
    pub callback_port: String,
    /// The fixed callback's path.
    pub callback_path: String,
}

fn pairs(list: PairList, pairs: &[(String, SecretSlot)]) -> Vec<Pair> {
    pairs
        .iter()
        .map(|(key, slot)| Pair {
            key: key.clone(),
            slot: SlotField::of(slot),
            held: matches!(slot, SecretSlot::Stored).then(|| vault_key(list, key)),
        })
        .collect()
}

fn env_key_ok(key: &str) -> bool {
    !key.is_empty()
        && !key.starts_with(|c: char| c.is_ascii_digit())
        && key.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

fn header_ok(key: &str) -> bool {
    !key.is_empty()
        && key
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&c))
}

/// The URL's problem in words: `http`/`https`, a host, no user name or
/// password, no `?` or `#` (secrets belong in headers).
fn url_problem(url: &str) -> Option<String> {
    let url = url.trim();
    let Some(rest) = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))
    else {
        return Some("Start the URL with https:// or http://.".to_owned());
    };
    let authority = rest.split('/').next().unwrap_or_default();
    Some(
        if authority.is_empty() {
            "Add a host after the scheme, such as mcp.example.com."
        } else if authority.contains('@') {
            "Take the user name and password out of the URL. Credentials go in a header."
        } else if url.contains(['?', '#']) {
            "Remove the ? or # part. Credentials go in a header."
        } else if url.contains(char::is_whitespace) {
            "Remove the spaces from the URL."
        } else {
            return None;
        }
        .to_owned(),
    )
}

impl McpForm {
    /// An empty form for a new server. `taken` are the catalog's names.
    #[must_use]
    pub fn new(taken: Vec<McpServerName>) -> Self {
        Self {
            editing: None,
            initial: None,
            taken,
            attempted: false,
            name: String::new(),
            description: String::new(),
            transport: TransportKind::Http,
            command: String::new(),
            args: Vec::new(),
            env: Vec::new(),
            url: String::new(),
            headers: Vec::new(),
            auth: AuthKind::None,
            bearer: SlotField::default(),
            scopes: String::new(),
            client_id: String::new(),
            client_secret: SlotField::default(),
            fixed_callback: false,
            callback_host: CallbackHost::Loopback127,
            callback_port: String::new(),
            callback_path: "/callback".to_owned(),
        }
    }

    /// A form editing `entry`. `taken` are the *other* servers' names.
    #[must_use]
    pub fn edit(entry: &McpServerEntry, taken: Vec<McpServerName>) -> Self {
        let config = &entry.config;
        let mut form = Self::new(taken);
        form.editing = Some((config.name.clone(), entry.revision, config.source.clone()));
        form.initial = Some(config.clone());
        form.name = config.name.to_string();
        form.description = config.description.clone().unwrap_or_default();
        match &config.transport {
            McpServerTransport::Stdio { command, args, env } => {
                form.transport = TransportKind::Stdio;
                form.command.clone_from(command);
                form.args.clone_from(args);
                form.env = pairs(PairList::Env, env);
            }
            McpServerTransport::Http { url, headers } => {
                form.transport = TransportKind::Http;
                form.url.clone_from(url);
                form.headers = pairs(PairList::Headers, headers);
            }
        }
        match &config.auth {
            McpAuth::None => {}
            McpAuth::Bearer { secret } => {
                form.auth = AuthKind::Bearer;
                form.bearer = SlotField::of(secret);
            }
            McpAuth::OAuth {
                scopes,
                client_id,
                client_secret,
                callback,
            } => {
                form.auth = AuthKind::OAuth;
                form.scopes = scopes.join(" ");
                form.client_id = client_id.clone().unwrap_or_default();
                form.client_secret = SlotField::of(client_secret);
                if let Some(callback) = callback {
                    form.fixed_callback = true;
                    form.callback_host = callback.host;
                    form.callback_port = callback.port.to_string();
                    form.callback_path.clone_from(&callback.path);
                }
            }
        }
        form
    }

    /// Moves the form onto `entry`, the server as stored by a save that
    /// failed part-way (its config was stored, a value after it was not): the
    /// next save replaces that revision, and each slot says again whether
    /// fleet holds its value. What the person typed into the fields stays.
    pub fn rebase(&mut self, entry: &McpServerEntry) {
        let config = &entry.config;
        self.editing = Some((config.name.clone(), entry.revision, config.source.clone()));
        self.name = config.name.to_string();
        self.taken.retain(|name| name != &config.name);
        let held: Vec<String> = config
            .slots()
            .into_iter()
            .filter(|(_, slot)| matches!(slot, SecretSlot::Stored))
            .map(|(id, _)| id.key())
            .collect();
        let holds = |key: &str| held.iter().any(|h| h == key);
        for (list, rows) in [
            (PairList::Env, &mut self.env),
            (PairList::Headers, &mut self.headers),
        ] {
            for pair in rows {
                let key = vault_key(list, &pair.key);
                pair.slot.stored = holds(&key);
                pair.held = pair.slot.stored.then_some(key);
            }
        }
        self.bearer.stored = holds(&McpSecretSlotId::Bearer.key());
        self.client_secret.stored = holds(&McpSecretSlotId::ClientSecret.key());
        self.initial = Some(config.clone());
    }

    /// A variable or header row's name changed. fleet holds a value under
    /// the name the row had (a header's in any case), so a row renamed away
    /// from it holds none: the save sends it unset, and sets a value typed
    /// for it after the `put`. Returns whether the row's stored state changed.
    pub fn set_key(&mut self, list: PairList, row: usize, text: &str) -> bool {
        let Some(pair) = self.list_mut(list).get_mut(row) else {
            return false;
        };
        text.clone_into(&mut pair.key);
        let stored = pair.held.as_ref() == Some(&vault_key(list, text));
        std::mem::replace(&mut pair.slot.stored, stored) != stored
    }

    /// The server being edited (`None`: a new one).
    #[must_use]
    pub fn editing(&self) -> Option<&McpServerName> {
        self.editing.as_ref().map(|(name, _, _)| name)
    }

    /// The slot `key` (`None` for a row that is not there).
    #[must_use]
    pub fn slot(&self, key: SlotKey) -> Option<&SlotField> {
        match key {
            SlotKey::Env(ix) => self.env.get(ix).map(|p| &p.slot),
            SlotKey::Header(ix) => self.headers.get(ix).map(|p| &p.slot),
            SlotKey::Bearer => Some(&self.bearer),
            SlotKey::ClientSecret => Some(&self.client_secret),
        }
    }

    fn slot_mut(&mut self, key: SlotKey) -> Option<&mut SlotField> {
        match key {
            SlotKey::Env(ix) => self.env.get_mut(ix).map(|p| &mut p.slot),
            SlotKey::Header(ix) => self.headers.get_mut(ix).map(|p| &mut p.slot),
            SlotKey::Bearer => Some(&mut self.bearer),
            SlotKey::ClientSecret => Some(&mut self.client_secret),
        }
    }

    /// Chooses value or reference for a slot.
    pub fn set_mode(&mut self, key: SlotKey, mode: SlotMode) {
        if let Some(slot) = self.slot_mut(key) {
            slot.mode = mode;
        }
    }

    /// The slot's reference field changed.
    pub fn set_reference(&mut self, key: SlotKey, text: &str) {
        if let Some(slot) = self.slot_mut(key) {
            text.clone_into(&mut slot.reference);
        }
    }

    /// The slot's (masked) value field changed. Empty keeps what fleet holds.
    pub fn set_value(&mut self, key: SlotKey, text: &str) {
        if let Some(slot) = self.slot_mut(key) {
            text.clone_into(&mut slot.value);
        }
    }

    /// Clears what fleet holds for the slot (the save deletes it) and any
    /// value typed.
    pub fn clear_value(&mut self, key: SlotKey) {
        let row = match key {
            SlotKey::Env(ix) => self.env.get_mut(ix),
            SlotKey::Header(ix) => self.headers.get_mut(ix),
            SlotKey::Bearer | SlotKey::ClientSecret => None,
        };
        if let Some(pair) = row {
            // Renaming it back must not bring the cleared value back.
            pair.held = None;
        }
        if let Some(slot) = self.slot_mut(key) {
            slot.stored = false;
            slot.value.clear();
        }
    }

    /// Adds an empty variable or header row.
    pub fn add_pair(&mut self, list: PairList) {
        self.list_mut(list).push(Pair::default());
    }

    /// Removes a variable or header row (its stored value with it, on save).
    pub fn remove_pair(&mut self, list: PairList, row: usize) {
        let rows = self.list_mut(list);
        if row < rows.len() {
            rows.remove(row);
        }
    }

    fn list_mut(&mut self, list: PairList) -> &mut Vec<Pair> {
        match list {
            PairList::Env => &mut self.env,
            PairList::Headers => &mut self.headers,
        }
    }

    /// Whether a typed or chosen change would reach the daemon.
    #[must_use]
    pub fn dirty(&self) -> bool {
        let values = self.typed_slots().any(|(_, s)| s.has_value());
        values || self.build().ok() != self.initial
    }

    fn typed_slots(&self) -> impl Iterator<Item = (SlotKey, &SlotField)> {
        let (env, headers): (&[Pair], &[Pair]) = match self.transport {
            TransportKind::Stdio => (&self.env, &[]),
            TransportKind::Http => (&[], &self.headers),
        };
        let auth = match (self.transport, self.auth) {
            (TransportKind::Http, AuthKind::Bearer) => Some((SlotKey::Bearer, &self.bearer)),
            (TransportKind::Http, AuthKind::OAuth) if !self.client_id.trim().is_empty() => {
                Some((SlotKey::ClientSecret, &self.client_secret))
            }
            _ => None,
        };
        env.iter()
            .enumerate()
            .map(|(ix, p)| (SlotKey::Env(ix), &p.slot))
            .chain(
                headers
                    .iter()
                    .enumerate()
                    .map(|(ix, p)| (SlotKey::Header(ix), &p.slot)),
            )
            .chain(auth)
    }

    /// Saving would clear the values fleet holds for this server: the
    /// command, the arguments or the URL changed (a value entered for one
    /// target is never sent to another). Signs an OAuth server out too.
    #[must_use]
    pub fn clears_stored(&self) -> bool {
        let Some(initial) = &self.initial else {
            return false;
        };
        let held = initial
            .slots()
            .iter()
            .any(|(_, s)| matches!(s, SecretSlot::Stored))
            || matches!(initial.auth, McpAuth::OAuth { .. });
        let changed = match (&initial.transport, self.transport) {
            (McpServerTransport::Stdio { command, args, .. }, TransportKind::Stdio) => {
                command != self.command.trim() || *args != self.args
            }
            (McpServerTransport::Http { url, .. }, TransportKind::Http) => url != self.url.trim(),
            _ => true,
        };
        held && changed
    }

    /// What is wrong now. Empty required fields count once a save was tried.
    #[must_use]
    pub fn errors(&self) -> McpFormErrors {
        let mut errors = McpFormErrors::default();
        let all = self.attempted;
        let name = self.name.trim();
        if self.editing.is_none() && (all || !name.is_empty()) {
            errors.name = match McpServerName::new(name) {
                _ if name.is_empty() => Some("Give the server a name, such as github.".to_owned()),
                Err(_) => Some(
                    "Use lower-case letters, digits and -, at most 64, not fleet or plugin-…"
                        .to_owned(),
                ),
                Ok(n) if self.taken.contains(&n) => {
                    Some("Another server already has this name.".to_owned())
                }
                Ok(_) => None,
            };
        }
        match self.transport {
            TransportKind::Stdio => {
                if all && self.command.trim().is_empty() {
                    errors.command = Some("Enter the command that starts the server.".to_owned());
                }
            }
            TransportKind::Http => {
                if all || !self.url.trim().is_empty() {
                    errors.url = url_problem(&self.url);
                }
            }
        }
        let (list, rows, ok): (_, &[Pair], fn(&str) -> bool) = match self.transport {
            TransportKind::Stdio => (PairList::Env, &self.env, env_key_ok),
            TransportKind::Http => (PairList::Headers, &self.headers, header_ok),
        };
        for (ix, pair) in rows.iter().enumerate() {
            let key = pair.key.trim();
            let problem = if key.is_empty() && !all {
                None
            } else if !ok(key) {
                Some(match list {
                    PairList::Env => "Use letters, digits and _, not starting with a digit.",
                    PairList::Headers => "Use a header name, such as X-Api-Key.",
                })
            } else if rows[..ix].iter().any(|p| {
                // Header names are case-insensitive; environment names are not.
                let other = p.key.trim();
                match list {
                    PairList::Env => other == key,
                    PairList::Headers => other.eq_ignore_ascii_case(key),
                }
            }) {
                Some("This name is listed twice.")
            } else if list == PairList::Headers
                && self.auth != AuthKind::None
                && key.eq_ignore_ascii_case("authorization")
            {
                Some(
                    "Authentication sets Authorization. Remove this header or choose no authentication.",
                )
            } else {
                None
            };
            if let Some(problem) = problem {
                errors.keys.push((list, ix, problem.to_owned()));
            }
        }
        for (key, slot) in self.typed_slots() {
            if let Err(problem) = self.slot_for(key, slot) {
                errors.slots.push((key, problem));
            }
        }
        if self.transport == TransportKind::Http
            && self.auth == AuthKind::OAuth
            && self.fixed_callback
        {
            let port_ok = self
                .callback_port
                .trim()
                .parse::<u16>()
                .is_ok_and(|p| p > 0);
            let path = self.callback_path.trim();
            errors.callback = if !port_ok {
                Some("Enter the port the provider registered, such as 3118.".to_owned())
            } else if !path.starts_with('/') || path.starts_with("//") || path.contains(['?', '#'])
            {
                Some("Enter the callback path, such as /callback.".to_owned())
            } else {
                None
            };
        }
        if errors.is_clear()
            && let Ok(config) = self.build()
            && let Err(problem) = self.validate_config(&config)
        {
            errors.config = Some(problem.0.to_owned());
        }
        errors
    }

    /// Whether **Save** is on: something changed and nothing is wrong.
    #[must_use]
    pub fn can_save(&self) -> bool {
        self.dirty() && self.errors().is_clear()
    }

    fn slot_for(&self, key: SlotKey, slot: &SlotField) -> Result<SecretSlot, String> {
        if slot.mode == SlotMode::Reference
            && let Some(prev) = &self.initial
            && let Some(id) = self.slot_id(key)
            && let Some((_, SecretSlot::Ref(orig))) = prev
                .slots()
                .into_iter()
                .find(|(slot_id, _)| slot_id.key() == id.key())
            && slot.reference == orig.0.as_str()
            && orig
                .0
                .strip_prefix("file:")
                .is_some_and(fleet_core::file_uri::is_loadable_secret_file_path)
        {
            return Ok(SecretSlot::Ref(orig.clone()));
        }
        slot.slot()
    }

    fn validate_config(
        &self,
        config: &McpServerConfig,
    ) -> Result<(), fleet_core::mcp_servers::McpConfigError> {
        match &self.initial {
            Some(prev) => config.validate_for_update(prev),
            None => config.validate_for_write(),
        }
    }

    fn build(&self) -> Result<McpServerConfig, ()> {
        let name = match &self.editing {
            Some((name, _, _)) => name.clone(),
            None => McpServerName::new(self.name.trim()).map_err(|_| ())?,
        };
        let slot = |key: SlotKey, s: &SlotField| self.slot_for(key, s).map_err(|_| ());
        let collect = |rows: &[Pair], key_of: fn(usize) -> SlotKey| {
            rows.iter()
                .enumerate()
                .filter(|(_, p)| !p.key.trim().is_empty())
                .map(|(ix, p)| Ok((p.key.trim().to_owned(), slot(key_of(ix), &p.slot)?)))
                .collect::<Result<Vec<_>, ()>>()
        };
        let (transport, auth) = match self.transport {
            TransportKind::Stdio => (
                McpServerTransport::Stdio {
                    command: self.command.trim().to_owned(),
                    args: self.args.clone(),
                    env: collect(&self.env, SlotKey::Env)?,
                },
                McpAuth::None,
            ),
            TransportKind::Http => {
                let auth = match self.auth {
                    AuthKind::None => McpAuth::None,
                    AuthKind::Bearer => McpAuth::Bearer {
                        secret: slot(SlotKey::Bearer, &self.bearer)?,
                    },
                    AuthKind::OAuth => {
                        let client_id = Some(self.client_id.trim())
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned);
                        let callback = if self.fixed_callback {
                            Some(McpCallback {
                                host: self.callback_host,
                                port: self.callback_port.trim().parse().map_err(|_| ())?,
                                path: self.callback_path.trim().to_owned(),
                            })
                        } else {
                            None
                        };
                        McpAuth::OAuth {
                            scopes: self.scopes.split_whitespace().map(str::to_owned).collect(),
                            client_secret: if client_id.is_some() {
                                slot(SlotKey::ClientSecret, &self.client_secret)?
                            } else {
                                SecretSlot::Unset
                            },
                            client_id,
                            callback,
                        }
                    }
                };
                (
                    McpServerTransport::Http {
                        url: self.url.trim().to_owned(),
                        headers: collect(&self.headers, SlotKey::Header)?,
                    },
                    auth,
                )
            }
        };
        Ok(McpServerConfig {
            name,
            description: Some(self.description.trim())
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            transport,
            auth,
            source: self
                .editing
                .as_ref()
                .map_or(McpServerSource::User, |(_, _, source)| source.clone()),
        })
    }

    fn slot_id(&self, key: SlotKey) -> Option<McpSecretSlotId> {
        Some(match key {
            SlotKey::Env(ix) => McpSecretSlotId::Env {
                key: self.env.get(ix)?.key.trim().to_owned(),
            },
            SlotKey::Header(ix) => McpSecretSlotId::Header {
                name: self.headers.get(ix)?.key.trim().to_owned(),
            },
            SlotKey::Bearer => McpSecretSlotId::Bearer,
            SlotKey::ClientSecret => McpSecretSlotId::ClientSecret,
        })
    }

    /// Checks everything and builds the request. Every typed value moves into
    /// it: afterwards the form holds none (a value is sent once, never kept).
    ///
    /// # Errors
    ///
    /// Every problem, as [`errors`](Self::errors) after a save was tried.
    #[expect(clippy::result_large_err, reason = "one call per save, by the person")]
    pub fn submit(&mut self) -> Result<McpSave, McpFormErrors> {
        self.attempted = true;
        let errors = self.errors();
        let Ok(config) = self.build() else {
            return Err(errors);
        };
        if !errors.is_clear() {
            return Err(errors);
        }
        let keys: Vec<SlotKey> = self
            .typed_slots()
            .filter(|(_, s)| s.has_value())
            .map(|(k, _)| k)
            .collect();
        let mut secrets = Vec::with_capacity(keys.len());
        for key in keys {
            let id = self.slot_id(key);
            if let (Some(id), Some(slot)) = (id, self.slot_mut(key))
                && slot.mode == SlotMode::Value
            {
                secrets.push((id, McpSecretValue::from(std::mem::take(&mut slot.value))));
            }
        }
        self.forget_values();
        Ok(McpSave {
            config,
            expected_revision: self.editing.as_ref().map(|(_, revision, _)| *revision),
            secrets,
        })
    }

    /// Drops every typed value (also those of rows a switch of transport or
    /// mode hid): called on submit and when the form closes.
    pub fn forget_values(&mut self) {
        for pair in self.env.iter_mut().chain(self.headers.iter_mut()) {
            pair.slot.value.clear();
        }
        self.bearer.value.clear();
        self.client_secret.value.clear();
    }

    /// Whether any typed value is still held (tests and debug checks).
    #[must_use]
    pub fn holds_values(&self) -> bool {
        self.env
            .iter()
            .chain(&self.headers)
            .any(|p| p.slot.has_value())
            || self.bearer.has_value()
            || self.client_secret.has_value()
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::Timestamp;
    use fleet_core::endpoint::SecretRef;
    use fleet_core::mcp_servers::{McpAuthState, McpServerStatus};

    use super::*;

    fn stored_entry() -> McpServerEntry {
        McpServerEntry {
            config: McpServerConfig {
                name: McpServerName::new("github").unwrap(),
                description: Some("GitHub".into()),
                transport: McpServerTransport::Http {
                    url: "https://api.githubcopilot.com/mcp/".into(),
                    headers: vec![
                        (
                            "X-Team".into(),
                            SecretSlot::Ref(SecretRef("env:TEAM".into())),
                        ),
                        ("X-Key".into(), SecretSlot::Stored),
                    ],
                },
                auth: McpAuth::Bearer {
                    secret: SecretSlot::Stored,
                },
                source: McpServerSource::User,
            },
            revision: 4,
            created_at: Timestamp(0),
            updated_at: Timestamp(0),
            auth_state: McpAuthState::None,
            status: McpServerStatus::Ready,
        }
    }

    #[test]
    fn a_new_stdio_server_sends_its_values_once_and_keeps_none() {
        let mut form = McpForm::new(vec![]);
        form.name = "files".into();
        form.transport = TransportKind::Stdio;
        form.command = "npx".into();
        form.args = vec![
            "-y".into(),
            "@modelcontextprotocol/server-filesystem".into(),
        ];
        form.add_pair(PairList::Env);
        form.env[0].key = "API_TOKEN".into();
        form.set_value(SlotKey::Env(0), "s3cret-value");
        assert!(form.can_save());
        let save = form.submit().unwrap();
        assert!(
            !form.holds_values(),
            "the form keeps no value after sending"
        );
        assert_eq!(save.expected_revision, None);
        let McpServerTransport::Stdio { args, env, .. } = &save.config.transport else {
            panic!("stdio");
        };
        assert_eq!(args, &["-y", "@modelcontextprotocol/server-filesystem"]);
        assert_eq!(
            env,
            &[("API_TOKEN".to_owned(), SecretSlot::Unset)],
            "set after the put"
        );
        assert_eq!(save.secrets.len(), 1);
        assert_eq!(save.secrets[0].1.expose(), "s3cret-value");
        assert!(!format!("{save:?}").contains("s3cret"), "redacted in Debug");
        assert!(!format!("{form:?}").contains("s3cret"));
    }

    #[test]
    fn editing_keeps_stored_slots_and_replaces_or_clears_them() {
        let mut form = McpForm::edit(&stored_entry(), vec![]);
        assert!(!form.dirty(), "an untouched edit changes nothing");
        assert!(form.headers[1].slot.stored() && form.bearer.stored());
        assert_eq!(form.headers[0].slot.mode, SlotMode::Reference);
        form.set_value(SlotKey::Bearer, "new-token");
        form.clear_value(SlotKey::Header(1));
        let save = form.submit().unwrap();
        assert_eq!(save.expected_revision, Some(4));
        let McpServerTransport::Http { headers, .. } = &save.config.transport else {
            panic!("http");
        };
        assert_eq!(headers[1].1, SecretSlot::Unset, "cleared");
        assert_eq!(
            save.config.auth,
            McpAuth::Bearer {
                secret: SecretSlot::Stored
            },
            "replaced after the put"
        );
        assert_eq!(save.secrets[0].0, McpSecretSlotId::Bearer);
        assert!(!form.holds_values());
    }

    #[test]
    fn stdio_arguments_survive_an_edit_of_only_the_description() {
        let args = vec!["--separator".to_owned(), " ".to_owned(), String::new()];
        let mut entry = stored_entry();
        entry.config.transport = McpServerTransport::Stdio {
            command: "tool".into(),
            args: args.clone(),
            env: vec![("TOKEN".into(), SecretSlot::Stored)],
        };
        entry.config.auth = McpAuth::None;
        let mut form = McpForm::edit(&entry, vec![]);
        assert!(
            !form.dirty() && !form.clears_stored(),
            "nothing changed yet"
        );
        form.description = "Another description".into();
        let save = form.submit().unwrap();
        let McpServerTransport::Stdio {
            args: sent, env, ..
        } = &save.config.transport
        else {
            panic!("stdio");
        };
        assert_eq!(*sent, args, "the arguments went back exactly");
        assert_eq!(env[0].1, SecretSlot::Stored, "and the stored value stays");
    }

    #[test]
    fn editing_one_argument_keeps_every_other_exactly() {
        let mut entry = stored_entry();
        entry.config.transport = McpServerTransport::Stdio {
            command: "tool".into(),
            args: vec![
                String::new(),
                " ".into(),
                "a b ".into(),
                "x\ny".into(),
                "--old".into(),
            ],
            env: vec![("TOKEN".into(), SecretSlot::Stored)],
        };
        entry.config.auth = McpAuth::None;
        let mut form = McpForm::edit(&entry, vec![]);
        "--new".clone_into(&mut form.args[4]);
        assert!(
            form.clears_stored(),
            "a changed command line drops stored values"
        );
        let save = form.submit().unwrap();
        let McpServerTransport::Stdio { args, .. } = &save.config.transport else {
            panic!("stdio");
        };
        assert_eq!(args, &["", " ", "a b ", "x\ny", "--new"]);
    }

    #[test]
    fn a_renamed_stored_row_is_sent_unset_and_its_typed_value_after_the_put() {
        let header = |save: &McpSave| match &save.config.transport {
            McpServerTransport::Http { headers, .. } => headers[1].clone(),
            McpServerTransport::Stdio { .. } => panic!("http"),
        };
        let mut form = McpForm::edit(&stored_entry(), vec![]);
        assert!(
            !form.set_key(PairList::Headers, 1, "x-key"),
            "a header's case is the same slot"
        );
        assert!(form.headers[1].slot.stored());
        assert!(form.set_key(PairList::Headers, 1, "X-Api-Key"));
        assert!(
            !form.headers[1].slot.stored(),
            "renamed: fleet holds no value under the new name"
        );
        // Saved without a value: the daemon is never sent `stored` for a
        // name it holds nothing under, and the row then needs a value.
        let save = form.clone().submit().unwrap();
        assert_eq!(header(&save), ("X-Api-Key".into(), SecretSlot::Unset));
        assert_eq!(save.secrets.len(), 0, "no value to set");
        // With a value: unset in the put, then set under the new name.
        form.set_value(SlotKey::Header(1), "typed");
        let save = form.clone().submit().unwrap();
        assert_eq!(header(&save), ("X-Api-Key".into(), SecretSlot::Unset));
        let ids: Vec<_> = save.secrets.iter().map(|(id, _)| id.clone()).collect();
        assert_eq!(
            ids,
            [McpSecretSlotId::Header {
                name: "X-Api-Key".into()
            }]
        );
        // Renamed back, it holds the value again, unless it was cleared.
        assert!(form.set_key(PairList::Headers, 1, "X-Key"));
        assert!(form.headers[1].slot.stored());
        form.clear_value(SlotKey::Header(1));
        form.set_key(PairList::Headers, 1, "X-Other");
        form.set_key(PairList::Headers, 1, "X-Key");
        assert!(!form.headers[1].slot.stored(), "a cleared value stays gone");
    }

    #[test]
    fn changing_the_url_warns_that_stored_values_go() {
        let mut form = McpForm::edit(&stored_entry(), vec![]);
        assert!(!form.clears_stored());
        form.url = "https://other.example.com/mcp".into();
        assert!(form.clears_stored());
    }

    #[test]
    fn problems_are_said_by_field() {
        let mut form = McpForm::new(vec![McpServerName::new("github").unwrap()]);
        assert!(form.errors().is_clear(), "a fresh form accuses nothing");
        form.name = "github".into();
        assert!(form.errors().name.unwrap().contains("Another server"));
        form.name = "Bad Name".into();
        assert!(form.errors().name.is_some());
        form.name = "ok".into();
        form.url = "https://u:p@mcp.example.com".into();
        assert!(form.errors().url.unwrap().contains("user name"));
        form.url = "https://mcp.example.com/mcp".into();
        form.add_pair(PairList::Headers);
        form.headers[0].key = "Authorization".into();
        form.auth = AuthKind::Bearer;
        assert!(form.errors().key(PairList::Headers, 0).is_some());
        form.headers[0].key = "X-Key".into();
        form.headers[0].slot.mode = SlotMode::Reference;
        form.headers[0].slot.reference = "sk-abcdefghijklmnopqrstuvwxyz0123456789".into();
        assert!(
            form.errors()
                .slot(SlotKey::Header(0))
                .unwrap()
                .contains("Value")
        );
        form.headers[0].slot.reference = "env:X_KEY".into();
        form.auth = AuthKind::OAuth;
        form.fixed_callback = true;
        form.callback_port = "0".into();
        assert!(form.errors().callback.is_some());
        form.callback_port = "3118".into();
        assert!(form.errors().is_clear());
        let save = form.submit().unwrap();
        assert!(matches!(
            save.config.auth,
            McpAuth::OAuth {
                callback: Some(McpCallback { port: 3118, .. }),
                ..
            }
        ));
    }

    #[test]
    fn environment_names_differ_by_case_and_header_names_do_not() {
        let mut form = McpForm::new(vec![]);
        form.name = "proxied".into();
        form.transport = TransportKind::Stdio;
        form.command = "tool".into();
        for key in ["http_proxy", "HTTP_PROXY"] {
            form.add_pair(PairList::Env);
            let row = form.env.len() - 1;
            form.env[row].key = key.into();
            form.set_value(SlotKey::Env(row), "http://proxy.example.com:3128");
        }
        assert!(
            form.errors().is_clear(),
            "two variables: {:?}",
            form.errors()
        );
        assert!(form.submit().is_ok());

        let mut form = McpForm::new(vec![]);
        form.name = "keyed".into();
        form.url = "https://mcp.example.com/mcp".into();
        for key in ["X-Key", "x-key"] {
            form.add_pair(PairList::Headers);
            let row = form.headers.len() - 1;
            form.headers[row].key = key.into();
        }
        assert_eq!(
            form.errors().key(PairList::Headers, 1),
            Some("This name is listed twice."),
            "one header, named twice"
        );
        assert_eq!(form.errors().key(PairList::Headers, 0), None);
    }

    #[test]
    fn a_save_attempt_shows_empty_required_fields() {
        let mut form = McpForm::new(vec![]);
        form.transport = TransportKind::Stdio;
        assert!(form.submit().is_err());
        let errors = form.errors();
        assert!(errors.name.is_some() && errors.command.is_some());
    }

    #[test]
    fn closing_the_form_forgets_typed_values() {
        let mut form = McpForm::new(vec![]);
        form.auth = AuthKind::Bearer;
        form.set_value(SlotKey::Bearer, "typed");
        form.transport = TransportKind::Stdio;
        assert!(form.holds_values(), "hidden but still typed");
        form.forget_values();
        assert!(!form.holds_values());
    }

    #[test]
    fn edit_allows_unchanged_stored_file_ref_and_rejects_changed_or_moved() {
        let mut entry = stored_entry();
        if let McpServerTransport::Http { headers, .. } = &mut entry.config.transport {
            headers[0].1 = SecretSlot::Ref(SecretRef("file:~/../shared/token".into()));
        }
        let mut form = McpForm::edit(&entry, vec![]);
        assert!(!form.dirty());
        assert!(form.errors().is_clear());

        form.description = "Updated description".into();
        assert!(form.errors().is_clear());
        assert!(form.can_save());

        form.set_value(SlotKey::Bearer, "rotated-token");
        assert!(form.errors().is_clear());
        assert!(form.can_save());
        let save = form.submit().unwrap();
        assert_eq!(save.secrets.len(), 1);
        assert_eq!(save.secrets[0].0, McpSecretSlotId::Bearer);

        let non_host = if cfg!(windows) {
            "file:~/../other/token"
        } else {
            r"file:C:\tokens\tok"
        };
        let mut changed = McpForm::edit(&entry, vec![]);
        changed.headers[0].slot.reference = non_host.into();
        assert!(!changed.can_save());
        assert!(changed.errors().slot(SlotKey::Header(0)).is_some());

        let mut added = McpForm::edit(&entry, vec![]);
        added.add_pair(PairList::Headers);
        added.headers[2].key = "X-Extra".into();
        added.headers[2].slot.mode = SlotMode::Reference;
        added.headers[2].slot.reference = non_host.into();
        assert!(!added.can_save());
        assert!(added.errors().slot(SlotKey::Header(2)).is_some());

        if cfg!(windows) {
            let mut moved = McpForm::edit(&entry, vec![]);
            moved.set_key(PairList::Headers, 0, "X-Other");
            assert!(!moved.can_save());
            assert!(moved.errors().slot(SlotKey::Header(0)).is_some());

            let mut copied = McpForm::edit(&entry, vec![]);
            copied.add_pair(PairList::Headers);
            copied.headers[2].key = "X-Copy".into();
            copied.headers[2].slot.mode = SlotMode::Reference;
            copied.headers[2].slot.reference = "file:~/../shared/token".into();
            assert!(!copied.can_save());
            assert!(copied.errors().slot(SlotKey::Header(2)).is_some());
        }
    }

    #[test]
    fn edit_keeps_unchanged_stored_file_ref_with_trailing_space() {
        let mut entry = stored_entry();
        let want = SecretSlot::Ref(SecretRef("file:~/../shared/token ".into()));
        if let McpServerTransport::Http { headers, .. } = &mut entry.config.transport {
            headers[0].1 = want.clone();
        }
        let mut form = McpForm::edit(&entry, vec![]);
        assert!(!form.dirty() && form.errors().is_clear());
        form.description = "Updated".into();
        let save = form.submit().unwrap();
        assert!(matches!(
            &save.config.transport,
            McpServerTransport::Http { headers, .. } if headers[0].1 == want
        ));
    }
}
