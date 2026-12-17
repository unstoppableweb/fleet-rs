//! The endpoint form's state: what the user typed, what is wrong with it, and
//! the profile it becomes. Pure Rust: no GPUI.
//!
//! The rules mirror the daemon's `validate_profile`
//! (`crates/fleet-daemon/src/endpoints.rs`), so a problem is said next to the
//! field it belongs to before anything is sent; the daemon still has the last
//! word and its reason is shown if it refuses.
//!
//! # Credentials
//!
//! A profile never holds a key. It holds a *reference* the daemon reads from
//! (`env:NAME`, `file:PATH`, `keychain:SERVICE/ACCOUNT`), which names a place
//! and is not secret. The credential field therefore takes a reference, and
//! the one real risk is a user pasting the key itself. Such input is refused
//! in words, dropped from the form at once ([`EndpointForm::drop_pasted_key`])
//! and never shown, logged or sent. [`EndpointForm::submit`] hands the
//! credential to the profile it returns and keeps nothing.

use std::collections::BTreeMap;
use std::fmt;

use compact_str::CompactString;
use fleet_core::EndpointId;
use fleet_core::endpoint::{
    EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia, SecretRef,
};
use fleet_protocol::EndpointInfo;

/// Longest a profile name may be.
const NAME_MAX: usize = 64;
/// Text this long that names no known reference scheme is taken for the key
/// itself (references are short; keys are long and opaque).
const KEY_LIKE_LEN: usize = 24;

// -- the address --------------------------------------------------------------

/// Why an address cannot be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum UrlError {
    /// Nothing was typed.
    #[error("Enter the proxy address, such as http://127.0.0.1:8317.")]
    Empty,
    /// The scheme is missing or is not http or https.
    #[error("Start the address with http:// or https://, such as http://127.0.0.1:8317.")]
    Scheme,
    /// Nothing follows the scheme.
    #[error("Add a host after the scheme, such as 127.0.0.1:8317.")]
    NoHost,
    /// A space or control character.
    #[error("Remove the spaces from the address.")]
    Whitespace,
    /// `user:password@host`.
    #[error(
        "Take the user name and password out of the address. The key goes in the credential field, as a reference."
    )]
    Credentials,
    /// `?query` or `#fragment`.
    #[error(
        "Remove the ? or # part. The address is the proxy's root, such as http://127.0.0.1:8317."
    )]
    QueryOrFragment,
    /// A host in brackets that is not an IPv6 address, or a bracket out of
    /// place.
    #[error(
        "Write the host as a name, an IPv4 address, or an IPv6 address in brackets, such as [::1]."
    )]
    Host,
    /// A stated port that is not a port.
    #[error("The port must be a number from 0 to 65535.")]
    Port,
    /// Plain http to another machine, on either route.
    #[error("Plain http:// to another machine would send the key unencrypted. Use https://.")]
    PlainHttpOffBox,
}

/// An address that passed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BaseUrl {
    /// `https://`.
    pub https: bool,
    /// The host is this machine (`localhost`, `127.0.0.1`, `::1`).
    pub loopback: bool,
    /// `host` or `host:port`, as typed.
    pub authority: String,
    /// What follows the authority, without a trailing `/` (empty for the
    /// root).
    pub path: String,
}

/// Reads `raw` the way the daemon does: `http(s)://host[:port][/path]`
/// without credentials, query or fragment. Trailing slashes are dropped.
///
/// # Errors
///
/// The first [`UrlError`] that applies.
pub fn parse_base_url(raw: &str) -> Result<BaseUrl, UrlError> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Err(UrlError::Empty);
    }
    // The scheme is case-insensitive (RFC 3986 3.1), as the daemon reads it.
    let scheme = |prefix: &str| {
        raw.get(..prefix.len())
            .filter(|head| head.eq_ignore_ascii_case(prefix))
            .map(|_| &raw[prefix.len()..])
    };
    let (https, rest) = if let Some(rest) = scheme("https://") {
        (true, rest)
    } else if let Some(rest) = scheme("http://") {
        (false, rest)
    } else {
        return Err(UrlError::Scheme);
    };
    if raw.contains(|c: char| c.is_whitespace() || c.is_control()) {
        return Err(UrlError::Whitespace);
    }
    let (authority, path) = rest.split_once('/').map_or((rest, ""), |(a, p)| (a, p));
    if authority.is_empty() {
        return Err(UrlError::NoHost);
    }
    if authority.contains('@') {
        return Err(UrlError::Credentials);
    }
    if raw.contains(['?', '#']) {
        return Err(UrlError::QueryOrFragment);
    }
    let host = match authority.strip_prefix('[') {
        // A bracketed host is an IPv6 literal, never a name.
        Some(v6) => {
            let v6 = v6.split(']').next().unwrap_or_default();
            if v6.parse::<std::net::Ipv6Addr>().is_err() {
                return Err(UrlError::Host);
            }
            v6
        }
        None => authority.rsplit_once(':').map_or(authority, |(h, port)| {
            if port.chars().all(|c| c.is_ascii_digit()) {
                h
            } else {
                authority
            }
        }),
    };
    if host.is_empty() {
        return Err(UrlError::NoHost);
    }
    check_port(authority)?;
    let loopback = host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    Ok(BaseUrl {
        https,
        loopback,
        authority: authority.to_owned(),
        path: path.trim_end_matches('/').to_owned(),
    })
}

/// The daemon's port rule (`fleet_gateway::explicit_port`): a stated port
/// must be a number from 0 to 65535, and a bracket only encloses an IPv6
/// host at the start, followed by nothing or `:port`.
fn check_port(authority: &str) -> Result<(), UrlError> {
    let port = match authority.strip_prefix('[') {
        Some(rest) => {
            let (inside, after) = rest.split_once(']').ok_or(UrlError::Host)?;
            if inside.contains('[') {
                return Err(UrlError::Host);
            }
            if after.is_empty() {
                return Ok(());
            }
            after.strip_prefix(':').ok_or(UrlError::Host)?
        }
        None => match authority.rsplit_once(':') {
            None => authority,
            Some((_, port)) => port,
        },
    };
    if port.contains(['[', ']']) || (!authority.starts_with('[') && authority.contains(['[', ']']))
    {
        return Err(UrlError::Host);
    }
    if port == authority {
        return Ok(());
    }
    port.parse::<u16>().map(drop).map_err(|_| UrlError::Port)
}

impl BaseUrl {
    /// The address as it is stored: scheme, authority and path, no trailing
    /// slash.
    #[must_use]
    pub fn normalized(&self) -> String {
        let scheme = if self.https { "https" } else { "http" };
        if self.path.is_empty() {
            format!("{scheme}://{}", self.authority)
        } else {
            format!("{scheme}://{}/{}", self.authority, self.path)
        }
    }
}

/// A suggestion about an address that is valid but probably not what the
/// profile's wire API wants. It never blocks saving.
#[must_use]
pub fn url_hint(api: EndpointApi, url: &BaseUrl) -> Option<&'static str> {
    let ends_v1 = url.path == "v1" || url.path.ends_with("/v1");
    match api {
        EndpointApi::Anthropic if ends_v1 => {
            Some("Claude Code adds /v1/messages itself. Use the proxy's root, without /v1.")
        }
        EndpointApi::OpenAiResponses | EndpointApi::OpenAiChat if !ends_v1 => {
            Some("OpenAI-style endpoints usually end in /v1, such as http://127.0.0.1:8317/v1.")
        }
        _ => None,
    }
}

// -- the credential reference -------------------------------------------------

/// Why a credential reference cannot be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SecretProblem {
    /// The text looks like the key itself.
    #[error(
        "That looks like the key itself. fleet never stores keys: put it in an environment variable and enter env:NAME."
    )]
    LooksLikeKey,
    /// No known scheme.
    #[error("Start with env:, file: or keychain:, such as env:CPA_CLIENT_KEY.")]
    UnknownScheme,
    /// `env:` without a valid variable name.
    #[error("env: needs a variable name of letters, digits and _, such as env:CPA_CLIENT_KEY.")]
    BadEnv,
    /// `file:` without an absolute path.
    #[error("file: needs an absolute path, or one starting with ~/.")]
    BadFile,
    /// `keychain:` without `SERVICE/ACCOUNT`.
    #[error("keychain: needs SERVICE/ACCOUNT.")]
    BadKeychain,
}

/// What the credential field holds.
#[derive(Clone, PartialEq, Eq)]
pub enum SecretInput {
    /// Nothing typed.
    Empty,
    /// A reference the daemon will accept.
    Reference(SecretRef),
    /// Something else.
    Rejected(SecretProblem),
}

impl fmt::Debug for SecretInput {
    /// Never prints the text: a rejected input may be a key.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("Empty"),
            Self::Reference(_) => f.write_str("Reference(..)"),
            Self::Rejected(problem) => write!(f, "Rejected({problem:?})"),
        }
    }
}

/// Reads the credential field.
#[must_use]
pub fn classify_secret(text: &str) -> SecretInput {
    let text = text.trim();
    if text.is_empty() {
        return SecretInput::Empty;
    }
    let reject = SecretInput::Rejected;
    if let Some(name) = text.strip_prefix("env:") {
        let valid = !name.is_empty()
            && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            && !name.starts_with(|c: char| c.is_ascii_digit());
        return if valid {
            SecretInput::Reference(SecretRef(text.into()))
        } else {
            reject(SecretProblem::BadEnv)
        };
    }
    if let Some(path) = text.strip_prefix("file:") {
        let valid = fleet_core::file_uri::is_host_secret_file_path(path);
        return if valid {
            SecretInput::Reference(SecretRef(text.into()))
        } else {
            reject(SecretProblem::BadFile)
        };
    }
    if let Some(rest) = text.strip_prefix("keychain:") {
        let valid = rest
            .split_once('/')
            .is_some_and(|(service, account)| !service.is_empty() && !account.is_empty())
            && !rest.contains(['\0', '\n']);
        return if valid {
            SecretInput::Reference(SecretRef(text.into()))
        } else {
            reject(SecretProblem::BadKeychain)
        };
    }
    // No scheme. Prefix of a scheme still being typed, or the key pasted.
    let scheme_in_progress = ["env:", "file:", "keychain:"]
        .iter()
        .any(|scheme| scheme.starts_with(text));
    let keyish = text.len() >= KEY_LIKE_LEN
        || ["sk-", "sk_", "ghp_", "xox", "AIza"]
            .iter()
            .any(|p| text.starts_with(p));
    if scheme_in_progress {
        reject(SecretProblem::UnknownScheme)
    } else if keyish && !text.contains(char::is_whitespace) {
        reject(SecretProblem::LooksLikeKey)
    } else {
        reject(SecretProblem::UnknownScheme)
    }
}

// -- the name -----------------------------------------------------------------

/// Why a profile name cannot be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum NameError {
    /// Nothing typed.
    #[error("Give the profile a name, such as cpa-claude.")]
    Empty,
    /// Characters the daemon refuses, or too long.
    #[error(
        "Use up to 64 letters, digits, . _ or -, starting with a letter or digit, such as cpa-claude."
    )]
    Invalid,
    /// Another profile has it.
    #[error("Another profile already has this name.")]
    Taken,
}

fn check_name(name: &str, taken: &[CompactString]) -> Result<(), NameError> {
    if name.is_empty() {
        return Err(NameError::Empty);
    }
    let valid = name.len() <= NAME_MAX
        && name.starts_with(|c: char| c.is_ascii_alphanumeric())
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    if !valid {
        return Err(NameError::Invalid);
    }
    if taken.iter().any(|t| t == name) {
        return Err(NameError::Taken);
    }
    Ok(())
}

// -- the model map -------------------------------------------------------------

/// One row of the model map: the model a session asks for, and what the
/// endpoint is asked for instead.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MapRow {
    /// The requested model.
    pub from: String,
    /// The upstream model.
    pub to: String,
}

/// What is wrong with one model-map row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MapError {
    /// One side is empty.
    #[error("Fill in both models, or remove the row.")]
    Incomplete,
    /// Two rows map the same model.
    #[error("This model is mapped twice.")]
    Duplicate,
}

// -- the form -------------------------------------------------------------------

/// Whether and how the profile authenticates (the credential field applies to
/// the last two).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthKind {
    /// No credential (a loopback proxy without client keys).
    None,
    /// `Authorization: Bearer`.
    Bearer,
    /// The provider's API-key header.
    ApiKey,
}

/// The fields the user edits. [`EndpointForm::dirty`] compares two of these.
#[derive(Clone, PartialEq, Eq)]
pub struct Fields {
    /// Profile name.
    pub name: String,
    /// Wire API.
    pub api: EndpointApi,
    /// The address as typed.
    pub base_url: String,
    /// Direct or through the gateway.
    pub via: EndpointVia,
    /// How it authenticates.
    pub auth: AuthKind,
    /// The credential reference as typed (see the module docs).
    secret: String,
    /// The model map rows, including blank ones the user has not filled.
    pub map: Vec<MapRow>,
}

impl fmt::Debug for Fields {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fields")
            .field("name", &self.name)
            .field("api", &self.api)
            .field("base_url", &self.base_url)
            .field("via", &self.via)
            .field("auth", &self.auth)
            .field("secret", &format_args!("<{} chars>", self.secret.len()))
            .field("map", &self.map)
            .finish()
    }
}

/// Which fields have been edited, so an untouched empty form shows no errors.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Touched {
    /// The name.
    pub name: bool,
    /// The address.
    pub url: bool,
    /// The credential.
    pub secret: bool,
}

/// Everything wrong with the form at the moment.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FormErrors {
    /// The name.
    pub name: Option<NameError>,
    /// The address.
    pub url: Option<UrlError>,
    /// The credential: its problem, or that it is required.
    pub secret: Option<SecretFault>,
    /// Per model-map row, by index.
    pub map: Vec<(usize, MapError)>,
}

/// What is wrong with the credential field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SecretFault {
    /// Bearer or API key chosen, no reference.
    #[error("Enter where fleetd reads the key from, such as env:CPA_CLIENT_KEY.")]
    Required,
    /// The text is not a usable reference.
    #[error(transparent)]
    Problem(#[from] SecretProblem),
}

impl FormErrors {
    /// Whether the form can be saved.
    #[must_use]
    pub fn is_clear(&self) -> bool {
        self.name.is_none() && self.url.is_none() && self.secret.is_none() && self.map.is_empty()
    }
}

/// The add or edit form of one stored profile.
#[derive(Debug, Clone)]
pub struct EndpointForm {
    editing: Option<EndpointId>,
    fields: Fields,
    initial: Fields,
    touched: Touched,
    /// Names of the other profiles.
    taken: Vec<CompactString>,
    /// Static headers of the profile being edited, carried through unchanged
    /// (their values come back as a placeholder the daemon restores).
    headers: BTreeMap<CompactString, String>,
    compat: EndpointCompat,
    /// A pasted key was dropped from the credential field: the field says
    /// why until the user types again.
    pasted_key: bool,
}

fn auth_kind(auth: &EndpointAuth) -> (AuthKind, String) {
    match auth {
        EndpointAuth::None => (AuthKind::None, String::new()),
        EndpointAuth::Bearer { secret } => (AuthKind::Bearer, secret.0.to_string()),
        EndpointAuth::ApiKey { secret } => (AuthKind::ApiKey, secret.0.to_string()),
    }
}

impl EndpointForm {
    /// An empty form for a new profile. `taken` are the other profiles' names.
    #[must_use]
    pub fn new(taken: Vec<CompactString>) -> Self {
        let fields = Fields {
            name: String::new(),
            api: EndpointApi::Anthropic,
            base_url: String::new(),
            via: EndpointVia::Gateway,
            auth: AuthKind::Bearer,
            secret: String::new(),
            map: Vec::new(),
        };
        Self {
            editing: None,
            initial: fields.clone(),
            fields,
            touched: Touched::default(),
            taken,
            headers: BTreeMap::new(),
            compat: EndpointCompat::default(),
            pasted_key: false,
        }
    }

    /// A form that edits `info`'s stored profile. `taken` are the *other*
    /// profiles' names.
    #[must_use]
    pub fn edit(info: &EndpointInfo, taken: Vec<CompactString>) -> Self {
        let p = &info.profile;
        let (auth, secret) = auth_kind(&p.auth);
        let fields = Fields {
            name: p.name.to_string(),
            api: p.api,
            base_url: p.base_url.clone(),
            via: p.via,
            auth,
            secret,
            map: p
                .model_map
                .iter()
                .map(|(from, to)| MapRow {
                    from: from.to_string(),
                    to: to.to_string(),
                })
                .collect(),
        };
        Self {
            editing: Some(p.id),
            initial: fields.clone(),
            fields,
            touched: Touched::default(),
            taken,
            headers: p.headers.clone(),
            compat: p.compat.clone(),
            pasted_key: false,
        }
    }

    /// The profile being edited, or `None` for a new one.
    #[must_use]
    pub const fn editing(&self) -> Option<EndpointId> {
        self.editing
    }

    /// The fields, to show.
    #[must_use]
    pub const fn fields(&self) -> &Fields {
        &self.fields
    }

    /// Which fields were edited.
    #[must_use]
    pub const fn touched(&self) -> Touched {
        self.touched
    }

    /// How many static headers the profile carries (set through the CLI or
    /// the API; their values are never shown).
    #[must_use]
    pub fn header_count(&self) -> usize {
        self.headers.len()
    }

    /// The credential text, for the field.
    #[must_use]
    pub fn secret_text(&self) -> &str {
        &self.fields.secret
    }

    /// Whether anything differs from how the form opened.
    #[must_use]
    pub fn dirty(&self) -> bool {
        self.fields != self.initial
    }

    /// Sets the name (the user typed).
    pub fn set_name(&mut self, text: &str) {
        text.clone_into(&mut self.fields.name);
        self.touched.name = true;
    }

    /// Sets the address (the user typed).
    pub fn set_base_url(&mut self, text: &str) {
        text.clone_into(&mut self.fields.base_url);
        self.touched.url = true;
    }

    /// Sets the credential reference (the user typed).
    pub fn set_secret(&mut self, text: &str) {
        text.clone_into(&mut self.fields.secret);
        self.touched.secret = true;
        self.pasted_key = false;
    }

    /// Picks the wire API.
    pub const fn set_api(&mut self, api: EndpointApi) {
        self.fields.api = api;
    }

    /// Picks direct or through the gateway.
    pub const fn set_via(&mut self, via: EndpointVia) {
        self.fields.via = via;
    }

    /// Picks the kind of authentication.
    pub const fn set_auth(&mut self, auth: AuthKind) {
        self.fields.auth = auth;
    }

    /// Adds an empty model-map row.
    pub fn add_row(&mut self) {
        self.fields.map.push(MapRow::default());
    }

    /// Removes a model-map row.
    pub fn remove_row(&mut self, ix: usize) {
        if ix < self.fields.map.len() {
            self.fields.map.remove(ix);
        }
    }

    /// Sets one side of a model-map row.
    pub fn set_row(&mut self, ix: usize, from: &str, to: &str) {
        if let Some(row) = self.fields.map.get_mut(ix) {
            from.clone_into(&mut row.from);
            to.clone_into(&mut row.to);
        }
    }

    /// Drops a credential that looks like the key itself, and says whether it
    /// did, so the view clears its input too. Call after every edit.
    pub fn drop_pasted_key(&mut self) -> bool {
        if matches!(
            classify_secret(&self.fields.secret),
            SecretInput::Rejected(SecretProblem::LooksLikeKey)
        ) {
            self.fields.secret.clear();
            // Say why, once: the field is empty now, so the error is the
            // explanation the user needs next to it.
            self.touched.secret = true;
            self.pasted_key = true;
            return true;
        }
        false
    }

    /// The address as parsed, when it is usable.
    #[must_use]
    pub fn parsed_url(&self) -> Option<BaseUrl> {
        parse_base_url(&self.fields.base_url).ok()
    }

    /// A suggestion about the address, shown under it.
    #[must_use]
    pub fn hint(&self) -> Option<&'static str> {
        url_hint(self.fields.api, &self.parsed_url()?)
    }

    /// What is wrong with the form now. With `all`, every field counts;
    /// without, only the ones the user has edited (a fresh form is not an
    /// accusation).
    #[must_use]
    pub fn errors(&self, all: bool) -> FormErrors {
        let f = &self.fields;
        let show = |touched: bool| all || touched;
        let name = if show(self.touched.name) {
            check_name(f.name.trim(), &self.taken).err()
        } else {
            None
        };
        let url = if show(self.touched.url) {
            match parse_base_url(&f.base_url) {
                Err(error) => Some(error),
                // The daemon refuses it on either route.
                Ok(url) if !url.https && !url.loopback => Some(UrlError::PlainHttpOffBox),
                Ok(_) => None,
            }
        } else {
            None
        };
        let secret = if f.auth == AuthKind::None {
            None
        } else if self.pasted_key {
            Some(SecretFault::Problem(SecretProblem::LooksLikeKey))
        } else {
            match classify_secret(&f.secret) {
                SecretInput::Reference(_) => None,
                SecretInput::Empty => all.then_some(SecretFault::Required),
                SecretInput::Rejected(problem) => {
                    show(self.touched.secret).then_some(SecretFault::Problem(problem))
                }
            }
        };
        let mut map = Vec::new();
        for (ix, row) in f.map.iter().enumerate() {
            let (from, to) = (row.from.trim(), row.to.trim());
            if from.is_empty() && to.is_empty() {
                continue;
            }
            if from.is_empty() || to.is_empty() {
                map.push((ix, MapError::Incomplete));
            } else if f.map[..ix].iter().any(|r| r.from.trim() == from) {
                map.push((ix, MapError::Duplicate));
            }
        }
        FormErrors {
            name,
            url,
            secret,
            map,
        }
    }

    /// Whether **Save** is on: something changed and nothing is wrong.
    #[must_use]
    pub fn can_save(&self) -> bool {
        self.dirty() && self.errors(true).is_clear()
    }

    /// Checks everything and, when it is all right, builds the profile to
    /// send. The credential moves into the profile and the form keeps none
    /// (see the module docs): a form that was submitted is finished.
    ///
    /// # Errors
    ///
    /// Every problem the form has, as [`errors`](Self::errors) with `all`.
    pub fn submit(&mut self) -> Result<EndpointProfile, FormErrors> {
        let errors = self.errors(true);
        let Ok(url) = parse_base_url(&self.fields.base_url) else {
            return Err(self.reject(errors));
        };
        if !errors.is_clear() {
            return Err(self.reject(errors));
        }
        let f = &self.fields;
        let auth = match (f.auth, classify_secret(&f.secret)) {
            (AuthKind::Bearer, SecretInput::Reference(secret)) => EndpointAuth::Bearer { secret },
            (AuthKind::ApiKey, SecretInput::Reference(secret)) => EndpointAuth::ApiKey { secret },
            _ => EndpointAuth::None,
        };
        let model_map = f
            .map
            .iter()
            .filter(|r| !r.from.trim().is_empty())
            .map(|r| (r.from.trim().into(), r.to.trim().into()))
            .collect();
        let profile = EndpointProfile {
            id: self.editing.unwrap_or_default(),
            name: f.name.trim().into(),
            api: f.api,
            base_url: url.normalized(),
            auth,
            headers: self.headers.clone(),
            model_map,
            compat: self.compat.clone(),
            via: f.via,
        };
        self.fields.secret.clear();
        self.initial.secret.clear();
        Ok(profile)
    }

    /// Marks every field as seen, so all its problems show, and returns them.
    fn reject(&mut self, errors: FormErrors) -> FormErrors {
        self.touched = Touched {
            name: true,
            url: true,
            secret: true,
        };
        errors
    }
}

#[cfg(test)]
mod tests {
    use fleet_protocol::EndpointSource;

    use super::*;

    fn filled() -> EndpointForm {
        let mut form = EndpointForm::new(vec!["taken".into()]);
        form.set_name("cpa-claude");
        form.set_base_url("http://127.0.0.1:8317");
        form.set_secret("env:CPA_CLIENT_KEY");
        form
    }

    fn url_error(raw: &str) -> UrlError {
        parse_base_url(raw).expect_err(raw)
    }

    #[test]
    fn addresses_follow_the_daemons_rules() {
        for ok in [
            "http://127.0.0.1:8317",
            "https://api.example.com",
            "https://example.com/v1",
            "http://localhost:9/x/y",
            "http://[::1]:8317",
        ] {
            assert!(parse_base_url(ok).is_ok(), "{ok}");
        }
        assert_eq!(url_error(""), UrlError::Empty);
        assert_eq!(url_error("   "), UrlError::Empty);
        assert_eq!(url_error("ftp://x"), UrlError::Scheme);
        assert_eq!(url_error("127.0.0.1:8317"), UrlError::Scheme);
        assert_eq!(url_error("http://"), UrlError::NoHost);
        assert_eq!(url_error("http://:8317"), UrlError::NoHost);
        assert_eq!(url_error("http://user:pw@host"), UrlError::Credentials);
        assert_eq!(url_error("https://host/p?q=1"), UrlError::QueryOrFragment);
        assert_eq!(url_error("https://host/#f"), UrlError::QueryOrFragment);
        assert_eq!(url_error("https://ho st"), UrlError::Whitespace);
        // The scheme is case-insensitive.
        assert!(parse_base_url("HTTPS://api.example.com").is_ok_and(|u| u.https));
        assert!(parse_base_url("Http://localhost:9").is_ok_and(|u| u.loopback));
        // A bracketed host must be an IPv6 address; a bracket only there.
        assert_eq!(url_error("http://[localhost]:8317"), UrlError::Host);
        assert_eq!(url_error("http://localhost:65536[::1]/"), UrlError::Host);
        assert_eq!(url_error("http://[::1]x"), UrlError::Host);
        // A stated port must be a port: never read as absent.
        assert_eq!(url_error("http://127.0.0.1:65536"), UrlError::Port);
        assert_eq!(url_error("http://localhost:"), UrlError::Port);
        assert_eq!(url_error("https://[::1]:99999"), UrlError::Port);
    }

    #[test]
    fn a_trailing_slash_is_dropped_and_the_parts_are_named() {
        let url = parse_base_url(" https://gw.example.com:8443/proxy/v1// ").expect("valid");
        assert_eq!(url.authority, "gw.example.com:8443");
        assert_eq!(url.path, "proxy/v1");
        assert!(url.https && !url.loopback);
        assert_eq!(url.normalized(), "https://gw.example.com:8443/proxy/v1");
        assert_eq!(
            parse_base_url("http://127.0.0.1:8317/")
                .expect("valid")
                .normalized(),
            "http://127.0.0.1:8317"
        );
        assert!(parse_base_url("http://[::1]:1").expect("valid").loopback);
        assert!(parse_base_url("http://LOCALHOST").expect("valid").loopback);
    }

    #[test]
    fn the_path_hint_follows_the_wire_api_and_never_blocks() {
        let root = parse_base_url("http://127.0.0.1:8317").expect("valid");
        let v1 = parse_base_url("http://127.0.0.1:8317/v1").expect("valid");
        assert_eq!(url_hint(EndpointApi::Anthropic, &root), None);
        assert!(url_hint(EndpointApi::Anthropic, &v1).is_some_and(|h| h.contains("without /v1")));
        assert_eq!(url_hint(EndpointApi::OpenAiResponses, &v1), None);
        assert!(
            url_hint(EndpointApi::OpenAiResponses, &root).is_some_and(|h| h.contains("end in /v1"))
        );
        let mut form = filled();
        form.set_base_url("http://127.0.0.1:8317/v1");
        assert!(form.hint().is_some());
        assert!(form.errors(true).is_clear(), "a hint is not an error");
    }

    #[test]
    fn plain_http_to_another_machine_is_refused_on_either_route() {
        let mut form = filled();
        form.set_base_url("http://gw.internal:8080");
        assert_eq!(form.errors(false).url, Some(UrlError::PlainHttpOffBox));
        form.set_via(EndpointVia::Direct);
        assert_eq!(form.errors(false).url, Some(UrlError::PlainHttpOffBox));
        assert!(!UrlError::PlainHttpOffBox.to_string().contains("direct"));
        form.set_base_url("https://gw.internal");
        assert_eq!(form.errors(false).url, None);
        form.set_base_url("http://127.0.0.1:8317");
        assert_eq!(form.errors(false).url, None);
    }

    #[test]
    fn references_are_checked_like_the_daemon_checks_them() {
        let reference = |t: &str| matches!(classify_secret(t), SecretInput::Reference(_));
        assert!(reference("env:CPA_CLIENT_KEY"));
        assert!(reference("file:~/.cpa-key"));
        assert!(reference("keychain:fleet/cpa"));
        let rejected = |t: &str| match classify_secret(t) {
            SecretInput::Rejected(p) => p,
            other => panic!("{t}: {other:?}"),
        };
        #[cfg(windows)]
        {
            assert!(reference(r"file:C:\tokens\cpa-key"));
            assert!(reference(r"file:~\.cpa-key"));
            assert_eq!(rejected("file:/etc/fleet/key"), SecretProblem::BadFile);
            assert_eq!(rejected("file:~/../key"), SecretProblem::BadFile);
        }
        #[cfg(not(windows))]
        {
            assert!(reference("file:/etc/fleet/key"));
            assert_eq!(rejected(r"file:C:\tokens\cpa-key"), SecretProblem::BadFile);
        }
        assert_eq!(rejected("env:"), SecretProblem::BadEnv);
        assert_eq!(rejected("env:1BAD"), SecretProblem::BadEnv);
        assert_eq!(rejected("env:A-B"), SecretProblem::BadEnv);
        assert_eq!(rejected("file:relative/key"), SecretProblem::BadFile);
        assert_eq!(rejected("keychain:onlyservice"), SecretProblem::BadKeychain);
        assert_eq!(rejected("keychain:svc/"), SecretProblem::BadKeychain);
        assert_eq!(classify_secret("  "), SecretInput::Empty);
    }

    #[test]
    fn a_scheme_being_typed_is_not_a_pasted_key_but_a_key_is() {
        for typing in ["e", "en", "env", "fil", "keych"] {
            assert_eq!(
                classify_secret(typing),
                SecretInput::Rejected(SecretProblem::UnknownScheme),
                "{typing}"
            );
        }
        for key in [
            "sk-ant-api03-abcdefghijklmnopqrstuvwxyz0123456789",
            "sk-short",
            "0123456789abcdef0123456789abcdef",
        ] {
            assert_eq!(
                classify_secret(key),
                SecretInput::Rejected(SecretProblem::LooksLikeKey),
                "{key}"
            );
        }
        // Words with spaces are prose, not a key.
        assert_eq!(
            classify_secret("my client key for the proxy server"),
            SecretInput::Rejected(SecretProblem::UnknownScheme)
        );
    }

    #[test]
    fn a_pasted_key_is_dropped_at_once_and_never_printed() {
        let key = "sk-ant-api03-abcdefghijklmnopqrstuvwxyz0123456789";
        let mut form = filled();
        form.set_secret(key);
        assert!(form.drop_pasted_key());
        assert_eq!(form.secret_text(), "", "the form keeps none of it");
        let error = form.errors(false).secret;
        assert_eq!(
            error,
            Some(SecretFault::Problem(SecretProblem::LooksLikeKey))
        );
        let say = error.expect("an error").to_string();
        assert!(say.contains("env:NAME") && !say.contains("sk-"), "{say}");
        assert!(!format!("{form:?}").contains("abcdefghijkl"), "{form:?}");
        assert!(form.submit().is_err(), "the explanation blocks saving");
        // Typing a reference afterwards clears the explanation.
        form.set_secret("env:CPA_CLIENT_KEY");
        assert!(form.errors(true).is_clear());
        // A reference is not a key: it stays.
        assert!(!form.drop_pasted_key());
        assert_eq!(form.secret_text(), "env:CPA_CLIENT_KEY");
    }

    #[test]
    fn a_fresh_form_accuses_nothing_until_it_is_edited_or_submitted() {
        let mut form = EndpointForm::new(Vec::new());
        assert!(form.errors(false).is_clear());
        assert!(!form.dirty() && !form.can_save());
        form.set_name("");
        assert_eq!(form.errors(false).name, Some(NameError::Empty));
        let errors = form.submit().expect_err("empty");
        assert_eq!(errors.url, Some(UrlError::Empty));
        assert_eq!(errors.secret, Some(SecretFault::Required));
        assert!(!form.errors(false).is_clear(), "now every field shows");
    }

    #[test]
    fn names_follow_the_daemons_rules_and_must_be_new() {
        let name = |n: &str| {
            let mut form = filled();
            form.set_name(n);
            form.errors(false).name
        };
        assert_eq!(name("cpa-claude"), None);
        assert_eq!(name("a.b_c-1"), None);
        assert_eq!(name(""), Some(NameError::Empty));
        assert_eq!(name("has space"), Some(NameError::Invalid));
        assert_eq!(name("-leading"), Some(NameError::Invalid));
        assert_eq!(name(&"x".repeat(65)), Some(NameError::Invalid));
        assert_eq!(name("taken"), Some(NameError::Taken));
    }

    #[test]
    fn no_authentication_needs_no_credential() {
        let mut form = filled();
        form.set_secret("");
        form.set_auth(AuthKind::None);
        assert!(form.errors(true).is_clear());
        let profile = form.submit().expect("valid");
        assert_eq!(profile.auth, EndpointAuth::None);
        let mut keyed = filled();
        keyed.set_auth(AuthKind::ApiKey);
        let profile = keyed.submit().expect("valid");
        assert!(matches!(profile.auth, EndpointAuth::ApiKey { .. }));
    }

    #[test]
    fn model_map_rows_come_and_go_and_are_checked() {
        let mut form = filled();
        form.add_row();
        assert!(form.errors(true).is_clear(), "a blank row is ignored");
        form.set_row(0, "claude-opus-4", "");
        assert_eq!(form.errors(true).map, vec![(0, MapError::Incomplete)]);
        form.set_row(0, "claude-opus-4", "gpt-5");
        form.add_row();
        form.set_row(1, "claude-opus-4", "other");
        assert_eq!(form.errors(true).map, vec![(1, MapError::Duplicate)]);
        form.set_row(1, "claude-haiku", "gpt-5-mini");
        form.add_row();
        let profile = form.submit().expect("valid");
        assert_eq!(profile.model_map.len(), 2, "the blank row is not sent");
        assert_eq!(
            profile
                .model_map
                .get("claude-opus-4")
                .map(CompactString::as_str),
            Some("gpt-5")
        );
        let mut form = filled();
        form.add_row();
        form.add_row();
        form.remove_row(0);
        form.remove_row(7);
        assert_eq!(form.fields().map.len(), 1);
    }

    #[test]
    fn dirty_follows_the_edits_and_returns_to_clean_when_they_are_undone() {
        let info = EndpointInfo {
            profile: EndpointProfile {
                id: EndpointId::new(),
                name: "cpa-claude".into(),
                api: EndpointApi::Anthropic,
                base_url: "http://127.0.0.1:8317".into(),
                auth: EndpointAuth::Bearer {
                    secret: SecretRef("env:CPA_CLIENT_KEY".into()),
                },
                headers: BTreeMap::from([("x-team".into(), "<redacted>".to_owned())]),
                model_map: BTreeMap::from([("opus".into(), "gpt-5".into())]),
                compat: EndpointCompat {
                    disable_betas: true,
                    ..EndpointCompat::default()
                },
                via: EndpointVia::Gateway,
            },
            source: EndpointSource::Store,
            shadowed: false,
            default_for: Vec::new(),
            default_for_agents: Vec::new(),
            connection: None,
        };
        let mut form = EndpointForm::edit(&info, vec!["other".into()]);
        assert!(!form.dirty() && !form.can_save(), "nothing to save yet");
        assert_eq!(form.header_count(), 1);
        form.set_base_url("http://127.0.0.1:9999");
        assert!(form.dirty() && form.can_save());
        form.set_base_url("http://127.0.0.1:8317");
        assert!(!form.dirty(), "the same again is not a change");
        form.set_via(EndpointVia::Direct);
        assert!(form.dirty());
        // What an edit does not touch goes back as it was.
        form.set_via(EndpointVia::Gateway);
        form.set_name("cpa-claude-2");
        let profile = form.submit().expect("valid");
        assert_eq!(profile.id, info.profile.id, "the same profile");
        assert_eq!(profile.headers, info.profile.headers);
        assert!(profile.compat.disable_betas);
        assert_eq!(profile.name, "cpa-claude-2");
    }

    #[test]
    fn cancelling_is_dropping_the_form_and_submitting_keeps_no_credential() {
        let mut form = filled();
        assert!(form.dirty());
        let profile = form.submit().expect("valid");
        assert_eq!(
            profile.auth,
            EndpointAuth::Bearer {
                secret: SecretRef("env:CPA_CLIENT_KEY".into())
            }
        );
        assert_eq!(form.secret_text(), "", "nothing left in the form");
        assert!(!format!("{form:?}").contains("CPA_CLIENT_KEY"), "{form:?}");
        assert_eq!(profile.base_url, "http://127.0.0.1:8317");
        assert_eq!(profile.name, "cpa-claude");
    }

    #[test]
    fn debug_never_prints_the_credential_text() {
        let mut form = filled();
        form.set_secret("env:SOME_NAME");
        assert!(!format!("{form:?}").contains("SOME_NAME"));
        assert_eq!(
            format!("{:?}", classify_secret("env:SOME_NAME")),
            "Reference(..)"
        );
    }
}
