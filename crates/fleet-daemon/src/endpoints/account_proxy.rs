//! The one account-proxy (`CLIProxyAPI`) connection: `get/set/test/remove_account_proxy`.
//!
//! A connection is a base URL plus an optional client-key [`SecretRef`]. It is
//! either stored by the daemon (`kv` key [`KV_CONNECTION`], set through the
//! API) or the `[[account_proxy]]` of `config.toml` (read-only; it wins, and a
//! stored one is then ignored). Either way it yields the gateway profiles
//! `<name>-claude`, `<name>-codex` and `<name>-chat` (see
//! [`connection_profiles`]); a stored connection is named [`CONNECTION`].
//!
//! **The check** ([`EndpointService::check_proxy`]) is one direct
//! `GET <url>/v1/models` per checked connection, classified into a [`ProxyFailure`].
//! It runs only when a client asks (`set` and `test`): never on a timer, at
//! startup or as a retry, because `CLIProxyAPI` bans an address for 30 minutes
//! after five wrong keys. The last check and its models (none when it failed)
//! are kept by URL for the stored connection ([`KV_CHECK`]). Config connections
//! keep last successful models by name and URL. A restart restores checks
//! for literal addresses only, without a network call.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use compact_str::CompactString;
use fleet_core::capabilities::SelectValueInfo;
use fleet_core::endpoint::{
    EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia, SecretRef,
};
use fleet_core::model::HarnessKind;
use fleet_core::{EndpointId, Timestamp};
use fleet_gateway::{ProbeError, probe_get};
use fleet_harness::endpoint::Secret;
use fleet_protocol::Catalog;
use fleet_protocol::routing::{
    AccountProxy, AccountProxyResult, EndpointSource, ProxyCheck, ProxyFailure, ProxyModel,
};
use fleet_store::{Store, WriteCmd, kv};
use serde::{Deserialize, Serialize};

use super::{
    EndpointService, MAX_PROBE_BYTES, ProxyConnection, config_profile_id, endpoint_profiles,
    gateway_credential_env, validate_profile, validate_profile_for_write,
};
use crate::error::{ServiceError, ServiceResult};
use crate::secrets::{SecretSource, SecretStore};

/// The name of the stored connection (its profiles are `cpa-claude`, ...).
pub const CONNECTION: &str = "cpa";

/// `kv` key of the stored connection (JSON [`StoredRow`]).
pub const KV_CONNECTION: &str = "account_proxy";

/// `kv` key of the cached check (JSON [`CachedCheck`]). Versioned: a check
/// saved before plain-http `localhost` was pinned to `127.0.0.1` (the old
/// `account_proxy.check`) may list another listener's models, so it is never
/// read.
pub const KV_CHECK: &str = "account_proxy.check.v2";
const KV_CONFIG_CHECKS: &str = "account_proxy.config_checks.v2";

/// How long a check waits for the proxy when `RoutingConfig` says nothing.
pub const DEFAULT_CHECK_TIMEOUT: Duration = Duration::from_secs(15);

/// Most models kept from one model list.
const MAX_PROXY_MODELS: usize = 1024;

/// The stored connection as written to `kv`. Only the reference, never a key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct StoredRow {
    url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key_ref: Option<SecretRef>,
}

pub(super) fn stored_env_names(conn: &fleet_store::Connection) -> fleet_store::Result<Vec<String>> {
    let Some(value) = fleet_store::kv::get(conn, KV_CONNECTION)? else {
        return Ok(Vec::new());
    };
    let row: StoredRow = serde_json::from_slice(&value)?;
    Ok(row
        .key_ref
        .iter()
        .map(|key| key.0.as_str())
        .chain([row.url.as_str()])
        .filter_map(|text| text.strip_prefix("env:").map(str::to_owned))
        .collect())
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Address {
    pub(super) reference: String,
    value: Secret,
    host: Secret,
}

impl Address {
    pub(super) fn url(&self) -> &str {
        self.value.expose()
    }

    pub(super) fn allows(&self, text: &str) -> bool {
        let host = self.host.expose().as_bytes();
        !text
            .as_bytes()
            .windows(host.len())
            .any(|part| part.eq_ignore_ascii_case(host))
    }

    pub(super) fn protect(self: &Arc<Self>, spec: &mut fleet_gateway::RouteSpec) {
        let address = Arc::clone(self);
        spec.response_text_allowed = Some(Arc::new(move |text| address.allows(text)));
    }
}

pub(super) async fn resolve_url(
    raw: &str,
    secrets: &SecretStore,
    record: impl FnOnce(&str),
) -> ServiceResult<Option<Arc<Address>>> {
    let Some(name) = raw.strip_prefix("env:") else {
        return Ok(None);
    };
    let reference = SecretRef(raw.into());
    SecretSource::parse(&reference).map_err(|error| ServiceError::invalid(error.to_string()))?;
    super::validate_gateway_env_name(Some(name))?;
    record(name);
    let value = secrets.resolve(&reference).await.map_err(|_| {
        ServiceError::invalid(format!(
            "account proxy URL variable {name} is missing or empty"
        ))
    })?;
    let url = normalize_url(value.expose()).map_err(ServiceError::invalid)?;
    let authority = host_of(&url)
        .parse::<http::uri::Authority>()
        .map_err(|_| ServiceError::invalid("invalid account proxy authority"))?;
    let host = authority.host().trim_matches(['[', ']']);
    if host.is_empty() {
        return Err(ServiceError::invalid("missing account proxy host"));
    }
    Ok(Some(Arc::new(Address {
        reference: raw.to_owned(),
        host: Secret::new(host),
        value: Secret::new(url),
    })))
}

/// The last check of the connection at `url`, and the models of the last ok
/// one (a failed re-check keeps them).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct CachedCheck {
    url: String,
    #[serde(skip)]
    resolved: Option<Arc<Address>>,
    check: ProxyCheck,
    #[serde(default)]
    models: Vec<ProxyModel>,
}

impl CachedCheck {
    fn matches(&self, conn: &Connection) -> bool {
        self.url == conn.url && self.resolved == conn.resolved
    }

    fn refreshed(conn: &Connection, check: ProxyCheck, older: Option<&Self>) -> (Self, bool) {
        let previous = older.filter(|cached| cached.matches(conn));
        let models = if check.ok {
            check.models.clone()
        } else {
            previous.map_or_else(Vec::new, |cached| cached.models.clone())
        };
        let changed = previous.is_none_or(|cached| {
            cached.models != models
                || cached.check.ok != check.ok
                || cached.check.failure != check.failure
        });
        (
            Self {
                url: conn.url.clone(),
                resolved: conn.resolved.clone(),
                check,
                models,
            },
            changed,
        )
    }
}

/// One connection with the profiles it yields.
#[derive(Debug, Clone)]
pub(super) struct Connection {
    pub(super) name: CompactString,
    pub(super) url: String,
    pub(super) resolved: Option<Arc<Address>>,
    pub(super) key: Option<SecretRef>,
    pub(super) source: EndpointSource,
    pub(super) profiles: Vec<(EndpointProfile, ProxyConnection)>,
}

impl Connection {
    fn hide_url(&mut self) {
        if self.resolved.is_some() {
            for (profile, _) in &mut self.profiles {
                profile.base_url.clone_from(&self.url);
            }
        }
    }
}

/// What the service keeps about the account proxy.
#[derive(Debug, Default)]
pub(super) struct ProxyState {
    revision: u64,
    /// Config connections, with the one shown in the summary first.
    config: Vec<Connection>,
    /// A configured connection name, even if all config connections were skipped.
    configured_name: Option<CompactString>,
    /// The stored connection; never set while a connection is configured.
    pub(super) stored: Option<Connection>,
    cache: Option<CachedCheck>,
    config_checks: BTreeMap<CompactString, CachedCheck>,
}

impl ProxyState {
    pub(super) fn configured_address(&self, name: &str) -> Option<Arc<Address>> {
        self.config
            .iter()
            .find(|conn| conn.name == name)?
            .resolved
            .clone()
    }

    pub(super) fn expand(&self, profile: &mut EndpointProfile) -> Option<Arc<Address>> {
        if let Some(conn) = self.config.iter().chain(&self.stored).find(|conn| {
            conn.url == profile.base_url
                && conn
                    .profiles
                    .iter()
                    .any(|(candidate, _)| candidate.id == profile.id)
        }) && let Some(address) = &conn.resolved
        {
            address.url().clone_into(&mut profile.base_url);
            if matches!(
                profile.api,
                EndpointApi::OpenAiResponses | EndpointApi::OpenAiChat
            ) {
                profile.base_url.push_str("/v1");
            }
            return Some(Arc::clone(address));
        }
        None
    }

    pub(super) fn current(&self) -> Option<&Connection> {
        self.config.first().or(self.stored.as_ref())
    }

    fn cached(&self, conn: &Connection) -> Option<&CachedCheck> {
        match conn.source {
            EndpointSource::Config => self.config_checks.get(&conn.name),
            EndpointSource::Store => self.cache.as_ref(),
        }
        .filter(|cached| cached.matches(conn))
    }
}

/// Which derived profiles a connection provides.
#[derive(Debug, Clone, Copy)]
pub(super) struct Provides {
    pub(super) claude: bool,
    pub(super) codex: bool,
    pub(super) chat: bool,
    pub(super) gemini: bool,
}

/// The gateway profiles connection `name` at `url` yields: `<name>-claude`
/// (Anthropic, `<url>`), `<name>-codex` (`OpenAI` Responses, `<url>/v1`) and
/// `<name>-chat` (`OpenAI` chat completions, `<url>/v1`). An opt-in config
/// connection also yields `<name>-gemini` (Gemini, `<url>`). Profile ids
/// derive from their names.
pub(super) fn connection_profiles(
    name: &str,
    url: &str,
    key: Option<&SecretRef>,
    keep_chat_on_one_account: bool,
    provides: Provides,
) -> Vec<(EndpointProfile, ProxyConnection)> {
    let url = url.trim_end_matches('/');
    [
        (
            provides.claude,
            "claude",
            EndpointApi::Anthropic,
            url.to_owned(),
        ),
        (
            provides.codex,
            "codex",
            EndpointApi::OpenAiResponses,
            format!("{url}/v1"),
        ),
        (
            provides.chat,
            "chat",
            EndpointApi::OpenAiChat,
            format!("{url}/v1"),
        ),
        (
            provides.gemini,
            "gemini",
            EndpointApi::Gemini,
            url.to_owned(),
        ),
    ]
    .into_iter()
    .filter(|(enabled, ..)| *enabled)
    .map(|(_, suffix, api, base_url)| {
        let profile_name = CompactString::from(format!("{name}-{suffix}"));
        let profile = EndpointProfile {
            id: config_profile_id(&profile_name),
            name: profile_name,
            api,
            base_url,
            auth: key
                .cloned()
                .map_or(EndpointAuth::None, |secret| EndpointAuth::Bearer { secret }),
            headers: BTreeMap::new(),
            model_map: BTreeMap::new(),
            compat: EndpointCompat::default(),
            via: EndpointVia::Gateway,
        };
        let conn = ProxyConnection {
            name: CompactString::from(name),
            keep_chat_on_one_account,
        };
        (profile, conn)
    })
    .collect()
}

/// A stored connection at `url` (already normalized) with `key`.
fn stored_connection(
    url: String,
    key: Option<SecretRef>,
    resolved: Option<Arc<Address>>,
) -> Connection {
    let all = Provides {
        claude: true,
        codex: true,
        chat: true,
        gemini: false,
    };
    Connection {
        profiles: connection_profiles(
            CONNECTION,
            resolved.as_deref().map_or(url.as_str(), Address::url),
            key.as_ref(),
            true,
            all,
        ),
        resolved,
        name: CONNECTION.into(),
        url,
        key,
        source: EndpointSource::Store,
    }
}

fn public_url(raw: &str) -> Result<String, String> {
    if raw.starts_with("env:") {
        Ok(raw.to_owned())
    } else {
        normalize_url(raw)
    }
}

/// Normalizes a proxy address the way Canopy does
/// (`shared/account-proxy.ts:66-89`): trimmed, `https://` added when there is
/// no scheme, only `http`/`https`, no userinfo, query or fragment, trailing
/// `/` and a pasted `/v1`, `/v8/management` or `/v0/management` dropped. A
/// path prefix (`/cpa`) is kept. Whether plain `http` is allowed is
/// [`validate_profile`]'s call (loopback only, as for every gateway profile).
///
/// # Errors
///
/// Why the address is not usable; never quotes userinfo.
pub fn normalize_url(raw: &str) -> Result<String, String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Err("enter the proxy's address, such as https://proxy.example.com".to_owned());
    }
    let with_scheme = if raw.contains("://") {
        raw.to_owned()
    } else {
        format!("https://{raw}")
    };
    let (scheme, rest) = with_scheme.split_once("://").unwrap_or(("", ""));
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return Err("the address must start with http:// or https://".to_owned());
    }
    if rest.contains(|c: char| c.is_whitespace() || c.is_control()) {
        return Err("the address must not contain spaces".to_owned());
    }
    if rest.contains(['?', '#']) {
        return Err("the address must not contain a query or fragment".to_owned());
    }
    let (authority, path) = rest.split_once('/').map_or((rest, ""), |(a, p)| (a, p));
    if authority.contains('@') {
        return Err(
            "the address must not contain credentials; give the client key as a reference"
                .to_owned(),
        );
    }
    if authority.is_empty() {
        return Err("the address has no host".to_owned());
    }
    let mut path = path.trim_end_matches('/');
    for suffix in ["v8/management", "v0/management", "v1"] {
        if path == suffix {
            path = "";
            break;
        }
        if let Some(prefix) = path.strip_suffix(suffix).and_then(|p| p.strip_suffix('/')) {
            path = prefix.trim_end_matches('/');
            break;
        }
    }
    // The gateway refuses `;`, `%`, `\\` and dot segments in a route's path,
    // so a prefix that passed the probe could still fail every session.
    let plain = |seg: &str| {
        !seg.is_empty()
            && seg != "."
            && seg != ".."
            && seg
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~'))
    };
    if !path.is_empty() && !path.split('/').all(plain) {
        return Err(
            "the address path may only hold plain segments (letters, digits, - . _ ~)".to_owned(),
        );
    }
    let scheme = scheme.to_ascii_lowercase();
    Ok(if path.is_empty() {
        format!("{scheme}://{authority}")
    } else {
        format!("{scheme}://{authority}/{path}")
    })
}

/// `host[:port]` of a normalized URL.
fn host_of(url: &str) -> &str {
    let rest = url.split_once("://").map_or(url, |(_, r)| r);
    rest.split('/').next().unwrap_or(rest)
}

/// The models of an `OpenAI`-style list (`{"data": [{"id", "owned_by"}]}`),
/// deduplicated, at most [`MAX_PROXY_MODELS`]; `None` for any other body.
fn model_list(body: &[u8]) -> Option<Vec<ProxyModel>> {
    #[derive(Deserialize)]
    struct List {
        data: Vec<serde_json::Value>,
    }
    let list: List = serde_json::from_slice(body).ok()?;
    let mut out: Vec<ProxyModel> = Vec::new();
    for entry in &list.data {
        let Some(id) = entry.get("id").and_then(serde_json::Value::as_str) else {
            continue;
        };
        // Ids reach terminals and `--model` arguments: a proxy that sends
        // control characters or an absurd length gets the entry dropped.
        if id.is_empty() || !printable(id, 256) || out.iter().any(|m| m.id == id) {
            continue;
        }
        out.push(ProxyModel {
            id: id.into(),
            owned_by: entry
                .get("owned_by")
                .and_then(serde_json::Value::as_str)
                .filter(|o| !o.is_empty() && printable(o, 64))
                .map(CompactString::from),
        });
        if out.len() == MAX_PROXY_MODELS {
            break;
        }
    }
    Some(out)
}

/// `text` is at most `max` bytes and holds no control character.
fn printable(text: &str, max: usize) -> bool {
    text.len() <= max && !text.chars().any(char::is_control)
}

fn compatible_owner(api: EndpointApi, owner: Option<&str>) -> bool {
    let Some(owner) = owner else { return true };
    if owner.eq_ignore_ascii_case("anthropic") || owner.eq_ignore_ascii_case("claude") {
        api == EndpointApi::Anthropic
    } else if owner.eq_ignore_ascii_case("openai") || owner.eq_ignore_ascii_case("codex") {
        matches!(api, EndpointApi::OpenAiChat | EndpointApi::OpenAiResponses)
    } else if owner.eq_ignore_ascii_case("google") || owner.eq_ignore_ascii_case("gemini") {
        api == EndpointApi::Gemini
    } else {
        true
    }
}

/// The answer's `X-CPA-VERSION`, when it is a short printable token.
fn version_of(header: Option<&fleet_gateway::HeaderValue>) -> Option<String> {
    let value = header?.to_str().ok()?.trim();
    (!value.is_empty() && value.len() <= 32 && value.chars().all(|c| c.is_ascii_graphic()))
        .then(|| value.to_owned())
}

/// What a check found before timing is filled in.
struct Outcome {
    failure: Option<ProxyFailure>,
    status: Option<u16>,
    version: Option<String>,
    models: Vec<ProxyModel>,
    message: Option<String>,
}

impl Outcome {
    fn failed(failure: ProxyFailure, message: impl Into<String>) -> Self {
        Self {
            failure: Some(failure),
            status: None,
            version: None,
            models: Vec::new(),
            message: Some(message.into()),
        }
    }
}

/// Classifies one answer to `GET <url>/v1/models`. Never quotes the body.
fn classify(status: u16, version: Option<String>, body: &[u8], host: &str) -> Outcome {
    let list = (200..300)
        .contains(&status)
        .then(|| model_list(body))
        .flatten();
    let (failure, message) = match status {
        _ if list.is_some() => (None, None),
        401 => (
            Some(ProxyFailure::Unauthorized),
            Some("the proxy refused the client key (401); fleet will not retry it".to_owned()),
        ),
        403 => {
            let text = String::from_utf8_lossy(body).to_ascii_lowercase();
            if text.contains("banned") || text.contains("too many failed") {
                (
                    Some(ProxyFailure::Blocked),
                    Some("the proxy has blocked this address after too many wrong keys".to_owned()),
                )
            } else {
                (
                    Some(ProxyFailure::Unauthorized),
                    Some(
                        "the proxy refused the client key (403); fleet will not retry it"
                            .to_owned(),
                    ),
                )
            }
        }
        500..=599 => (
            Some(ProxyFailure::ServerError),
            Some(format!(
                "{host} answered {status}; it is reachable but failing"
            )),
        ),
        _ if version.is_none() => (
            Some(ProxyFailure::NotProxy),
            Some(format!(
                "{host} answered {status} without a model list; it is not a CLIProxyAPI"
            )),
        ),
        _ => (
            Some(ProxyFailure::Other),
            Some(format!("unexpected answer {status} from {host}")),
        ),
    };
    Outcome {
        failure,
        status: Some(status),
        version,
        models: list.unwrap_or_default(),
        message,
    }
}

fn probe_failure(error: &ProbeError, host: &str, timeout: Duration) -> Outcome {
    match error {
        ProbeError::BadUrl(why) => Outcome::failed(ProxyFailure::BadUrl, why.clone()),
        ProbeError::Dns => Outcome::failed(ProxyFailure::Dns, format!("{host} did not resolve")),
        ProbeError::Refused => Outcome::failed(
            ProxyFailure::Refused,
            format!("nothing accepted a connection at {host}"),
        ),
        ProbeError::Tls(_)
            if host
                .strip_prefix("env:")
                .is_some_and(|name| !name.starts_with(|ch: char| ch.is_ascii_digit())) =>
        {
            Outcome::failed(
                ProxyFailure::Tls,
                format!("the TLS handshake with {host} failed"),
            )
        }
        ProbeError::Tls(why) => Outcome::failed(
            ProxyFailure::Tls,
            format!("the TLS handshake with {host} failed: {why}"),
        ),
        ProbeError::Timeout => Outcome::failed(
            ProxyFailure::Timeout,
            format!(
                "{host} did not answer within {} seconds",
                timeout.as_secs_f32()
            ),
        ),
        ProbeError::NotLoopback => Outcome::failed(
            ProxyFailure::BadUrl,
            "a key over plain http goes only to a loopback address; use https://".to_owned(),
        ),
        ProbeError::Other(why) => Outcome::failed(ProxyFailure::Other, why.clone()),
    }
}

fn kv_put<T: Serialize>(key: &str, value: &T) -> ServiceResult<WriteCmd> {
    Ok(WriteCmd::PutKv {
        key: key.to_owned(),
        value: serde_json::to_vec(value)
            .map_err(|e| ServiceError::internal(format!("encode {key}: {e}")))?,
    })
}

async fn kv_read<T: for<'de> Deserialize<'de>>(store: &Store, key: &'static str) -> Option<T> {
    match store.read(move |conn| kv::get(conn, key)).await {
        Ok(Some(bytes)) => {
            if let Ok(value) = serde_json::from_slice(&bytes) {
                Some(value)
            } else {
                tracing::warn!(key, "ignoring an unreadable account-proxy row");
                None
            }
        }
        Ok(None) => None,
        Err(error) => {
            tracing::warn!(%error, key, "could not read the account-proxy row");
            None
        }
    }
}

/// Loads the stored connection and the cached check. A stored connection is
/// ignored (and left in `kv`) while any connection is configured, or when its
/// profile names are taken by `config.toml`. A valid row still contributes to the
/// startup environment policy in either case.
pub(super) async fn load(
    store: &Store,
    secrets: &SecretStore,
    config: Vec<Connection>,
    configured_name: Option<CompactString>,
    config_names: &BTreeSet<&str>,
    startup_env_names: &mut super::StartupGatewayEnvNames,
) -> ServiceResult<ProxyState> {
    let row = kv_read::<StoredRow>(store, KV_CONNECTION).await;
    let shadowed = configured_name.is_some()
        || ["cpa-claude", "cpa-codex", "cpa-chat"]
            .iter()
            .any(|name| config_names.contains(name));
    let resolved = match &row {
        Some(row) if !shadowed => {
            resolve_url(&row.url, secrets, |name| {
                startup_env_names.insert_shared(name.to_owned());
            })
            .await?
        }
        _ => None,
    };
    let stored = match row {
        Some(row) if shadowed && row.url.starts_with("env:") => {
            for key in row.key_ref.iter().chain([&SecretRef(row.url.into())]) {
                if let Ok(SecretSource::Env(name)) = SecretSource::parse_stored(key)
                    && super::validate_gateway_env_name(Some(&name)).is_ok()
                {
                    startup_env_names.insert_shared(name);
                }
            }
            None
        }
        Some(row) => match public_url(&row.url) {
            Ok(url) => {
                let mut conn = stored_connection(url, row.key_ref, resolved);
                // The same check `set` makes: a row saved by an older daemon
                // is never trusted as it is.
                let invalid = conn
                    .profiles
                    .iter()
                    .find_map(|(p, _)| validate_profile(p).err());
                if let Some(error) = invalid {
                    #[cfg(windows)]
                    startup_env_names.record_rejected(
                        super::RejectedSource::StoredProxy,
                        conn.key.as_ref().and_then(|key| key.0.strip_prefix("env:")),
                    );
                    tracing::warn!(
                        reason = %error.message,
                        "the stored account proxy is ignored: its address fails the check `set` makes"
                    );
                    None
                } else {
                    conn.hide_url();
                    startup_env_names.extend_shared(
                        conn.key
                            .as_ref()
                            .and_then(|key| key.0.strip_prefix("env:"))
                            .map(str::to_owned),
                    );
                    if configured_name.is_some() {
                        tracing::warn!(
                            "a stored account proxy is ignored while config.toml defines [[account_proxy]]"
                        );
                        None
                    } else if conn
                        .profiles
                        .iter()
                        .any(|(p, _)| config_names.contains(p.name.as_str()))
                    {
                        tracing::warn!(
                            "the stored account proxy is ignored: config.toml uses its profile names (cpa-*)"
                        );
                        None
                    } else {
                        Some(conn)
                    }
                }
            }
            Err(error) => {
                #[cfg(windows)]
                startup_env_names.record_rejected(
                    super::RejectedSource::StoredProxy,
                    row.key_ref
                        .as_ref()
                        .and_then(|key| key.0.strip_prefix("env:")),
                );
                tracing::warn!(%error, "ignoring a stored account proxy with an unusable address");
                None
            }
        },
        None => None,
    };
    let cache = kv_read::<CachedCheck>(store, KV_CHECK)
        .await
        .filter(|check| !check.url.starts_with("env:"));
    let mut config_checks: BTreeMap<CompactString, CachedCheck> =
        kv_read(store, KV_CONFIG_CHECKS).await.unwrap_or_default();
    config_checks.retain(|name, check| {
        config
            .iter()
            .any(|conn| conn.name == *name && check.matches(conn))
    });
    Ok(ProxyState {
        revision: 0,
        config,
        configured_name,
        stored,
        cache,
        config_checks,
    })
}

impl EndpointService {
    /// The connection in force with its cached check (`get_account_proxy`).
    /// In memory; no I/O.
    #[must_use]
    pub fn account_proxy(&self) -> Option<AccountProxy> {
        let state = self.proxy.lock();
        let conn = state.current()?;
        Some(self.proxy_view(conn, state.cached(conn)))
    }

    fn proxy_view(&self, conn: &Connection, cache: Option<&CachedCheck>) -> AccountProxy {
        AccountProxy {
            name: conn.name.clone(),
            url: conn.url.clone(),
            key: conn.key.clone(),
            source: conn.source,
            routes: self.proxy_routes(conn),
            check: cache.map(|c| c.check.clone()),
        }
    }

    /// The harnesses whose default profile belongs to `conn`.
    fn proxy_routes(&self, conn: &Connection) -> Vec<HarnessKind> {
        [HarnessKind::Claude, HarnessKind::Codex, HarnessKind::Acp]
            .into_iter()
            .filter(|kind| {
                if *kind == HarnessKind::Acp {
                    self.antigravity_default
                        .is_some_and(|id| conn.profiles.iter().any(|(p, _)| p.id == id))
                } else {
                    self.default_name(*kind, Some(conn))
                        .is_some_and(|name| conn.profiles.iter().any(|(p, _)| p.name == name))
                }
            })
            .collect()
    }

    pub(crate) fn proxy_routes_for_api(&self, api: EndpointApi) -> Vec<EndpointId> {
        let state = self.proxy.lock();
        state
            .config
            .iter()
            .chain(&state.stored)
            .flat_map(|conn| &conn.profiles)
            .filter(|(profile, _)| profile.api == api)
            .map(|(profile, _)| profile.id)
            .collect()
    }

    pub(super) fn proxy_select_values(
        &self,
        endpoint: EndpointId,
        required: Option<EndpointApi>,
    ) -> Option<Vec<SelectValueInfo>> {
        let state = self.proxy.lock();
        let (connection, api) = state.config.iter().chain(&state.stored).find_map(|conn| {
            conn.profiles.iter().find_map(|(profile, _)| {
                (profile.id == endpoint && required.is_none_or(|api| profile.api == api))
                    .then_some((conn, profile.api))
            })
        })?;
        let mut seen = BTreeSet::new();
        Some(
            state
                .cached(connection)
                .into_iter()
                .flat_map(|cache| &cache.models)
                .filter(|model| !model.id.trim().is_empty())
                .filter(|model| compatible_owner(api, model.owned_by.as_deref()))
                .filter(|model| seen.insert(model.id.as_str()))
                .take(MAX_PROXY_MODELS)
                .map(|model| SelectValueInfo {
                    id: model.id.to_string(),
                    name: model.id.to_string(),
                })
                .collect(),
        )
    }

    /// The models of the last ok check of the native harness's default
    /// connection. ACP model catalogs come from the agent instead. No I/O.
    #[must_use]
    pub(crate) fn proxy_models(&self, kind: HarnessKind) -> Vec<ProxyModel> {
        let state = self.proxy.lock();
        let Some(name) = self.default_name(kind, state.stored.as_ref()) else {
            return Vec::new();
        };
        state
            .config
            .iter()
            .chain(state.stored.iter())
            .find(|conn| {
                conn.profiles
                    .iter()
                    .any(|(profile, _)| profile.name == name)
            })
            .and_then(|conn| state.cached(conn))
            .map_or_else(Vec::new, |cache| cache.models.clone())
    }

    /// Checks the proxy at `url` and stores it only when the check is ok.
    ///
    /// # Errors
    ///
    /// `InvalidRequest` when `config.toml` defines the connection or its
    /// profile names are taken; a failed check is an `Ok` result.
    pub async fn set_account_proxy(
        &self,
        url: &str,
        key: Option<SecretRef>,
    ) -> ServiceResult<AccountProxyResult> {
        if let Some(name) = &self.proxy.lock().configured_name {
            return Err(ServiceError::invalid(format!(
                "the account proxy `{name}` is defined in config.toml; edit it there"
            )));
        }
        let _writing = self.proxy_writing.lock().await;
        let started = Instant::now();
        let current = || self.account_proxy();
        let url = url.trim();
        let resolved = resolve_url(url, &self.secrets, |name| {
            self.record_gateway_env_name(Some(name));
        })
        .await?;
        let url = match public_url(url) {
            Ok(url) => url,
            Err(why) => {
                let check = finish(Outcome::failed(ProxyFailure::BadUrl, why), started);
                return Ok(AccountProxyResult {
                    check,
                    proxy: current(),
                });
            }
        };
        let mut conn = stored_connection(url, key, resolved);
        for (profile, _) in &conn.profiles {
            if let Err(e) = validate_profile_for_write(profile) {
                let check = finish(Outcome::failed(ProxyFailure::BadUrl, e.message), started);
                return Ok(AccountProxyResult {
                    check,
                    proxy: current(),
                });
            }
            self.refuse_taken_name(&profile.name).await?;
        }
        conn.hide_url();
        let check = self.check_proxy(&conn).await;
        if !check.ok {
            return Ok(AccountProxyResult {
                check,
                proxy: current(),
            });
        }
        let cache = CachedCheck {
            url: conn.url.clone(),
            resolved: conn.resolved.clone(),
            models: check.models.clone(),
            check: check.clone(),
        };
        let row = StoredRow {
            url: conn.url.clone(),
            key_ref: conn.key.clone(),
        };
        for (profile, _) in &conn.profiles {
            self.record_gateway_env_name(gateway_credential_env(profile));
        }
        self.store.write(kv_put(KV_CONNECTION, &row)?).await?;
        self.store.write(kv_put(KV_CHECK, &cache)?).await?;
        let proxy = {
            let mut state = self.proxy.lock();
            state.stored = Some(conn);
            state.cache = Some(cache);
            state.revision += 1;
            state.current().map(|c| self.proxy_view(c, state.cached(c)))
        };
        tracing::info!(url = %row.url, models = check.models.len(), "account proxy saved");
        self.endpoint_catalog_changed();
        Ok(AccountProxyResult { check, proxy })
    }

    /// `InvalidRequest` when a profile called `name` exists outside the
    /// account proxy (`config.toml` or a stored profile).
    async fn refuse_taken_name(&self, name: &str) -> ServiceResult<()> {
        let in_config = self.config_shadows(name);
        let owned = name.to_owned();
        let stored = self
            .store
            .read(move |conn| endpoint_profiles::get_by_name(conn, &owned))
            .await?;
        if in_config || stored.is_some() {
            return Err(ServiceError::invalid(format!(
                "an endpoint profile named `{name}` already exists ({}); rename or remove it before connecting an account proxy",
                if in_config { "config.toml" } else { "stored" }
            )));
        }
        Ok(())
    }

    /// Refreshes the summary, configured defaults and explicit ACP routes.
    ///
    /// # Errors
    ///
    /// `NotFound` when there is no connection, `Conflict` if another write
    /// superseded the probe; a failed check is an `Ok` result.
    pub async fn test_account_proxy(&self) -> ServiceResult<AccountProxyResult> {
        let (revision, connections) = {
            let state = self.proxy.lock();
            let connections = state
                .config
                .iter()
                .chain(&state.stored)
                .enumerate()
                .filter(|(index, conn)| {
                    *index == 0
                        || !self.proxy_routes(conn).is_empty()
                        || conn.profiles.iter().any(|(profile, _)| {
                            self.acp_proxy_defaults.contains(&profile.id)
                                || self.acp_explicit_apis.contains(&profile.api)
                        })
                })
                .map(|(_, conn)| conn.clone())
                .collect::<Vec<_>>();
            (state.revision, connections)
        };
        let summary = connections
            .first()
            .ok_or_else(|| ServiceError::not_found("account proxy (set one first)"))?;
        let mut results =
            futures::future::join_all(connections.iter().map(|conn| self.check_proxy(conn))).await;
        let _writing = self.proxy_writing.lock().await;
        if self.proxy.lock().revision != revision {
            return Err(ServiceError::conflict("account proxy changed during check"));
        }
        if summary.source == EndpointSource::Config {
            let mut caches = self.proxy.lock().config_checks.clone();
            let mut changed = false;
            for (conn, check) in connections.iter().zip(results) {
                let (cache, updated) = CachedCheck::refreshed(conn, check, caches.get(&conn.name));
                caches.insert(conn.name.clone(), cache);
                changed |= updated;
            }
            let cache = caches.get(&summary.name).ok_or_else(|| {
                ServiceError::internal("account proxy check did not return the summary connection")
            })?;
            let result = AccountProxyResult {
                check: cache.check.clone(),
                proxy: Some(self.proxy_view(summary, Some(cache))),
            };
            self.store.write(kv_put(KV_CONFIG_CHECKS, &caches)?).await?;
            {
                let mut state = self.proxy.lock();
                state.config_checks = caches;
                state.revision += 1;
            }
            self.announce_proxy_check(changed);
            return Ok(result);
        }
        let url = summary.url.clone();
        let check = results
            .pop()
            .ok_or_else(|| ServiceError::internal("missing proxy check"))?;
        let previous = {
            let state = self.proxy.lock();
            state.cached(summary).cloned()
        };
        // A failed check drops the saved list: it may no longer be what the
        // proxy at this URL serves.
        let models = check.models.clone();
        let changed = previous.as_ref().is_none_or(|p| {
            p.models != models || p.check.ok != check.ok || p.check.failure != check.failure
        });
        let cache = CachedCheck {
            url,
            resolved: summary.resolved.clone(),
            check: check.clone(),
            models,
        };
        self.store.write(kv_put(KV_CHECK, &cache)?).await?;
        let proxy = {
            let mut state = self.proxy.lock();
            state.cache = Some(cache);
            state.revision += 1;
            state.current().map(|c| self.proxy_view(c, state.cached(c)))
        };
        self.announce_proxy_check(changed);
        Ok(AccountProxyResult { check, proxy })
    }

    fn announce_proxy_check(&self, changed: bool) {
        if changed {
            self.catalogs.announce(Catalog::Endpoints);
            self.catalogs.announce(Catalog::Harnesses);
        }
    }

    /// Forgets the stored connection (and its cached check). Sessions that
    /// recorded one of its profiles fail to resume until it is set again.
    ///
    /// # Errors
    ///
    /// `InvalidRequest` when `config.toml` defines the connection.
    pub async fn remove_account_proxy(&self) -> ServiceResult<()> {
        if let Some(name) = &self.proxy.lock().configured_name {
            return Err(ServiceError::invalid(format!(
                "the account proxy `{name}` is defined in config.toml; edit it there"
            )));
        }
        let _writing = self.proxy_writing.lock().await;
        // Delete the rows even when nothing is in force: start-up skips a
        // stored row whose names clash, and it must not come back later.
        let had = self.proxy.lock().stored.is_some();
        self.store
            .write(WriteCmd::DeleteKv(KV_CONNECTION.to_owned()))
            .await?;
        self.store
            .write(WriteCmd::DeleteKv(KV_CHECK.to_owned()))
            .await?;
        {
            let mut state = self.proxy.lock();
            state.stored = None;
            state.cache = None;
            state.revision += 1;
        }
        if had {
            tracing::info!("account proxy removed");
            self.endpoint_catalog_changed();
        }
        Ok(())
    }

    /// `GET <url>/v1/models` straight from the daemon (no route), with the
    /// key `key` names as the bearer. Exactly one request, never retried.
    async fn check_proxy(&self, conn: &Connection) -> ProxyCheck {
        let started = Instant::now();
        let host = host_of(&conn.url);
        let url = conn
            .resolved
            .as_deref()
            .map_or(conn.url.as_str(), Address::url);
        let bearer = match &conn.key {
            None => None,
            Some(reference) => {
                let read = match SecretSource::parse(reference) {
                    Ok(_) => self.secrets.resolve(reference).await,
                    Err(e) => Err(e),
                };
                match read {
                    Ok(secret) => Some(secret),
                    Err(e) => {
                        return finish(
                            Outcome::failed(ProxyFailure::Credentials, e.to_string()),
                            started,
                        );
                    }
                }
            }
        };
        let answered = probe_get(
            &self.gateway_config,
            &format!("{url}/v1/models"),
            bearer.as_ref(),
            self.proxy_timeout,
            MAX_PROBE_BYTES,
        )
        .await;
        let outcome = match answered {
            Ok(answer) => classify(
                answer.status,
                version_of(answer.headers.get("x-cpa-version")),
                &answer.body,
                host,
            ),
            Err(e) => probe_failure(&e, host, self.proxy_timeout),
        };
        let mut check = finish(outcome, started);
        if let Some(address) = &conn.resolved {
            check.models.retain(|model| {
                address.allows(&model.id)
                    && model
                        .owned_by
                        .as_deref()
                        .is_none_or(|owner| address.allows(owner))
            });
            check.version = check.version.filter(|version| address.allows(version));
            check.message = check.message.filter(|message| address.allows(message));
        }
        tracing::info!(
            host,
            ok = check.ok,
            failure = ?check.failure,
            status = ?check.status,
            models = check.models.len(),
            "account proxy checked"
        );
        check
    }
}

fn finish(outcome: Outcome, started: Instant) -> ProxyCheck {
    ProxyCheck {
        ok: outcome.failure.is_none(),
        failure: outcome.failure,
        status: outcome.status,
        version: outcome.version,
        models: outcome.models,
        checked_at: Timestamp::now(),
        elapsed_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        message: outcome.message,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn proxy_select_values_filter_deduplicate_and_cap_in_order() {
        let home = crate::test_tempdir::tempdir().unwrap();
        let kernel = crate::Kernel::open(
            crate::Paths::new(home.path()),
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
        )
        .await
        .unwrap();
        let endpoints = &kernel.deps.endpoints;
        let conn = stored_connection("http://127.0.0.1:1".into(), None, None);
        let body = br#"{"data":[{"id":"gpt","owned_by":"openai"},
            {"id":"a","owned_by":"Anthropic"},{"id":"local","owned_by":"custom"}]}"#;
        let check = finish(classify(200, None, body, "test"), Instant::now());
        let (mut cache, _) = CachedCheck::refreshed(&conn, check, None);
        cache.models.push(cache.models[1].clone());
        cache.models.extend((0..1025).map(|index| ProxyModel {
            id: format!("extra-{index}").into(),
            owned_by: None,
        }));
        endpoints.proxy.lock().cache = Some(cache);
        endpoints.proxy.lock().stored = Some(conn);
        let values = |name| {
            endpoints
                .proxy_select_values(config_profile_id(name), None)
                .unwrap()
        };
        let claude = values("cpa-claude");
        assert_eq!(claude.len(), 1024);
        assert_eq!(claude[0].id, "a");
        assert_eq!(claude[1].id, "local");
        assert_eq!(claude[1023].id, "extra-1021");
        for name in ["cpa-chat", "cpa-codex"] {
            let choices = values(name);
            assert_eq!(choices[0].id, "gpt");
            assert_eq!(choices[1].id, "local");
        }
        kernel.shutdown().await;
    }

    #[test]
    fn private_proxy_tls_diagnostics() {
        for text in [
            "https://Private.Example:8443/r/mock",
            "PRIVATE.example:8443",
            "private.example",
            "[::1]:443",
            "::1",
        ] {
            let error = ProbeError::Tls(format!("certificate mismatch: {text}"));
            let message = |host| probe_failure(&error, host, Duration::ZERO).message.unwrap();
            assert!(!message("env:PROXY_URL").contains(text));
            assert!(message("plain.example").contains(text));
            assert!(message("env:443").contains(text));
        }
    }

    #[test]
    fn urls_are_normalized_like_canopy() {
        let ok = |raw: &str| normalize_url(raw).unwrap();
        assert_eq!(ok("proxy.example.com"), "https://proxy.example.com");
        assert_eq!(
            ok(" https://proxy.example.com/ "),
            "https://proxy.example.com"
        );
        assert_eq!(ok("http://127.0.0.1:8317/v1"), "http://127.0.0.1:8317");
        assert_eq!(ok("http://127.0.0.1:8317/v1/"), "http://127.0.0.1:8317");
        assert_eq!(ok("https://h/v8/management"), "https://h");
        assert_eq!(ok("https://h/v0/management/"), "https://h");
        assert_eq!(ok("https://h/cpa"), "https://h/cpa");
        assert_eq!(ok("https://h/cpa/v1"), "https://h/cpa");
        assert_eq!(ok("HTTPS://h"), "https://h");
        for bad in [
            "",
            "ftp://h",
            "https://user:pw@h",
            "https://h/?a=1",
            "https://h/#x",
            "https:///x",
            "https://h/cpa;tenant=a",
            "https://h/a/../b",
            "https://h/%2e%2e",
            "https://h/a\\b",
            "https://h//x",
        ] {
            let err = normalize_url(bad).unwrap_err();
            assert!(!err.contains("pw"), "{err}");
        }
    }

    #[test]
    fn model_lists_are_read_and_deduplicated() {
        let body = br#"{"object":"list","data":[{"id":"a","owned_by":"anthropic"},{"id":"a"},{"id":"b"},{"x":1},7]}"#;
        let models = model_list(body).unwrap();
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].owned_by.as_deref(), Some("anthropic"));
        assert_eq!(models[1].owned_by, None);
        assert!(model_list(b"<html>").is_none());
        assert!(model_list(br#"{"models":[]}"#).is_none());
        assert_eq!(model_list(br#"{"data":[]}"#), Some(Vec::new()));
        let hostile =
            br#"{"data":[{"id":"x\u001b]52;c;aGk=\u0007"},{"id":"ok","owned_by":"a\nb"}]}"#;
        let models = model_list(hostile).unwrap();
        assert_eq!(models.len(), 1, "the id with escapes is dropped");
        assert_eq!(
            (models[0].id.as_str(), models[0].owned_by.as_deref()),
            ("ok", None)
        );
    }

    #[test]
    fn answers_are_classified() {
        let kind = |status, version: Option<&str>, body: &str| {
            classify(status, version.map(str::to_owned), body.as_bytes(), "h").failure
        };
        assert_eq!(kind(200, None, r#"{"data":[{"id":"m"}]}"#), None);
        assert_eq!(
            kind(401, Some("8"), r#"{"error":"Invalid API key"}"#),
            Some(ProxyFailure::Unauthorized)
        );
        assert_eq!(
            kind(
                403,
                None,
                "IP banned due to too many failed attempts. Try again in 30m0s"
            ),
            Some(ProxyFailure::Blocked)
        );
        assert_eq!(
            kind(403, None, "forbidden"),
            Some(ProxyFailure::Unauthorized)
        );
        assert_eq!(kind(500, None, ""), Some(ProxyFailure::ServerError));
        assert_eq!(kind(404, None, "not found"), Some(ProxyFailure::NotProxy));
        assert_eq!(
            kind(200, None, "<html>hi</html>"),
            Some(ProxyFailure::NotProxy)
        );
        assert_eq!(kind(302, None, ""), Some(ProxyFailure::NotProxy));
        assert_eq!(kind(404, Some("8.0.27"), ""), Some(ProxyFailure::Other));
        // A message never quotes the body.
        let out = classify(403, None, b"banned secret-body", "h");
        assert!(!out.message.unwrap().contains("secret-body"));
    }

    #[test]
    fn derived_profiles_have_stable_ids_and_the_right_bases() {
        let all = Provides {
            claude: true,
            codex: true,
            chat: true,
            gemini: false,
        };
        let profiles = connection_profiles("cpa", "http://127.0.0.1:8317/", None, true, all);
        let names: Vec<_> = profiles.iter().map(|(p, _)| p.name.as_str()).collect();
        assert_eq!(names, ["cpa-claude", "cpa-codex", "cpa-chat"]);
        assert_eq!(profiles[0].0.base_url, "http://127.0.0.1:8317");
        assert_eq!(profiles[1].0.base_url, "http://127.0.0.1:8317/v1");
        assert_eq!(profiles[2].0.api, EndpointApi::OpenAiChat);
        assert!(super::super::is_provider_turn_path(
            "/chat/completions",
            profiles[2].0.api
        ));
        assert_eq!(profiles[0].0.id, config_profile_id("cpa-claude"));
    }
}
