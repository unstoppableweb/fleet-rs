//! Endpoint profiles and gateway routing.
//!
//! An [`EndpointProfile`] names a model API base URL (the CLI auth proxy
//! "`CLIProxyAPI`", a corporate gateway, a self-hosted endpoint) plus how to
//! authenticate to it. This service owns
//!
//! - the **registry**: profiles stored through `put_endpoint` (SQLite table
//!   `endpoint_profiles`) and profiles declared in `config.toml`
//!   (`[[endpoints]]`);
//! - **secret resolution** ([`crate::secrets`]);
//! - the daemon's one loopback [`Gateway`], bound lazily on first use, and the
//!   per-session **routes** registered on it.
//!
//! # Config versus store
//!
//! `config.toml` is the owner's declarative source of truth, the API is for
//! interactive changes. Config profiles are loaded at startup into memory
//! (never copied into the database), get a stable id derived from their name,
//! and are **read-only through the API**. `put_endpoint` refuses a name a
//! config profile uses, so a clash can only arise when `config.toml` gains a
//! profile whose name a stored one already has. Then **the config profile
//! wins by name** and the stored one is listed as `shadowed`: it still
//! resolves by id (sessions that recorded it keep working) but no longer by
//! name, and a warning is logged at startup.
//! A config entry skipped for a reserved environment name still shadows its
//! routes. Those routes cannot be selected until the configuration is fixed.
//!
//! # The account proxy (the primary use case)
//!
//! Canopy's "account proxy" is a `CLIProxyAPI` (CPA) server that pools the
//! user's provider accounts behind Claude, `OpenAI` and Gemini APIs.
//! A connection is a base URL plus an optional client key given as a secret
//! reference. There is one, from either of two places
//! ([`account_proxy`] has the details):
//!
//! - **stored** through `set_account_proxy` (`fleet proxy set`, the GUI): kept
//!   in the `kv` table (URL and key *reference* only), named `cpa`, checked
//!   before it is saved, and the default route of new Claude and Codex
//!   sessions unless `config.toml` names an `endpoint`/`account_proxy` for
//!   the harness; its profiles appear and disappear at runtime;
//! - **`[[account_proxy]]`** in `config.toml`: read-only through the API
//!   (`set`/`remove_account_proxy` are refused) and it wins: a stored
//!   connection is ignored while one exists. `[claude] account_proxy =
//!   "<name>"` / `[codex] account_proxy = "<name>"` switch a harness onto it.
//!   `[antigravity] account_proxy = "<name>"` opts the ACP preset in and
//!   derives `<name>-gemini` (Gemini, `<url>`).
//!
//! Each connection yields the gateway profiles `<name>-claude` (Anthropic,
//! `<url>`), `<name>-codex` (`OpenAI` Responses, `<url>/v1`) and `<name>-chat`
//! (`OpenAI` chat completions, `<url>/v1`; never a default, for ACP agents),
//! with ids derived from their names, so sessions keep routing across
//! restarts and from config to store. Models are discovered (`GET
//! <url>/v1/models`) only when a client sets or tests the connection, never
//! automatically: a rejected key is never retried.
//! Routes of these profiles mirror Canopy's account-proxy broker
//! (`account-proxy/routing.ts`): header allow-list, accepted queries, replay
//! of the request on 5xx/connection refusal before the proxy answers, the
//! client key injected per request, **session affinity** (`X-Session-ID` =
//! a hash of the fleet session id, `X-Parent-Session-ID` for delegates, the
//! harness's own session headers held back; every gateway profile, not just
//! the account proxy, sends the hashed ids, never fleet's raw ones) and
//! **attribution** (`X-CPA-TRACE-ID` → which account served each response,
//! kept per session in a bounded O(1) LRU, durable history
//! when a turn moves to another account, a warning once per connection for a
//! proxy older than v8 and one for a rejected client key).
//!
//! # Routing modes
//!
//! `via: Direct` hands the harness the real base URL and the resolved
//! credential (the credential lands in the harness process environment).
//! `via: Gateway` (the default) registers a route on the loopback gateway for
//! the session: the harness gets `http://127.0.0.1:<port>/r/<token>` and the
//! token as its bearer, the gateway injects the real credential per request
//! (re-resolved, so rotation needs no respawn), adds affinity headers
//! (`X-Session-ID`, `X-Parent-Session-ID`, hashed) and records the attribution header
//! `X-CPA-TRACE-ID`. The route lives exactly as long as the session's harness
//! (see [`RouteGuard`]).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use compact_str::CompactString;
use fleet_core::capabilities::SelectOptionInfo;
use fleet_core::endpoint::{
    EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia, SecretRef,
};
use fleet_core::event::{Notice, Severity};
use fleet_core::model::{HarnessKind, HarnessRef, UsageLimitKind};
use fleet_core::{EndpointId, SessionId, TurnId};
use fleet_gateway::{
    Credential, CredentialSource, Gateway, GatewayConfig, HeaderName, HeaderValue, RequestTiming,
    RouteHandle, RouteSpec,
};
use fleet_harness::HarnessDriver;
use fleet_harness::endpoint::{
    GatewayEnvNames, ResolvedAuth, ResolvedEndpoint, Secret, is_reserved_codex_env_name,
    opaque_session_id,
};
#[cfg(windows)]
use fleet_harness::endpoint::{is_codex_home_env_name, is_essential_windows_env_name};
use fleet_harness::spi::SelectTemplateSource;
use fleet_protocol::routing::{
    EndpointInfo, EndpointSource, EndpointTest, RouteAccount, RouteAttribution, SessionRoute,
    TestFailure,
};
use fleet_store::page::Page;
use fleet_store::{Store, StoreError, WriteCmd, endpoint_profiles};
use parking_lot::{Mutex, RwLock};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::sync::{OnceCell, mpsc};

use crate::catalog_events::CatalogEvents;
use crate::scheduled::{Clock, SystemClock};

use crate::error::{ServiceError, ServiceResult};
use crate::secrets::{Health, SecretSource, SecretStore, Transition};

pub mod account_proxy;
mod labels;
mod lru;
pub mod quota;
mod rate_limit;
mod rejected_keys;

/// What a header value shows as in listings (see [`EndpointService::list`]).
pub const REDACTED_HEADER: &str = "<redacted>";

/// `profile` with every static header value hidden: header values are free
/// text and operators put tokens in them.
fn redacted(mut profile: EndpointProfile) -> EndpointProfile {
    for value in profile.headers.values_mut() {
        REDACTED_HEADER.clone_into(value);
    }
    profile
}

/// Upstream response header whose last value is recorded per route.
pub const ATTRIBUTION_HEADER: &str = "x-cpa-trace-id";

/// How long `test_endpoint` waits for an answer.
const TEST_TIMEOUT: Duration = Duration::from_secs(20);

/// How long `test_endpoint` keeps reading the body once the head is in; what
/// has arrived by then is used (the status never depends on the body).
const PROBE_BODY_TIMEOUT: Duration = Duration::from_secs(5);

/// Most bytes (head and body) `test_endpoint` reads from one answer.
const MAX_PROBE_BYTES: usize = 256 * 1024;

/// Most model ids `test_endpoint` reports (the count is reported in full).
const MAX_TEST_MODELS: usize = 64;
/// Probe routes have no observer or entry in the route table.
const NO_ROUTE_SEQUENCE: u64 = 0;

fn is_provider_turn_path(path: &str, api: EndpointApi) -> bool {
    match api {
        EndpointApi::Anthropic => path == "/v1/messages",
        EndpointApi::OpenAiResponses => path == "/responses",
        EndpointApi::OpenAiChat => path == "/chat/completions",
        EndpointApi::Gemini => api.is_gemini_generation(path),
        EndpointApi::Unknown => false,
    }
}

/// One `[[endpoints]]` entry of `config.toml`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndpointConfig {
    /// Unique name.
    pub name: CompactString,
    /// Wire API.
    pub api: EndpointApi,
    /// Base URL.
    pub base_url: String,
    /// Credential (default: none).
    #[serde(default)]
    pub auth: EndpointAuth,
    /// Static extra headers.
    #[serde(default)]
    pub headers: BTreeMap<CompactString, String>,
    /// Model alias remapping.
    #[serde(default)]
    pub model_map: BTreeMap<CompactString, CompactString>,
    /// Compatibility switches.
    #[serde(default)]
    pub compat: EndpointCompat,
    /// Direct or via the gateway (default: gateway).
    #[serde(default)]
    pub via: EndpointVia,
}

impl EndpointConfig {
    fn into_profile(self) -> EndpointProfile {
        EndpointProfile {
            id: config_profile_id(&self.name),
            name: self.name,
            api: self.api,
            base_url: self.base_url,
            auth: self.auth,
            headers: self.headers,
            model_map: self.model_map,
            compat: self.compat,
            via: self.via,
        }
    }
}

/// Which profile (by name) a harness family uses when a session names none
/// (`[claude] endpoint = "…"`, `[codex] endpoint = "…"`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EndpointDefaults {
    /// Default for Claude Code sessions.
    pub claude: Option<CompactString>,
    /// Default for Codex sessions.
    pub codex: Option<CompactString>,
}

/// One `[[account_proxy]]` entry of `config.toml`: a `CLIProxyAPI` connection.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountProxyConfig {
    /// Connection name (letters, digits, `.`, `_`, `-`).
    pub name: CompactString,
    /// Base URL of the proxy or `env:NAME` in the daemon environment.
    pub url: String,
    /// The client key the proxy expects as `Authorization: Bearer`; omit for
    /// a proxy without client keys (an open server).
    #[serde(default)]
    pub client_key: Option<SecretRef>,
    /// Management key for the read-only credential inventory (local GUI labels).
    #[serde(default)]
    pub management_key: Option<SecretRef>,
    /// Send `X-Session-ID` / `X-Parent-Session-ID` so the proxy keeps a chat
    /// (and its delegates) on one account. Default on.
    #[serde(default = "yes")]
    pub keep_chat_on_one_account: bool,
    /// Provide the `<name>-claude` profile. Default on.
    #[serde(default = "yes")]
    pub claude: bool,
    /// Provide the `<name>-codex` profile. Default on.
    #[serde(default = "yes")]
    pub codex: bool,
}

impl AccountProxyConfig {
    fn keys(&self) -> impl Iterator<Item = &SecretRef> {
        self.client_key.iter().chain(&self.management_key)
    }
}

const fn yes() -> bool {
    true
}

/// Everything the daemon takes from `config.toml` about routing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RoutingConfig {
    /// `[[endpoints]]`.
    pub endpoints: Vec<EndpointConfig>,
    /// `[[account_proxy]]`.
    pub account_proxies: Vec<AccountProxyConfig>,
    /// Per-harness default profile names (`[claude] endpoint`, ...).
    pub defaults: EndpointDefaults,
    /// `[claude] account_proxy`: route Claude sessions through this
    /// connection by default.
    pub claude_account_proxy: Option<CompactString>,
    /// `[codex] account_proxy`: route Codex sessions through this connection
    /// by default.
    pub codex_account_proxy: Option<CompactString>,
    /// `[antigravity] account_proxy`: opt the Antigravity ACP preset into Gemini routing.
    pub antigravity_account_proxy: Option<CompactString>,
    /// `[antigravity] quota_account_proxy`: read the `agy` account's quota
    /// through this connection's management API (`endpoints::quota`). Off
    /// when unset.
    pub antigravity_quota_proxy: Option<CompactString>,
    /// `[claude] quota_account_proxy`: read the quota of the accounts that
    /// serve Claude sessions routed through this connection. Off when unset.
    pub claude_quota_proxy: Option<CompactString>,
    /// `[codex] quota_account_proxy`: as `claude_quota_proxy`, for Codex.
    pub codex_quota_proxy: Option<CompactString>,
    /// `[antigravity] quota_account`: the `auth_index` of the proxy
    /// credential that is the Google account `agy` signs in with. Needed
    /// with `antigravity_quota_proxy`.
    pub antigravity_quota_account: Option<CompactString>,
    /// Sessions whose serving accounts the account-proxy tracker remembers
    /// (an O(1) LRU; default [`DEFAULT_TRACKED_SESSIONS`]). Keep it at or
    /// above `max_live_sessions`: a live session pushed out loses its switch
    /// notices.
    pub tracked_sessions: Option<usize>,
    /// Gateway-wide budget, in bytes, for request bodies held in memory for
    /// replay (default 256 MiB); see `GatewayConfig::max_buffered_bytes`.
    pub max_buffered_bytes: Option<usize>,
    /// Per-request replay/rewrite buffer limit (default 8 MiB).
    pub max_request_bytes: Option<usize>,
    /// How long the gateway waits for a buffered request body (default 60 s);
    /// see `GatewayConfig::request_body_timeout`.
    pub request_body_timeout: Option<Duration>,
    /// How long an account-proxy check waits for the proxy (default
    /// [`account_proxy::DEFAULT_CHECK_TIMEOUT`]). Not in `config.toml`; tests
    /// shorten it.
    pub proxy_check_timeout: Option<Duration>,
}

/// The stable id of the config profile called `name`.
#[must_use]
pub fn config_profile_id(name: &str) -> EndpointId {
    let digest = Sha256::digest([b"fleet-endpoint-config:".as_slice(), name.as_bytes()].concat());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    // A well-formed (version 8, RFC 4122 variant) custom UUID.
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    EndpointId::from_uuid(uuid::Uuid::from_bytes(bytes))
}

/// A profile checked and its credential proven resolvable, ready to be
/// activated for one session.
pub struct Prepared {
    profile: EndpointProfile,
    address: Option<Arc<account_proxy::Address>>,
    required: Option<EndpointApi>,
    pub(crate) catalog: tokio_util::sync::CancellationToken,
    /// The profile with real values (credential resolved in direct mode).
    base: ResolvedEndpoint,
}

impl std::fmt::Debug for Prepared {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Prepared")
            .field("endpoint", &self.profile.id)
            .finish_non_exhaustive()
    }
}

fn profile_route_digest(profile: &EndpointProfile) -> u64 {
    use std::hash::{DefaultHasher, Hash as _, Hasher as _};
    let mut hasher = DefaultHasher::new();
    (profile.api, profile.via, &profile.base_url).hash(&mut hasher);
    hasher.finish()
}

impl Prepared {
    /// The profile id (recorded on the session).
    #[must_use]
    pub fn id(&self) -> EndpointId {
        self.profile.id
    }

    pub(crate) fn route_digest(&self) -> u64 {
        profile_route_digest(&self.profile)
    }

    pub(crate) fn gateway_credential_env(&self) -> Option<&str> {
        gateway_credential_env(&self.profile)
    }

    /// The profile's model renaming (requested model -> upstream id).
    #[must_use]
    pub fn model_map(&self) -> &BTreeMap<CompactString, CompactString> {
        &self.profile.model_map
    }
}

#[cfg(feature = "test-support")]
static BEFORE_PROXY_REGISTER: std::sync::LazyLock<crate::sessions::TestPause> =
    std::sync::LazyLock::new(crate::sessions::TestPause::default);

#[cfg(feature = "test-support")]
pub fn pause_before_proxy_register(
    session: SessionId,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    BEFORE_PROXY_REGISTER.arm(session)
}

fn gateway_credential_env(profile: &EndpointProfile) -> Option<&str> {
    if profile.via == EndpointVia::Gateway {
        credential_env(&profile.auth)
    } else {
        None
    }
}

fn credential_env(auth: &EndpointAuth) -> Option<&str> {
    match auth {
        EndpointAuth::None => None,
        EndpointAuth::Bearer { secret } | EndpointAuth::ApiKey { secret } => {
            secret.0.strip_prefix("env:")
        }
    }
}

/// Read the startup environment policy under the daemon instance lock.
/// The second result indicates if the stored policy was read.
///
/// # Errors
/// Returns an error if the database path is unsafe or the schema is too new.
pub async fn startup_env_names(
    db: std::path::PathBuf,
    routing: &RoutingConfig,
) -> ServiceResult<(BTreeSet<String>, bool)> {
    let mut names: BTreeSet<_> = routing
        .endpoints
        .iter()
        .filter(|profile| profile.via == EndpointVia::Gateway)
        .filter_map(|profile| credential_env(&profile.auth))
        .chain(
            routing
                .account_proxies
                .iter()
                .flat_map(AccountProxyConfig::keys)
                .filter_map(|key| key.0.strip_prefix("env:")),
        )
        .chain(
            routing
                .account_proxies
                .iter()
                .filter_map(|proxy| proxy.url.strip_prefix("env:")),
        )
        .map(str::to_owned)
        .collect();
    let stored = tokio::task::spawn_blocking(move || -> fleet_store::Result<_> {
        let Some(conn) = Store::open_read_only(db)? else {
            return Ok(None);
        };
        let mut names = BTreeSet::new();
        let mut page = Page {
            after: None,
            limit: fleet_store::page::MAX_PAGE_LIMIT,
        };
        loop {
            let profiles = endpoint_profiles::list(&conn, &page)?;
            names.extend(
                profiles
                    .rows
                    .iter()
                    .filter_map(gateway_credential_env)
                    .map(str::to_owned),
            );
            page.after = profiles.next;
            if page.after.is_none() {
                break;
            }
        }
        names.extend(account_proxy::stored_env_names(&conn)?);
        Ok(Some(names))
    })
    .await;
    match stored {
        Ok(Ok(Some(stored))) => {
            names.extend(stored);
            return Ok((names, true));
        }
        Ok(Err(StoreError::SchemaTooNew { .. })) => {
            return Err(ServiceError::unavailable("The store schema is too new"));
        }
        Ok(Err(StoreError::Io(error))) if error.kind() == std::io::ErrorKind::InvalidInput => {
            return Err(ServiceError::unavailable("The store path is unsafe"));
        }
        Ok(Ok(None)) => tracing::warn!("The store is missing. Ferric probes use limited settings."),
        Ok(Err(StoreError::SchemaTooOld)) => {
            tracing::warn!("The store schema is older. Ferric probes use limited settings.");
        }
        _ => tracing::warn!("The store is unreadable. Ferric probes use limited settings."),
    }
    Ok((names, false))
}

fn validate_gateway_env_name(name: Option<&str>) -> ServiceResult<()> {
    if let Some(name) = name
        && is_reserved_codex_env_name(name)
    {
        return Err(ServiceError::invalid(format!(
            "{name} is reserved for Codex processes"
        )));
    }
    Ok(())
}

#[cfg(windows)]
#[derive(Debug, Clone, Copy)]
enum RejectedSource {
    Endpoint(EndpointApi),
    ConfigProxy(account_proxy::Provides),
    StoredProxy,
}

#[derive(Default)]
struct StartupGatewayEnvNames {
    shared: BTreeSet<String>,
    #[cfg(windows)]
    codex_reserved: BTreeSet<String>,
}

impl StartupGatewayEnvNames {
    fn insert_shared(&mut self, name: String) {
        self.shared.insert(name);
    }

    fn extend_shared(&mut self, names: impl IntoIterator<Item = String>) {
        self.shared.extend(names);
    }

    #[cfg(windows)]
    fn record_rejected(&mut self, source: RejectedSource, name: Option<&str>) {
        record_rejected_env_name(&mut self.shared, &mut self.codex_reserved, source, name);
    }
}

/// Environment removal sets owned by [`EndpointService`].
///
/// Valid non-reserved gateway and account-proxy credential names, plus
/// ordinary rejected startup credential names on Windows, are stored in
/// `shared` and apply to every driver. On Windows, rejected `CODEX_HOME`
/// references from Codex-compatible startup entries are recorded in `codex`
/// only. Essential OS, runtime, and Fleet-owned variables are never recorded.
struct DriverGatewayEnvNames {
    shared: GatewayEnvNames,
    #[cfg(windows)]
    codex: GatewayEnvNames,
}

impl DriverGatewayEnvNames {
    fn from_startup(startup: StartupGatewayEnvNames) -> Self {
        #[cfg(windows)]
        let codex = {
            let mut merged = startup.shared.clone();
            merged.extend(startup.codex_reserved);
            Arc::new(RwLock::new(merged))
        };
        Self {
            shared: Arc::new(RwLock::new(startup.shared)),
            #[cfg(windows)]
            codex,
        }
    }

    fn for_driver(&self, kind: HarnessKind) -> GatewayEnvNames {
        #[cfg(windows)]
        if kind == HarnessKind::Codex {
            return Arc::clone(&self.codex);
        }
        #[cfg(not(windows))]
        let _ = kind;
        Arc::clone(&self.shared)
    }

    #[cfg(test)]
    fn shared(&self) -> GatewayEnvNames {
        Arc::clone(&self.shared)
    }

    #[cfg(windows)]
    fn with_both_write(&self, update: impl FnOnce(&mut BTreeSet<String>, &mut BTreeSet<String>)) {
        let mut shared = self.shared.write();
        let mut codex = self.codex.write();
        update(&mut shared, &mut codex);
        drop(codex);
        drop(shared);
    }

    fn insert_shared(&self, name: &str) {
        #[cfg(windows)]
        self.with_both_write(|shared, codex| {
            shared.insert(name.to_owned());
            codex.insert(name.to_owned());
        });
        #[cfg(not(windows))]
        self.shared.write().insert(name.to_owned());
    }

    #[cfg(not(windows))]
    fn extend_shared(&self, names: &[String]) {
        if !names.is_empty() {
            self.shared.write().extend(names.iter().cloned());
        }
    }

    #[cfg(windows)]
    fn extend_audit(
        &self,
        valid: &[String],
        rejected_shared: BTreeSet<String>,
        rejected_codex: BTreeSet<String>,
    ) {
        if valid.is_empty() && rejected_shared.is_empty() && rejected_codex.is_empty() {
            return;
        }
        self.with_both_write(|shared, codex| {
            shared.extend(valid.iter().cloned());
            shared.extend(rejected_shared.iter().cloned());
            codex.extend(valid.iter().cloned());
            codex.extend(rejected_shared);
            codex.extend(rejected_codex);
        });
    }
}

#[cfg(windows)]
fn is_valid_rejected_env_name(name: &str) -> bool {
    !name.is_empty()
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !name.starts_with(|c: char| c.is_ascii_digit())
}

#[cfg(windows)]
fn record_rejected_env_name(
    shared: &mut BTreeSet<String>,
    codex_reserved: &mut BTreeSet<String>,
    source: RejectedSource,
    name: Option<&str>,
) {
    let Some(name) = name else {
        return;
    };
    if !is_valid_rejected_env_name(name) || is_essential_windows_env_name(name) {
        return;
    }
    if is_codex_home_env_name(name) {
        let codex_compatible = match source {
            RejectedSource::Endpoint(
                EndpointApi::OpenAiResponses | EndpointApi::OpenAiChat | EndpointApi::Unknown,
            )
            | RejectedSource::StoredProxy => true,
            RejectedSource::ConfigProxy(provides) => provides.codex || provides.chat,
            RejectedSource::Endpoint(EndpointApi::Anthropic | EndpointApi::Gemini) => false,
        };
        if codex_compatible {
            codex_reserved.insert(name.to_owned());
        }
        return;
    }
    shared.insert(name.to_owned());
}

/// An endpoint ready for a driver.
#[derive(Debug)]
pub struct Activated {
    /// What the harness is configured with (the route for gateway profiles).
    pub endpoint: ResolvedEndpoint,
    /// Keeps the session's route alive; `None` for direct profiles.
    pub route: Option<RouteGuard>,
    /// Notices the route raises about the session (account switches, a
    /// rejected key); the caller forwards them to the session's event stream.
    /// Bounded; the stream ends when the route is gone. Account-proxy
    /// routes only.
    pub notices: Option<mpsc::Receiver<RouteEvent>>,
}

/// Capacity of a route's notice queue. Notices are rare (an account switch, a
/// rejected key). Account observations wait briefly for capacity, then count
/// overload drops; credential-health warnings remain best effort.
const NOTICE_QUEUE: usize = 16;
const MAX_GEMINI_LIMIT_MODELS: usize = 32;
const MAX_GEMINI_LIMIT_MODEL_BYTES: usize = 128;

struct RouteEntry {
    account_proxy: bool,
    seq: u64,
    /// Send time of the newest non-Gemini turn-path success on this route.
    latest_success_at: Option<Instant>,
    gemini_limits: Option<Box<GeminiLimits>>,
    endpoint: EndpointId,
    name: CompactString,
    handle: RouteHandle,
}

#[derive(Default)]
struct GeminiLimits {
    by_model: HashMap<CompactString, ModelLimit>,
    cache_turn_started_at: Option<Instant>,
    turn: Option<GeminiTurnLimit>,
}

struct GeminiTurnLimit {
    id: TurnId,
    model: CompactString,
    started_at: Instant,
    latest_success_at: Option<Instant>,
    latest_unrecovered_429: Option<(Instant, rate_limit::Parsed)>,
}

impl GeminiTurnLimit {
    fn matches(&self, model: &str, admitted_at: Instant) -> bool {
        self.model == model && admitted_at >= self.started_at
    }
}

impl GeminiLimits {
    fn admits(&self, admitted_at: Instant) -> bool {
        self.cache_turn_started_at
            .is_none_or(|started| admitted_at >= started)
    }

    fn latest_evidence(&self, turn_started: Instant) -> Option<&rate_limit::Captured> {
        self.by_model
            .values()
            .map(|limit| &limit.evidence)
            .filter_map(|evidence| Some((evidence.latest_sent_at_since(turn_started)?, evidence)))
            .max_by_key(|(sent_at, _)| *sent_at)
            .map(|(_, evidence)| evidence)
    }

    fn for_model(&mut self, model: &str) -> Option<&mut ModelLimit> {
        if model.len() > MAX_GEMINI_LIMIT_MODEL_BYTES {
            return None;
        }
        let models = &mut self.by_model;
        if models.len() >= MAX_GEMINI_LIMIT_MODELS && !models.contains_key(model) {
            return None;
        }
        Some(models.entry(CompactString::new(model)).or_default())
    }
}

#[derive(Default)]
struct ModelLimit {
    latest_success_at: Option<Instant>,
    evidence: rate_limit::Captured,
}

struct RouteTable {
    routes: Mutex<HashMap<SessionId, RouteEntry>>,
    /// Bounded merged turn-path 429 evidence for each active session route.
    limit_captures: Mutex<HashMap<SessionId, CapturedLimit>>,
    seq: AtomicU64,
    registered: AtomicU64,
    /// Accounts that served each session; retired when its route is dropped.
    tracker: Arc<Tracker>,
}

#[derive(Debug)]
struct CapturedLimit {
    seq: u64,
    evidence: rate_limit::Captured,
}

impl RouteTable {
    fn new(tracked_sessions: usize) -> Self {
        Self {
            routes: Mutex::new(HashMap::new()),
            limit_captures: Mutex::new(HashMap::new()),
            seq: AtomicU64::new(0),
            registered: AtomicU64::new(0),
            tracker: Arc::new(Tracker::with_capacity(tracked_sessions)),
        }
    }

    /// Notes one answer of `session`'s route registration `seq` in the
    /// tracker ([`Tracker::record`] and, for a turn request with its status
    /// and send time, [`Tracker::turn_response`]). Only for the active
    /// route, checked before the tracker is touched: a retired route's late
    /// answer must not re-create an evicted record.
    fn observe(
        &self,
        session: SessionId,
        connection: &str,
        seq: u64,
        trace: Option<&str>,
        version: Option<&str>,
        turn: Option<(u16, Instant)>,
    ) -> Vec<Observed> {
        if self
            .routes
            .lock()
            .get(&session)
            .is_none_or(|route| route.seq != seq)
        {
            return Vec::new();
        }
        let moves_chat = turn.is_some_and(|(status, _)| (200..300).contains(&status));
        let out = self
            .tracker
            .record(session, connection, seq, trace, version, moves_chat);
        if let Some((status, started)) = turn {
            self.tracker
                .turn_response(session, connection, seq, trace, status, started);
        }
        out
    }

    fn capture_limit(
        &self,
        session: SessionId,
        seq: u64,
        timing: RequestTiming,
        evidence: rate_limit::Parsed,
        model: Option<&str>,
    ) -> bool {
        let mut routes = self.routes.lock();
        let Some(route) = routes.get_mut(&session).filter(|route| route.seq == seq) else {
            return false;
        };
        let sent_at = timing.sent_at;
        if let Some(model) = model {
            let Some(limits) = route
                .gemini_limits
                .as_mut()
                .filter(|limits| limits.admits(timing.admitted_at))
            else {
                return false;
            };
            let mut newest = false;
            if let Some(turn) = &mut limits.turn
                && turn.matches(model, timing.admitted_at)
                && turn.latest_success_at.is_none_or(|at| sent_at > at)
                && turn
                    .latest_unrecovered_429
                    .as_ref()
                    .is_none_or(|(at, _)| sent_at >= *at)
            {
                turn.latest_unrecovered_429 = Some((sent_at, evidence.clone()));
                newest = true;
            }
            if let Some(limit) = limits
                .for_model(model)
                .filter(|limit| limit.latest_success_at.is_none_or(|at| sent_at > at))
            {
                limit.evidence.merge(timing, evidence);
                return true;
            }
            return newest;
        }
        if route
            .latest_success_at
            .is_some_and(|success_at| sent_at <= success_at)
        {
            return false;
        }
        let mut captures = self.limit_captures.lock();
        let capture = captures.entry(session).or_insert_with(|| CapturedLimit {
            seq,
            evidence: rate_limit::Captured::default(),
        });
        if capture.seq != seq {
            *capture = CapturedLimit {
                seq,
                evidence: rate_limit::Captured::default(),
            };
        }
        capture.evidence.merge(timing, evidence);
        true
    }

    /// A turn-path success prunes older 429 evidence by upstream send order.
    fn clear_limit(
        &self,
        session: SessionId,
        seq: u64,
        timing: RequestTiming,
        model: Option<&str>,
    ) {
        let mut routes = self.routes.lock();
        let Some(route) = routes.get_mut(&session).filter(|route| route.seq == seq) else {
            return;
        };
        let sent_at = timing.sent_at;
        if let Some(model) = model {
            let Some(limits) = route
                .gemini_limits
                .as_mut()
                .filter(|limits| limits.admits(timing.admitted_at))
            else {
                return;
            };
            if let Some(turn) = &mut limits.turn
                && turn.matches(model, timing.admitted_at)
            {
                turn.latest_success_at = turn.latest_success_at.max(Some(sent_at));
                if turn
                    .latest_unrecovered_429
                    .as_ref()
                    .is_some_and(|(at, _)| *at <= sent_at)
                {
                    turn.latest_unrecovered_429 = None;
                }
            }
            if let Some(limit) = limits.for_model(model) {
                limit.latest_success_at = limit.latest_success_at.max(Some(sent_at));
                limit.evidence.prune_sent_at_or_before(sent_at);
            }
            return;
        }
        route.latest_success_at = route.latest_success_at.max(Some(sent_at));
        let mut captures = self.limit_captures.lock();
        let remove = if let Some(capture) = captures.get_mut(&session) {
            if capture.seq == seq {
                capture.evidence.prune_sent_at_or_before(sent_at);
                capture.evidence.is_empty()
            } else {
                false
            }
        } else {
            false
        };
        if remove {
            captures.remove(&session);
        }
    }
}

/// Owns a session's gateway route: dropping it revokes the route (requests
/// already in flight finish; new ones get 404). Held by the session's
/// admission record, so the route lives exactly as long as the harness.
pub struct RouteGuard {
    table: Arc<RouteTable>,
    session: SessionId,
    seq: u64,
}

impl RouteGuard {
    pub(crate) fn generation(&self) -> u64 {
        self.seq
    }
}

impl Drop for RouteGuard {
    fn drop(&mut self) {
        let ours = {
            let mut routes = self.table.routes.lock();
            // A resumed session registers its next route before the previous
            // guard is necessarily gone: only remove our own entry.
            let ours = routes.get(&self.session).is_some_and(|e| e.seq == self.seq);
            if ours {
                routes.remove(&self.session);
                self.table.limit_captures.lock().remove(&self.session);
            }
            ours
        };
        if ours {
            self.table.tracker.retire(self.session);
        }
    }
}

impl std::fmt::Debug for RouteGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RouteGuard")
            .field("session", &self.session)
            .finish_non_exhaustive()
    }
}

/// Route counters for status reporting.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RouteCounters {
    /// Routes registered since the daemon started.
    pub registered: u64,
    /// Routes live now.
    pub active: u64,
    /// Requests served by live routes.
    pub requests: u64,
}

/// See the [module docs](self).
pub struct EndpointService {
    store: Store,
    secrets: Arc<SecretStore>,
    config: Vec<EndpointProfile>,
    skipped_config: HashMap<EndpointId, CompactString>,
    gateway_env_names: DriverGatewayEnvNames,
    defaults: EndpointDefaults,
    antigravity_default: Option<EndpointId>,
    acp_proxy_defaults: BTreeSet<EndpointId>,
    acp_explicit_apis: HashSet<EndpointApi>,
    gateway: OnceCell<Arc<Gateway>>,
    /// Settings the gateway is bound with (first routed session).
    gateway_config: GatewayConfig,
    table: Arc<RouteTable>,
    clock: Arc<dyn Clock>,
    /// Account-proxy connections by the id of the profile they provide.
    proxies: HashMap<EndpointId, ProxyConnection>,
    /// Where a stored profile's change is announced.
    catalogs: CatalogEvents,
    /// The account-proxy connection (config or stored) and its cached check.
    /// Locked briefly, never across an await.
    proxy: Mutex<account_proxy::ProxyState>,
    /// Serializes stored endpoint writes and account proxy operations.
    proxy_writing: Arc<tokio::sync::Mutex<()>>,
    acp_catalog: Mutex<tokio_util::sync::CancellationToken>,
    /// How long an account-proxy check waits.
    proxy_timeout: Duration,
    #[cfg_attr(
        all(not(any(unix, windows)), not(test)),
        expect(
            dead_code,
            reason = "account labels are only read by the local socket/pipe writer"
        )
    )]
    labels: labels::Labels,
    quotas: quota::Quotas,
    /// What proxies said about management keys (rejected key fingerprints,
    /// ban windows), shared by the account labels and the account quota.
    rejected_keys: rejected_keys::RejectedKeys,
}

/// What a profile that belongs to an account-proxy connection needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProxyConnection {
    name: CompactString,
    keep_chat_on_one_account: bool,
}

impl std::fmt::Debug for EndpointService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EndpointService")
            .field("config_profiles", &self.config.len())
            .field("gateway_bound", &self.gateway.initialized())
            .finish_non_exhaustive()
    }
}

impl EndpointService {
    /// Builds the service and validates the config profiles. Changes to the
    /// stored profiles are announced on `bus`.
    ///
    /// # Errors
    ///
    /// `InvalidRequest` naming the first invalid or duplicate `[[endpoints]]`
    /// entry (a daemon that silently ignored a profile would route sessions
    /// somewhere unintended).
    pub async fn new(
        store: Store,
        secrets: Arc<SecretStore>,
        mut routing: RoutingConfig,
        catalogs: CatalogEvents,
    ) -> ServiceResult<Self> {
        let routing_tracked = routing.tracked_sessions;
        let mut gateway_config = GatewayConfig::default();
        if let Some(bytes) = routing.max_buffered_bytes {
            gateway_config.max_buffered_bytes = bytes;
        }
        if let Some(bytes) = routing.max_request_bytes {
            gateway_config.max_request_bytes = bytes;
        }
        if let Some(timeout) = routing.request_body_timeout {
            gateway_config.request_body_timeout = timeout;
        }
        let mut config: Vec<EndpointProfile> = Vec::with_capacity(routing.endpoints.len());
        let mut skipped_config = HashMap::new();
        let mut startup_env_names = StartupGatewayEnvNames::default();
        for entry in routing.endpoints {
            let profile = entry.into_profile();
            if let Err(error) = validate_gateway_env_name(gateway_credential_env(&profile)) {
                #[cfg(windows)]
                startup_env_names.record_rejected(
                    RejectedSource::Endpoint(profile.api),
                    gateway_credential_env(&profile),
                );
                tracing::warn!(profile = %profile.name, reason = %error.message, "skipping a configured endpoint");
                skipped_config.insert(profile.id, profile.name);
                continue;
            }
            // An older build accepted a `direct` profile with plain http to
            // another machine; it is skipped with a warning, so fleetd still
            // starts. Only when that is its one defect: `validate_profile`
            // checks it last, so this error means every other check passed.
            // Any other invalid profile still stops the start.
            if profile.via == EndpointVia::Direct
                && validate_profile(&profile).is_err_and(|e| e.message == PLAIN_HTTP_OFF_BOX)
            {
                tracing::warn!(
                    "config profile `{}` is skipped: {PLAIN_HTTP_OFF_BOX}",
                    profile.name
                );
                continue;
            }
            config.push(profile);
        }
        let mut proxies = HashMap::new();
        let mut addresses = HashMap::new();
        let mut skipped_proxy_names = BTreeSet::new();
        routing.account_proxies.retain(|conn| {
            let mut reserved = None;
            let chat_name = format!("{}-chat", conn.name);
            let chat_available = !config.iter().any(|profile| profile.name == chat_name)
                && !skipped_config.contains_key(&config_profile_id(&chat_name));
            let skipped_provides = account_proxy::Provides {
                claude: conn.claude || routing.claude_account_proxy.as_ref() == Some(&conn.name),
                codex: conn.codex || routing.codex_account_proxy.as_ref() == Some(&conn.name),
                chat: chat_available,
                gemini: routing.antigravity_account_proxy.as_ref() == Some(&conn.name),
            };
            #[cfg(windows)]
            let proxy_source = RejectedSource::ConfigProxy(account_proxy::Provides {
                claude: conn.claude,
                codex: conn.codex,
                chat: chat_available,
                gemini: skipped_provides.gemini,
            });
            let address = conn.url.starts_with("env:").then(|| SecretRef(conn.url.as_str().into()));
            for key in conn.keys().chain(&address) {
                if let Ok(SecretSource::Env(name)) = SecretSource::parse_stored(key) {
                    match validate_gateway_env_name(Some(&name)) {
                        Ok(()) => { startup_env_names.insert_shared(name); }
                        Err(error) => {
                            #[cfg(windows)]
                            startup_env_names.record_rejected(proxy_source, Some(&name));
                            reserved = Some(error);
                        }
                    }
                }
            }
            if let Some(error) = reserved {
                tracing::warn!(connection = %conn.name, reason = %error.message, "skipping a configured account proxy");
                skipped_proxy_names.insert(conn.name.clone());
                for (enabled, suffix) in [
                    (skipped_provides.claude, "claude"),
                    (skipped_provides.codex, "codex"),
                    (skipped_provides.chat, "chat"),
                    (skipped_provides.gemini, "gemini"),
                ] {
                    if enabled {
                        let name = CompactString::from(format!("{}-{suffix}", conn.name));
                        skipped_config.insert(config_profile_id(&name), name);
                    }
                }
                return false;
            }
            true
        });
        let mut connections: Vec<&CompactString> = Vec::new();
        for conn in &routing.account_proxies {
            skipped_proxy_names.remove(&conn.name);
            if connections.contains(&&conn.name) {
                return Err(ServiceError::invalid(format!(
                    "[[account_proxy]] name `{}` is used twice",
                    conn.name
                )));
            }
            connections.push(&conn.name);
            let resolved = account_proxy::resolve_url(&conn.url, &secrets, |_| {}).await?;
            let url = resolved
                .as_deref()
                .map_or(conn.url.as_str(), account_proxy::Address::url);
            // `<name>-chat` is newer than `[[account_proxy]]`: an existing
            // `[[endpoints]]` profile of that name keeps it.
            let chat_name = format!("{}-chat", conn.name);
            let provides = account_proxy::Provides {
                claude: conn.claude,
                codex: conn.codex,
                chat: !config.iter().any(|p| p.name == chat_name)
                    && !skipped_config.contains_key(&config_profile_id(&chat_name)),
                gemini: routing.antigravity_account_proxy.as_ref() == Some(&conn.name),
            };
            for (profile, connection) in account_proxy::connection_profiles(
                &conn.name,
                url,
                conn.client_key.as_ref(),
                conn.keep_chat_on_one_account,
                provides,
            ) {
                proxies.insert(profile.id, connection);
                config.push(profile);
            }
            if let Some(value) = resolved {
                addresses.insert(conn.name.clone(), value);
            }
            // The client key authenticates the proxy's API, the management key
            // its management calls (a separate failure count and ban): one
            // value for both would mix two different rejections.
            if conn.client_key.is_some() && conn.client_key == conn.management_key {
                return Err(ServiceError::invalid(format!(
                    "[[account_proxy]] `{}`: client_key and management_key must be different keys",
                    conn.name
                )));
            }
            for key in conn.keys() {
                SecretSource::parse_stored(key).map_err(|e| {
                    ServiceError::invalid(format!("[[account_proxy]] `{}`: {e}", conn.name))
                })?;
            }
        }
        for (i, profile) in config.iter().enumerate() {
            validate_profile(profile).map_err(|e| {
                ServiceError::invalid(format!("config profile `{}`: {}", profile.name, e.message))
            })?;
            if config[..i].iter().any(|p| p.name == profile.name) {
                return Err(ServiceError::invalid(format!(
                    "config profile name `{}` is used twice ([[endpoints]] / [[account_proxy]])",
                    profile.name
                )));
            }
        }
        for profile in &mut config {
            if let Some(proxy) = proxies.get(&profile.id)
                && let Some(address) = addresses.get(&proxy.name)
            {
                profile.base_url.clone_from(&address.reference);
            }
        }
        // The connection `get_account_proxy` shows: the one a harness routes
        // through, else the first.
        let summary = routing
            .account_proxies
            .iter()
            .position(|c| {
                [
                    &routing.claude_account_proxy,
                    &routing.codex_account_proxy,
                    &routing.antigravity_account_proxy,
                ]
                .into_iter()
                .any(|named| named.as_ref() == Some(&c.name))
            })
            .unwrap_or_default();
        let mut config_proxies: Vec<_> = routing
            .account_proxies
            .iter()
            .map(|c| account_proxy::Connection {
                name: c.name.clone(),
                url: c.url.trim_end_matches('/').to_owned(),
                resolved: addresses.get(&c.name).cloned(),
                key: c.client_key.clone(),
                source: EndpointSource::Config,
                profiles: config
                    .iter()
                    .filter_map(|p| Some((p.clone(), proxies.get(&p.id)?.clone())))
                    .filter(|(_, conn)| conn.name == c.name)
                    .collect(),
            })
            .collect();
        if !config_proxies.is_empty() {
            config_proxies.swap(0, summary);
        }
        let mut defaults = routing.defaults;
        for (harness, endpoint, proxy, suffix) in [
            (
                "claude",
                &mut defaults.claude,
                routing.claude_account_proxy,
                "claude",
            ),
            (
                "codex",
                &mut defaults.codex,
                routing.codex_account_proxy,
                "codex",
            ),
        ] {
            let Some(proxy) = proxy else { continue };
            if endpoint.is_some() {
                return Err(ServiceError::invalid(format!(
                    "[{harness}] sets both `endpoint` and `account_proxy`; pick one"
                )));
            }
            let name = CompactString::from(format!("{proxy}-{suffix}"));
            if !skipped_proxy_names.contains(&proxy) && !config.iter().any(|p| p.name == name) {
                return Err(ServiceError::invalid(format!(
                    "[{harness}] account_proxy `{proxy}` names no [[account_proxy]] connection with {suffix} enabled"
                )));
            }
            *endpoint = Some(name);
        }
        let antigravity_default = routing
            .antigravity_account_proxy
            .map(|proxy| {
                let id = config_profile_id(&format!("{proxy}-gemini"));
                (proxies.contains_key(&id) || skipped_proxy_names.contains(&proxy))
                    .then_some(id)
                    .ok_or_else(|| {
                        ServiceError::invalid(format!(
                            "[antigravity] account_proxy `{proxy}` names no [[account_proxy]] connection"
                        ))
                    })
            })
            .transpose()?;
        let configured_proxy = config_proxies
            .first()
            .map(|conn| conn.name.clone())
            .or_else(|| skipped_proxy_names.first().cloned());
        let config_names = config
            .iter()
            .map(|profile| profile.name.as_str())
            .chain(skipped_config.values().map(CompactString::as_str))
            .collect();
        let proxy = account_proxy::load(
            &store,
            &secrets,
            config_proxies,
            configured_proxy,
            &config_names,
            &mut startup_env_names,
        )
        .await?;
        for conn in &mut routing.account_proxies {
            if let Some(address) = addresses.remove(&conn.name) {
                address.url().clone_into(&mut conn.url);
            }
        }
        let labels = labels::Labels::new(&routing.account_proxies);
        let available_proxy = |name: &&str| !skipped_proxy_names.contains(*name);
        let quotas = quota::Quotas::new(
            &routing.account_proxies,
            [
                (
                    quota::QuotaHarness::Antigravity,
                    routing
                        .antigravity_quota_proxy
                        .as_deref()
                        .filter(available_proxy),
                ),
                (
                    quota::QuotaHarness::Claude,
                    routing
                        .claude_quota_proxy
                        .as_deref()
                        .filter(available_proxy),
                ),
                (
                    quota::QuotaHarness::Codex,
                    routing.codex_quota_proxy.as_deref().filter(available_proxy),
                ),
            ],
            routing.antigravity_quota_account.as_deref(),
        )
        .map_err(ServiceError::invalid)?;
        let svc = Self {
            labels,
            quotas,
            rejected_keys: rejected_keys::RejectedKeys::default(),
            proxy: Mutex::new(proxy),
            proxy_writing: Arc::new(tokio::sync::Mutex::new(())),
            acp_catalog: Mutex::default(),
            proxy_timeout: routing
                .proxy_check_timeout
                .unwrap_or(account_proxy::DEFAULT_CHECK_TIMEOUT),
            store,
            secrets,
            config,
            skipped_config,
            gateway_env_names: DriverGatewayEnvNames::from_startup(startup_env_names),
            defaults,
            antigravity_default,
            acp_proxy_defaults: BTreeSet::new(),
            acp_explicit_apis: HashSet::new(),
            gateway: OnceCell::new(),
            gateway_config,
            table: Arc::new(RouteTable::new(
                routing_tracked.unwrap_or(DEFAULT_TRACKED_SESSIONS),
            )),
            clock: Arc::new(SystemClock),
            proxies,
            catalogs,
        };
        svc.audit().await?;
        Ok(svc)
    }

    pub(crate) fn gateway_env_names_for(&self, kind: HarnessKind) -> GatewayEnvNames {
        self.gateway_env_names.for_driver(kind)
    }

    #[cfg(test)]
    pub(crate) fn gateway_env_names(&self) -> GatewayEnvNames {
        self.gateway_env_names.shared()
    }

    fn record_gateway_env_name(&self, name: Option<&str>) {
        if let Some(name) = name {
            self.gateway_env_names.insert_shared(name);
        }
    }

    pub(crate) fn with_acp_defaults(mut self, driver: Option<&dyn HarnessDriver>) -> Self {
        if let Some(driver) = driver {
            for agent in driver.agents() {
                match driver.required_account_proxy(Some(&agent.id)) {
                    Some((_, Some(name))) => {
                        self.acp_proxy_defaults.insert(config_profile_id(name));
                    }
                    Some((api, None)) => {
                        self.acp_explicit_apis.insert(api);
                    }
                    None => {}
                }
            }
        }
        self
    }

    /// Uses the daemon's clock for gateway rate-limit reset parsing.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// Returns the best reset and kind evidence for this usage-limited turn.
    /// Gateway evidence is accepted only when its request was admitted during
    /// this turn and its exact route is still active. Gemini uses the named
    /// model, or the latest unresolved request when the model is unknown.
    /// The final flag is a
    /// `Retry-After` probe of at most 60 seconds for a rate limit.
    #[must_use]
    pub fn usage_limit_evidence(
        &self,
        session: SessionId,
        turn_started: Option<Instant>,
        harness_reset: Option<i64>,
        harness_kind: Option<UsageLimitKind>,
        model: Option<&str>,
    ) -> (Option<i64>, UsageLimitKind, bool) {
        let now = self.clock.now().as_millis().div_euclid(1000);
        let captured = turn_started.and_then(|started| {
            let routes = self.table.routes.lock();
            let route = routes.get(&session)?;
            if let Some(limits) = &route.gemini_limits {
                let evidence = match model {
                    Some(model) => {
                        &limits
                            .by_model
                            .get(model.strip_prefix("models/").unwrap_or(model))?
                            .evidence
                    }
                    None => limits.latest_evidence(started)?,
                };
                return evidence.since(started);
            }
            let captures = self.table.limit_captures.lock();
            captures
                .get(&session)
                .filter(|capture| capture.seq == route.seq)
                .and_then(|capture| capture.evidence.since(started))
        });
        rate_limit::merge(captured.as_ref(), now, harness_reset, harness_kind)
    }

    pub(crate) fn begin_gemini_cache_window(&self, session: SessionId, generation: u64) -> Instant {
        let mut routes = self.table.routes.lock();
        let started_at = Instant::now();
        if let Some(limits) = routes
            .get_mut(&session)
            .filter(|route| route.seq == generation)
            .and_then(|route| route.gemini_limits.as_mut())
        {
            limits.cache_turn_started_at = Some(started_at);
        }
        started_at
    }

    pub(crate) fn register_routed_gemini_turn(
        &self,
        session: SessionId,
        generation: u64,
        turn: TurnId,
        selector: Option<&str>,
    ) -> Option<Notice> {
        let Some(model) = selector.and_then(gemini_model_key) else {
            return Some(Notice {
                severity: Severity::Warning,
                code: "routed_model_unmapped".into(),
                message: "Fleet could not match the confirmed model to a Gemini request path. The gateway-only usage-limit stop is unavailable for this turn.".into(),
                limit: None,
                compaction: None,
            });
        };
        let mut routes = self.table.routes.lock();
        if let Some(limits) = routes
            .get_mut(&session)
            .filter(|route| route.seq == generation)
            .and_then(|route| route.gemini_limits.as_mut())
        {
            limits.turn = Some(GeminiTurnLimit {
                id: turn,
                model: model.into(),
                started_at: Instant::now(),
                latest_success_at: None,
                latest_unrecovered_429: None,
            });
        }
        None
    }

    fn take_routed_gemini_turn(
        &self,
        session: SessionId,
        generation: u64,
        turn: TurnId,
    ) -> Option<GeminiTurnLimit> {
        let mut routes = self.table.routes.lock();
        let slot = &mut routes
            .get_mut(&session)
            .filter(|route| route.seq == generation)?
            .gemini_limits
            .as_mut()?
            .turn;
        if slot.as_ref()?.id != turn {
            return None;
        }
        slot.take()
    }

    pub(crate) fn clear_routed_gemini_turn(
        &self,
        session: SessionId,
        generation: u64,
        turn: TurnId,
    ) {
        self.take_routed_gemini_turn(session, generation, turn);
    }

    pub(crate) fn take_routed_gemini_usage_limit(
        &self,
        session: SessionId,
        generation: u64,
        turn: TurnId,
    ) -> Option<(Option<i64>, UsageLimitKind, bool)> {
        let (_, captured) = self
            .take_routed_gemini_turn(session, generation, turn)?
            .latest_unrecovered_429?;
        let now = self.clock.now().as_millis().div_euclid(1000);
        Some(rate_limit::merge(Some(&captured), now, None, None))
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn has_routed_gemini_turn(&self, session: SessionId) -> bool {
        self.table
            .routes
            .lock()
            .get(&session)
            .and_then(|route| route.gemini_limits.as_ref())
            .is_some_and(|limits| limits.turn.is_some())
    }

    /// Loads the environment policy, then logs shadowed profiles and missing defaults.
    async fn audit(&self) -> ServiceResult<()> {
        let mut stored = self.stored().await?;
        #[cfg(windows)]
        let (mut rejected_shared, mut rejected_codex_reserved) = (BTreeSet::new(), BTreeSet::new());
        stored.retain(|profile| {
            if validate_profile(profile).is_err() {
                #[cfg(windows)]
                record_rejected_env_name(
                    &mut rejected_shared,
                    &mut rejected_codex_reserved,
                    RejectedSource::Endpoint(profile.api),
                    gateway_credential_env(profile),
                );
                tracing::warn!(endpoint = %profile.id, "ignoring an invalid stored endpoint at startup");
                return false;
            }
            true
        });
        let valid_names: Vec<String> = stored
            .iter()
            .chain(&self.config)
            .filter_map(gateway_credential_env)
            .map(str::to_owned)
            .collect();
        #[cfg(not(windows))]
        self.gateway_env_names.extend_shared(&valid_names);
        #[cfg(windows)]
        self.gateway_env_names
            .extend_audit(&valid_names, rejected_shared, rejected_codex_reserved);
        for profile in stored {
            if self.config_shadows(&profile.name) {
                tracing::warn!(
                    name = %profile.name,
                    "a stored endpoint profile is shadowed by a config.toml profile of the same name"
                );
            }
        }
        for (what, name) in [
            ("claude", &self.defaults.claude),
            ("codex", &self.defaults.codex),
        ] {
            if let Some(name) = name
                && !self.config_skipped(name)
                && !matches!(self.find_by_name(name).await, Ok(Some(_)))
            {
                tracing::warn!(harness = what, endpoint = %name, "the default endpoint profile does not exist; sessions will fail to start until it does");
            }
        }
        Ok(())
    }

    // -- account-proxy lookups --------------------------------------------

    /// The account-proxy connection profile `id` belongs to, config or stored.
    fn connection_of(&self, id: EndpointId) -> Option<ProxyConnection> {
        if let Some(conn) = self.proxies.get(&id) {
            return Some(conn.clone());
        }
        let state = self.proxy.lock();
        state
            .stored
            .as_ref()?
            .profiles
            .iter()
            .find(|(p, _)| p.id == id)
            .map(|(_, conn)| conn.clone())
    }

    /// The stored connection's profile matching `pred`.
    fn stored_proxy_profile(
        &self,
        pred: impl Fn(&EndpointProfile) -> bool,
    ) -> Option<EndpointProfile> {
        let state = self.proxy.lock();
        state
            .stored
            .as_ref()?
            .profiles
            .iter()
            .find(|(p, _)| pred(p))
            .map(|(p, _)| p.clone())
    }

    fn stored_proxy_profiles(&self) -> Vec<EndpointProfile> {
        let state = self.proxy.lock();
        state
            .stored
            .iter()
            .flat_map(|c| c.profiles.iter().map(|(p, _)| p.clone()))
            .collect()
    }

    /// The default profile name for `kind`: `config.toml`'s (`endpoint` or
    /// `account_proxy`), else the stored account proxy's (`stored`, read
    /// under the caller's lock).
    fn default_name(
        &self,
        kind: HarnessKind,
        stored: Option<&account_proxy::Connection>,
    ) -> Option<CompactString> {
        let (configured, suffix) = match kind {
            HarnessKind::Claude => (&self.defaults.claude, "claude"),
            HarnessKind::Codex => (&self.defaults.codex, "codex"),
            HarnessKind::Acp | HarnessKind::Fake => return None,
        };
        if configured.is_some() {
            return configured.clone();
        }
        stored
            .filter(|c| c.source == EndpointSource::Store)
            .map(|c| CompactString::from(format!("{}-{suffix}", c.name)))
    }

    // -- registry ---------------------------------------------------------

    fn config_skipped(&self, name: &str) -> bool {
        !self.skipped_config.is_empty()
            && self.skipped_config.contains_key(&config_profile_id(name))
    }

    fn config_shadows(&self, name: &str) -> bool {
        self.config.iter().any(|profile| profile.name == name) || self.config_skipped(name)
    }

    fn skipped_config_error(name: &str) -> ServiceError {
        ServiceError::invalid(format!(
            "endpoint profile `{name}` was skipped; see the daemon startup warning for its configured endpoint or account proxy"
        ))
    }

    async fn stored(&self) -> ServiceResult<Vec<EndpointProfile>> {
        let mut out = Vec::new();
        let mut after = None;
        loop {
            let page = Page {
                after: after.take(),
                limit: fleet_store::page::MAX_PAGE_LIMIT,
            };
            let paged = self
                .store
                .read(move |conn| endpoint_profiles::list(conn, &page))
                .await?;
            out.extend(paged.rows);
            match paged.next {
                Some(next) => after = Some(next),
                None => return Ok(out),
            }
        }
    }

    /// Every profile: config profiles first, then stored ones.
    ///
    /// # Errors
    ///
    /// The store could not be read.
    pub async fn list(&self) -> ServiceResult<Vec<EndpointInfo>> {
        let mut out: Vec<EndpointInfo> = self
            .config
            .iter()
            .map(|p| self.info(redacted(p.clone()), EndpointSource::Config, false))
            .collect();
        for p in self.stored_proxy_profiles() {
            out.push(self.info(p, EndpointSource::Store, false));
        }
        for p in self.stored().await? {
            let shadowed = self.config_shadows(&p.name);
            out.push(self.info(redacted(p), EndpointSource::Store, shadowed));
        }
        Ok(out)
    }

    /// `profile` with the fields only the service knows: which harnesses it
    /// is the default of and which `[[account_proxy]]` connection it came
    /// from. A shadowed profile is never a default: the default resolves by
    /// name, and the name belongs to the config profile.
    fn info(
        &self,
        profile: EndpointProfile,
        source: EndpointSource,
        shadowed: bool,
    ) -> EndpointInfo {
        let default_for = if shadowed {
            Vec::new()
        } else {
            let state = self.proxy.lock();
            [HarnessKind::Claude, HarnessKind::Codex]
                .into_iter()
                .filter(|kind| {
                    self.default_name(*kind, state.stored.as_ref()).as_deref()
                        == Some(profile.name.as_str())
                })
                .collect()
        };
        let default_for_agents = if !shadowed && self.antigravity_default == Some(profile.id) {
            vec![HarnessRef {
                kind: HarnessKind::Acp,
                agent: Some("antigravity".into()),
            }]
        } else {
            Vec::new()
        };
        EndpointInfo {
            connection: self.connection_of(profile.id).map(|c| c.name),
            profile,
            source,
            shadowed,
            default_for,
            default_for_agents,
        }
    }

    /// The profile `id`, wherever it is defined. Header values are replaced
    /// by [`REDACTED_HEADER`]: listings never carry them.
    ///
    /// # Errors
    ///
    /// The store could not be read.
    pub async fn get(&self, id: EndpointId) -> ServiceResult<Option<EndpointInfo>> {
        Ok(self.get_raw(id).await?.map(|mut info| {
            info.profile = redacted(info.profile);
            info
        }))
    }

    /// [`get`](Self::get) with the real header values, for routing only.
    async fn get_raw(&self, id: EndpointId) -> ServiceResult<Option<EndpointInfo>> {
        if let Some(p) = self.config.iter().find(|p| p.id == id) {
            return Ok(Some(self.info(p.clone(), EndpointSource::Config, false)));
        }
        if let Some(p) = self.stored_proxy_profile(|p| p.id == id) {
            return Ok(Some(self.info(p, EndpointSource::Store, false)));
        }
        let stored = self
            .store
            .read(move |conn| endpoint_profiles::get(conn, id))
            .await?;
        Ok(stored.map(|p| {
            let shadowed = self.config_shadows(&p.name);
            self.info(p, EndpointSource::Store, shadowed)
        }))
    }

    async fn get_raw_for_route(&self, id: EndpointId) -> ServiceResult<Option<EndpointInfo>> {
        if let Some(name) = self.skipped_config.get(&id) {
            return Err(Self::skipped_config_error(name));
        }
        let info = self.get_raw(id).await?;
        if let Some(info) = &info
            && self.config_skipped(&info.profile.name)
        {
            return Err(Self::skipped_config_error(&info.profile.name));
        }
        Ok(info)
    }

    pub(crate) async fn retry_route(
        &self,
        id: Option<EndpointId>,
        model: Option<&CompactString>,
    ) -> Option<(Option<u64>, Option<CompactString>)> {
        if model.is_some_and(|name| name.trim().is_empty()) {
            return None;
        }
        let Some(id) = id else {
            return Some((None, model.cloned()));
        };
        let profile = self.get_for_use(id).await.ok()?;
        let resolved = model.map(|name| profile.model_map.get(name).unwrap_or(name));
        if resolved.is_some_and(|name| name.trim().is_empty()) {
            return None;
        }
        Some((Some(profile_route_digest(&profile)), resolved.cloned()))
    }

    pub(crate) async fn inherited_endpoint(
        &self,
        id: EndpointId,
        harness: &HarnessRef,
    ) -> ServiceResult<Option<EndpointId>> {
        Ok(self.get_raw_for_route(id).await?.and_then(|info| {
            let profile = &info.profile;
            (check_suits(profile, harness).is_ok()
                && (profile.api != EndpointApi::Gemini || is_antigravity(harness)))
            .then_some(id)
        }))
    }

    /// [`get_raw`](Self::get_raw) for a use that resolves the credential:
    /// the profile must pass [`validate_profile`] first, before any secret
    /// is read (a stored row may come from an older build that did not
    /// check it).
    async fn get_for_use(&self, id: EndpointId) -> ServiceResult<EndpointProfile> {
        Ok(self.profile_and_reference(id).await?.0)
    }

    async fn profile_and_reference(
        &self,
        id: EndpointId,
    ) -> ServiceResult<(EndpointProfile, Option<Arc<account_proxy::Address>>)> {
        let mut info = self
            .get_raw_for_route(id)
            .await?
            .ok_or_else(|| ServiceError::not_found(format!("endpoint profile {id}")))?;
        let address = if info.profile.base_url.starts_with("env:") {
            self.proxy.lock().expand(&mut info.profile)
        } else {
            None
        };
        validate_profile(&info.profile).map_err(|e| {
            ServiceError::invalid(format!(
                "endpoint profile `{}`: {}",
                info.profile.name, e.message
            ))
        })?;
        Ok((info.profile, address))
    }

    /// The profile called `name` (config wins over the store). Header values
    /// are redacted like [`get`](Self::get).
    ///
    /// # Errors
    ///
    /// The configured profile was skipped, or the store could not be read.
    pub async fn find_by_name(&self, name: &str) -> ServiceResult<Option<EndpointInfo>> {
        Ok(self.find_by_name_raw(name).await?.map(|mut info| {
            info.profile = redacted(info.profile);
            info
        }))
    }

    async fn find_by_name_raw(&self, name: &str) -> ServiceResult<Option<EndpointInfo>> {
        if self.config_skipped(name) {
            return Err(Self::skipped_config_error(name));
        }
        if let Some(p) = self.config.iter().find(|p| p.name == name) {
            return Ok(Some(self.info(p.clone(), EndpointSource::Config, false)));
        }
        if let Some(p) = self.stored_proxy_profile(|p| p.name == name) {
            return Ok(Some(self.info(p, EndpointSource::Store, false)));
        }
        let name = name.to_owned();
        let stored = self
            .store
            .read(move |conn| endpoint_profiles::get_by_name(conn, &name))
            .await?;
        Ok(stored.map(|profile| self.info(profile, EndpointSource::Store, false)))
    }

    /// Creates or updates a stored profile.
    ///
    /// Records environment policy before submitting the write. The policy
    /// retains the name even if the write fails or the caller stops waiting.
    ///
    /// # Errors
    ///
    /// `InvalidRequest` for an invalid profile; `Conflict` when the name is
    /// taken or the id belongs to a config profile.
    pub async fn put(
        self: &Arc<Self>,
        mut profile: EndpointProfile,
    ) -> ServiceResult<EndpointInfo> {
        validate_profile_for_write(&profile)?;
        // A connect in progress checked its names before its slow probe; a
        // profile saved meanwhile could take one, so wait for it to finish.
        let proxy_writing = Arc::clone(&self.proxy_writing).lock_owned().await;
        self.restore_redacted_headers(&mut profile).await?;
        if self.config.iter().any(|c| c.id == profile.id) {
            return Err(ServiceError::conflict(format!(
                "endpoint `{}` is declared in config.toml and cannot be changed through the API",
                profile.name
            )));
        }
        if self.config_shadows(&profile.name) {
            return Err(ServiceError::conflict(format!(
                "the name `{}` is used by a profile in config.toml",
                profile.name
            )));
        }
        if self
            .stored_proxy_profile(|p| p.id == profile.id || p.name == profile.name)
            .is_some()
        {
            return Err(ServiceError::conflict(format!(
                "`{}` belongs to the account proxy; change it with set_account_proxy (`fleet proxy set`)",
                profile.name
            )));
        }
        // Saving what is stored already changes nothing, and announces
        // nothing.
        let id = profile.id;
        let stored = self
            .store
            .read(move |conn| endpoint_profiles::get(conn, id))
            .await?;
        if stored.as_ref() == Some(&profile) {
            return Ok(self.info(redacted(profile), EndpointSource::Store, false));
        }
        self.record_gateway_env_name(gateway_credential_env(&profile));
        let service = Arc::clone(self);
        tokio::spawn(async move {
            let _proxy_writing = proxy_writing;
            service.write_profile(profile).await
        })
        .await
        .map_err(|_| ServiceError::internal("endpoint write interrupted"))?
    }

    async fn write_profile(&self, profile: EndpointProfile) -> ServiceResult<EndpointInfo> {
        // The table's UNIQUE(name) is the authority; a constraint failure is
        // a `Conflict` (see `ServiceError::from(StoreError)`).
        self.store
            .write(WriteCmd::UpsertEndpointProfile(profile.clone()))
            .await
            .map_err(|e| match ServiceError::from(e) {
                err if err.code == fleet_protocol::error::ErrorCode::Conflict => {
                    ServiceError::conflict(format!(
                        "an endpoint named `{}` already exists",
                        profile.name
                    ))
                }
                err => err,
            })?;
        self.endpoint_catalog_changed();
        Ok(self.info(redacted(profile), EndpointSource::Store, false))
    }

    fn endpoint_catalog_changed(&self) {
        std::mem::take(&mut *self.acp_catalog.lock()).cancel();
        self.catalogs.announce(fleet_protocol::Catalog::Endpoints);
        self.catalogs.announce(fleet_protocol::Catalog::Harnesses);
    }

    /// A client that read a profile back (listings carry [`REDACTED_HEADER`]
    /// for every header value) and sends it again keeps the stored values:
    /// each placeholder is replaced by the value the stored profile with the
    /// same id has for that header.
    async fn restore_redacted_headers(&self, profile: &mut EndpointProfile) -> ServiceResult<()> {
        if !profile.headers.values().any(|v| v == REDACTED_HEADER) {
            return Ok(());
        }
        let id = profile.id;
        let stored = self
            .store
            .read(move |conn| endpoint_profiles::get(conn, id))
            .await?;
        for (name, value) in &mut profile.headers {
            if value != REDACTED_HEADER {
                continue;
            }
            let Some(real) = stored.as_ref().and_then(|p| p.headers.get(name)) else {
                return Err(ServiceError::invalid(format!(
                    "header `{name}` has the placeholder value {REDACTED_HEADER}, which only stands for an existing stored value; send the real value"
                )));
            };
            value.clone_from(real);
        }
        Ok(())
    }

    /// Deletes a stored profile. Sessions that recorded it fail to resume
    /// until a profile with that id exists again.
    ///
    /// # Errors
    ///
    /// `NotFound`, or `Conflict` for a config profile.
    pub async fn remove(&self, id: EndpointId) -> ServiceResult<()> {
        let _proxy_writing = self.proxy_writing.lock().await;
        if self.config.iter().any(|c| c.id == id) {
            return Err(ServiceError::conflict(
                "this endpoint is declared in config.toml; remove it there",
            ));
        }
        if self.stored_proxy_profile(|p| p.id == id).is_some() {
            return Err(ServiceError::conflict(
                "this endpoint belongs to the account proxy; remove that instead (remove_account_proxy, `fleet proxy rm`)",
            ));
        }
        if self.get(id).await?.is_none() {
            return Err(ServiceError::not_found(format!("endpoint {id}")));
        }
        self.store
            .write(WriteCmd::DeleteEndpointProfile(id))
            .await?;
        self.endpoint_catalog_changed();
        Ok(())
    }

    pub(crate) fn select_options(
        &self,
        driver: &dyn HarnessDriver,
        agent: Option<&str>,
        endpoint: Option<EndpointId>,
    ) -> Vec<SelectOptionInfo> {
        if let Some(observed) = driver.observed_select_options(agent, endpoint) {
            return observed;
        }
        let templates = agent
            .map(|id| driver.select_templates(id))
            .unwrap_or_default();
        if templates.is_empty() {
            return driver.select_options_for_route(agent, endpoint);
        }
        let required = driver.required_account_proxy(agent).map(|(api, _)| api);
        let models = endpoint.and_then(|id| self.proxy_select_values(id, required));
        if required.is_some() && models.is_none() {
            return Vec::new();
        }
        templates
            .into_iter()
            .filter_map(|template| {
                let values = match template.source {
                    SelectTemplateSource::Static(values) => values,
                    SelectTemplateSource::RouteModels => models.as_ref()?.clone(),
                };
                let default_value = template
                    .current_value
                    .filter(|id| values.iter().any(|value| &value.id == id));
                (!values.is_empty()).then_some(SelectOptionInfo {
                    id: template.id,
                    name: template.name,
                    values,
                    default_value,
                })
            })
            .collect()
    }

    pub(crate) async fn default_for_create(
        &self,
        harness: &HarnessRef,
        required: Option<(EndpointApi, Option<&str>)>,
    ) -> ServiceResult<Option<EndpointId>> {
        match required {
            Some((_, Some(name))) => Ok(self.find_by_name(name).await?.map(|info| info.profile.id)),
            Some((_, None)) => Ok(None),
            None => self.default_for(harness).await,
        }
    }

    /// The default profile for `harness`, if the config names one.
    ///
    /// # Errors
    ///
    /// `InvalidRequest` when the configured profile was skipped or does not exist.
    pub async fn default_for(&self, harness: &HarnessRef) -> ServiceResult<Option<EndpointId>> {
        if is_antigravity(harness) {
            if let Some(name) = self
                .antigravity_default
                .and_then(|id| self.skipped_config.get(&id))
            {
                return Err(Self::skipped_config_error(name));
            }
            return Ok(self.antigravity_default);
        }
        let name = {
            let state = self.proxy.lock();
            self.default_name(harness.kind, state.stored.as_ref())
        };
        let Some(name) = name else { return Ok(None) };
        match self.find_by_name(&name).await? {
            Some(info) => Ok(Some(info.profile.id)),
            None => Err(ServiceError::invalid(format!(
                "the default endpoint `{name}` for this harness (config.toml) does not exist"
            ))),
        }
    }

    // -- per-session resolution -------------------------------------------

    /// Loads profile `id`, checks it suits `harness`, and proves its
    /// credential resolves. Cheap enough to run before admission, so a bad
    /// profile fails the request instead of a half-started session.
    ///
    /// # Errors
    ///
    /// `NotFound`, `InvalidRequest` (a profile that fails
    /// [`validate_profile`], wrong wire API for the harness, unresolvable
    /// secret).
    pub async fn prepare(
        &self,
        id: EndpointId,
        harness: &HarnessRef,
        model: Option<&str>,
        required: Option<EndpointApi>,
    ) -> ServiceResult<Prepared> {
        let catalog = self.acp_catalog.lock().clone();
        let (profile, address) = self.profile_and_reference(id).await?;
        check_suits(&profile, harness)?;
        if let Some(api) = required
            && (profile.api != api
                || profile.via != EndpointVia::Gateway
                || self.connection_of(id).is_none())
        {
            return Err(ServiceError::invalid("incompatible account-proxy endpoint"));
        }
        let auth = match &profile.auth {
            EndpointAuth::None => ResolvedAuth::None,
            EndpointAuth::Bearer { secret } => ResolvedAuth::Bearer(self.resolve(secret).await?),
            EndpointAuth::ApiKey { secret } => ResolvedAuth::ApiKey(self.resolve(secret).await?),
        };
        let model_override = model.and_then(|m| profile.model_map.get(m).cloned());
        let base = ResolvedEndpoint {
            name: profile.name.clone(),
            api: profile.api,
            base_url: profile.base_url.clone(),
            auth,
            headers: profile.headers.clone(),
            compat: profile.compat.clone(),
            model_override,
        };
        Ok(Prepared {
            profile,
            address,
            required,
            catalog,
            base,
        })
    }

    /// Whether profile `id` suits `harness`: its wire API is one `harness`
    /// is known to speak. No credential is
    /// read: a profile that suits but whose secret fails is an error at
    /// [`Self::prepare`], never a reason to pick another profile.
    ///
    /// # Errors
    ///
    /// `NotFound` for an unknown profile.
    pub async fn suits(&self, id: EndpointId, harness: &HarnessRef) -> ServiceResult<bool> {
        let profile = self.get_for_use(id).await?;
        Ok(keeps_for(&profile, harness))
    }

    async fn resolve(&self, secret: &SecretRef) -> ServiceResult<Secret> {
        self.secrets
            .resolve(secret)
            .await
            .map_err(|e| ServiceError::invalid(e.to_string()))
    }

    /// Turns a prepared profile into what the driver is handed. For a gateway
    /// profile this binds the gateway (first use) and registers the session's
    /// route.
    ///
    /// # Errors
    ///
    /// `Unavailable` when the gateway cannot start; `InvalidRequest` when the
    /// gateway refuses the profile's upstream or headers.
    pub async fn activate(
        &self,
        prepared: Prepared,
        session: SessionId,
        parent: Option<SessionId>,
    ) -> ServiceResult<Activated> {
        let Prepared {
            mut profile,
            address,
            required,
            base,
            ..
        } = prepared;
        if required.is_some_and(|api| profile.api != api || profile.via != EndpointVia::Gateway) {
            return Err(ServiceError::invalid("incompatible account-proxy endpoint"));
        }
        if profile.via == EndpointVia::Direct {
            return Ok(Activated {
                endpoint: base,
                route: None,
                notices: None,
            });
        }
        // Numbered first: the tracker ties this registration's answers to it.
        let seq = self.table.seq.fetch_add(1, Ordering::Relaxed) + 1;
        let proxy = self.connection_of(profile.id);
        if let Some(proxy) = &proxy {
            let key = fleet_store::items::account_state_key(session);
            let lookup_key = key.clone();
            let (last, backfill) = self
                .store
                .read(move |conn| {
                    if let Some(value) = fleet_store::kv::get(conn, &lookup_key)?
                        && let Ok(last) = serde_json::from_slice::<Option<(String, String)>>(&value)
                    {
                        return Ok((last, false));
                    }
                    Ok((fleet_store::items::latest_account(conn, session)?, true))
                })
                .await?;
            if backfill {
                let value = serde_json::to_vec(&last)
                    .map_err(|_| ServiceError::internal("account history index encoding failed"))?;
                self.store.write(WriteCmd::PutKv { key, value }).await?;
            }
            let last = last
                .filter(|(connection, _)| connection == proxy.name.as_str())
                .map(|(_, account)| account);
            self.table.tracker.seed(session, &proxy.name, last, seq);
        }
        let gateway = self.gateway().await?;
        let (tx, rx) = if proxy.is_some() {
            let (tx, rx) = mpsc::channel(NOTICE_QUEUE);
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        let mut spec = self.route_spec(&profile, session, parent, seq, tx, proxy.as_ref())?;
        if let Some(address) = &address {
            address.protect(&mut spec);
            profile.base_url.clone_from(&address.reference);
        }
        #[cfg(feature = "test-support")]
        BEFORE_PROXY_REGISTER.pause(session).await;
        // Removal and replacement publish under this same lock.
        let proxy_guard = (required.is_some() && !self.proxies.contains_key(&profile.id))
            .then(|| self.proxy.lock());
        if let Some(state) = &proxy_guard
            && !state
                .stored
                .iter()
                .filter(|conn| conn.resolved == address)
                .flat_map(|conn| &conn.profiles)
                .any(|(current, connection)| {
                    current == &profile && Some(connection) == proxy.as_ref()
                })
        {
            return Err(ServiceError::invalid("required proxy changed"));
        }
        let handle = gateway
            .register(spec)
            .map_err(|e| ServiceError::invalid(format!("gateway route refused: {e}")))?;
        drop(proxy_guard);
        let endpoint = gateway.resolved_endpoint(&handle, &base);
        self.table.registered.fetch_add(1, Ordering::Relaxed);
        let mut routes = self.table.routes.lock();
        routes.insert(
            session,
            RouteEntry {
                account_proxy: rx.is_some(),
                seq,
                latest_success_at: None,
                gemini_limits: (profile.api == EndpointApi::Gemini).then(Box::default),
                endpoint: profile.id,
                name: profile.name.clone(),
                handle,
            },
        );
        self.table.limit_captures.lock().remove(&session);
        drop(routes);
        Ok(Activated {
            endpoint,
            route: Some(RouteGuard {
                table: Arc::clone(&self.table),
                session,
                seq,
            }),
            notices: rx,
        })
    }

    /// Builds the gateway route for `profile`. `watch` is the session's
    /// notice queue; without it (a `test_endpoint` probe) nothing is
    /// attributed.
    fn route_spec(
        &self,
        profile: &EndpointProfile,
        session: SessionId,
        parent: Option<SessionId>,
        seq: u64,
        watch: Option<mpsc::Sender<RouteEvent>>,
        proxy: Option<&ProxyConnection>,
    ) -> ServiceResult<RouteSpec> {
        let env_name = gateway_credential_env(profile);
        validate_gateway_env_name(env_name)?;
        self.record_gateway_env_name(env_name);
        let credential: Arc<dyn CredentialSource> = match &profile.auth {
            EndpointAuth::None => Arc::new(fleet_gateway::NoCredential),
            EndpointAuth::Bearer { secret } => Arc::new(SecretCredential::new(
                Arc::clone(&self.secrets),
                secret.clone(),
                CredentialKind::Bearer,
            )),
            EndpointAuth::ApiKey { secret } => Arc::new(SecretCredential::new(
                Arc::clone(&self.secrets),
                secret.clone(),
                match profile.api {
                    EndpointApi::Anthropic => CredentialKind::XApiKey,
                    EndpointApi::Gemini => CredentialKind::XGoogApiKey,
                    EndpointApi::OpenAiResponses | EndpointApi::OpenAiChat => {
                        CredentialKind::Bearer
                    }
                    EndpointApi::Unknown => {
                        return Err(ServiceError::invalid("unsupported endpoint API"));
                    }
                },
            )),
        };
        let mut spec = RouteSpec::new(session, profile.api, profile.base_url.clone(), credential)
            .strip_harness_session_headers();
        spec.parent = parent;
        spec.attribution_headers
            .push(HeaderName::from_static(ATTRIBUTION_HEADER));
        for (name, value) in &profile.headers {
            let header = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| ServiceError::invalid(format!("invalid header name `{name}`")))?;
            let value = HeaderValue::from_str(value)
                .map_err(|_| ServiceError::invalid(format!("invalid value for header `{name}`")))?;
            spec.static_headers.push((header, value));
        }
        let name = profile.name.clone();
        let rejected_tx = watch.clone();
        let notified = Arc::new(AtomicU64::new(0));
        spec.on_credential_rejected = Some(Arc::new(move |status, generation| {
            tracing::warn!(
                endpoint = %name,
                status,
                generation,
                "the upstream rejected the endpoint credential"
            );
            // One notice per credential generation, not per request.
            if let Some(tx) = &rejected_tx
                && notified.swap(generation.max(1), Ordering::Relaxed) != generation.max(1)
            {
                let _ = tx.try_send(RouteEvent::Notice(Notice {
                    severity: Severity::Warning,
                    code: "account_proxy_credential_rejected".into(),
                    message: format!(
                        "the account proxy answered {status}: its client key was refused (this is the proxy's key, not the harness's own sign-in)"
                    ),
                    limit: None,
                    compaction: None,
                }));
            }
        }));
        if let Some(proxy) = proxy {
            spec = spec.broker_profile();
            spec.attribution_headers
                .push(HeaderName::from_static("x-cpa-version"));
            // The proxy keys affinity on these; fleet's ids are hashed so the
            // (third-party) proxy never sees them. The harness's own session
            // headers are held back by the allow-list (see `broker_profile`).
            spec.add_affinity_headers = false;
            if proxy.keep_chat_on_one_account {
                spec.static_headers.push((
                    HeaderName::from_static("x-session-id"),
                    HeaderValue::from_str(&opaque_session_id(session))
                        .map_err(|_| ServiceError::internal("session id header"))?,
                ));
                if let Some(parent) = parent {
                    spec.static_headers.push((
                        HeaderName::from_static("x-parent-session-id"),
                        HeaderValue::from_str(&opaque_session_id(parent))
                            .map_err(|_| ServiceError::internal("session id header"))?,
                    ));
                }
            }
        }
        let attribution = watch.zip(proxy.map(|proxy| proxy.name.clone()));
        if attribution.is_some() || (profile.api == EndpointApi::Gemini && seq != NO_ROUTE_SEQUENCE)
        {
            let table = Arc::downgrade(&self.table);
            let clock = Arc::clone(&self.clock);
            let endpoint = profile.id;
            let api = profile.api;
            spec.on_response = Some(Arc::new(move |status, verb, path, head, body, timing| {
                let table = table.upgrade()?;
                let turn_path = verb.as_str() == "POST" && is_provider_turn_path(path, api);
                let model = api.gemini_generation_model(path);
                if (200..300).contains(&status) && turn_path {
                    table.clear_limit(session, seq, timing, model);
                } else if turn_path && status == 429 {
                    let now = clock.now().as_millis().div_euclid(1000);
                    let mut evidence = rate_limit::parse(
                        status,
                        head.iter().map(|(name, value)| {
                            (name.as_str(), value.to_str().unwrap_or_default())
                        }),
                        now,
                    )?;
                    evidence.provider_reset_at = evidence
                        .provider_reset_at
                        .max(body.and_then(|body| rate_limit::cpa_cooldown_reset(body, now)));
                    let reset_at = evidence.provider_reset_at.or(evidence.retry_after_at);
                    let kind = evidence.kind;
                    let header_names = evidence.header_names.clone();
                    if table.capture_limit(session, seq, timing, evidence, model) {
                        tracing::info!(
                            session = %session,
                            endpoint = %endpoint,
                            header_names = ?header_names,
                            reset_at,
                            limit_kind = ?kind,
                            "gateway.usage_limit.captured"
                        );
                    }
                }
                let (tx, connection) = attribution.as_ref()?;
                let text = |name: &str| head.get(name).and_then(|v| v.to_str().ok());
                let observed = table.observe(
                    session,
                    connection,
                    seq,
                    text(ATTRIBUTION_HEADER),
                    text("x-cpa-version"),
                    turn_path.then_some((status, timing.sent_at)),
                );
                if observed.is_empty() {
                    return None;
                }
                // Stamp before bounded delivery; a slow actor must never
                // hold a model response until it drains its queue.
                let events: Vec<_> = observed
                    .into_iter()
                    .map(|o| o.into_event(connection))
                    .collect();
                let tx = tx.clone();
                let tracker = Arc::clone(&table.tracker);
                Some(Box::pin(async move {
                    for event in events {
                        if !matches!(
                            tokio::time::timeout(Duration::from_millis(5), tx.send(event)).await,
                            Ok(Ok(()))
                        ) {
                            tracker.dropped(session);
                        }
                    }
                }))
            }));
        }
        Ok(spec)
    }

    async fn gateway(&self) -> ServiceResult<&Arc<Gateway>> {
        self.gateway
            .get_or_try_init(|| async {
                Gateway::bind_loopback(self.gateway_config.clone())
                    .await
                    .map(Arc::new)
                    .map_err(|e| {
                        ServiceError::unavailable(format!("cannot start the gateway: {e}"))
                    })
            })
            .await
    }

    /// Registers an OAuth-protected MCP endpoint on the shared lazy gateway.
    /// The returned handle owns the route; callers keep it with the harness
    /// admission and expose only its loopback URL and route token to the
    /// harness.
    pub(crate) async fn register_mcp_route(
        &self,
        session: SessionId,
        upstream_url: String,
        credential: Arc<dyn CredentialSource>,
        static_headers: Vec<(String, String)>,
        auth_required_message: String,
        on_credential_rejected: Option<fleet_gateway::CredentialRejectedFn>,
    ) -> ServiceResult<RouteHandle> {
        let gateway = self.gateway().await?;
        let mut spec = RouteSpec::new(
            session,
            EndpointApi::OpenAiResponses,
            upstream_url,
            credential,
        )
        .mcp_profile();
        spec.mcp_auth_required_message = auth_required_message;
        spec.on_credential_rejected = on_credential_rejected;
        for (name, value) in static_headers {
            let header = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| ServiceError::invalid(format!("invalid MCP header name `{name}`")))?;
            let value = HeaderValue::from_str(&value).map_err(|_| {
                ServiceError::invalid(format!("invalid value for MCP header `{name}`"))
            })?;
            spec.static_headers.push((header, value));
        }
        gateway
            .register(spec)
            .map_err(|error| ServiceError::invalid(format!("MCP gateway route refused: {error}")))
    }

    /// Only account-proxy transcript reads need the actor's account barrier.
    #[must_use]
    pub(crate) fn has_account_route(&self, session: SessionId) -> bool {
        self.table
            .routes
            .lock()
            .get(&session)
            .is_some_and(|route| route.account_proxy)
    }

    /// Live statistics of `session`'s route, if it has one.
    #[must_use]
    pub fn route_stats(&self, session: SessionId) -> Option<SessionRoute> {
        let routes = self.table.routes.lock();
        let entry = routes.get(&session)?;
        let stats = entry.handle.stats();
        let accounts = self.table.tracker.snapshot(session);
        let t = &stats.totals;
        Some(SessionRoute {
            session,
            endpoint: entry.endpoint,
            name: entry.name.clone(),
            requests: t.requests,
            in_flight: t.in_flight,
            success: t.status.success,
            client_errors: t.status.client_error,
            server_errors: t.status.server_error,
            upstream_errors: t.upstream_errors,
            credential_rejections: stats.credential_rejections,
            bytes_in: t.bytes_in,
            bytes_out: t.bytes_out,
            attribution: attribution_of(&stats),
            connection: self.connection_of(entry.endpoint).map(|p| p.name),
            cpa_version: accounts.as_ref().and_then(|a| a.version.clone()),
            observation_drops: accounts.as_ref().map_or(0, |a| a.dropped),
            accounts: accounts.map(|a| a.accounts).unwrap_or_default(),
        })
    }

    /// Route counters. O(routes).
    #[must_use]
    pub fn route_counters(&self) -> RouteCounters {
        let routes = self.table.routes.lock();
        RouteCounters {
            registered: self.table.registered.load(Ordering::Relaxed),
            active: routes.len() as u64,
            requests: routes
                .values()
                .map(|e| e.handle.stats().totals.requests)
                .sum(),
        }
    }

    /// The gateway's loopback address, once it has been bound.
    #[must_use]
    pub fn gateway_addr(&self) -> Option<SocketAddr> {
        self.gateway.get().map(|g| g.local_addr())
    }

    // -- test -------------------------------------------------------------

    /// Sends `GET /v1/models` (or `/models` under a `/v1` base) through a
    /// temporary route of profile `id` and reports what came back. The
    /// request always goes through the gateway, even for a `direct` profile:
    /// it proves the upstream and the credential, which are the same either
    /// way.
    ///
    /// # Errors
    ///
    /// `NotFound`; `InvalidRequest` for an invalid profile or one using an
    /// environment name reserved for Codex processes. Everything else
    /// (unresolved secret, refused connection, timeout) is reported in the
    /// result, not as an error.
    pub async fn test(&self, id: EndpointId) -> ServiceResult<EndpointTest> {
        let (profile, address) = self.profile_and_reference(id).await?;
        validate_gateway_env_name(credential_env(&profile.auth))?;
        let path = probe_path(profile.api, &profile.base_url);
        let mut result = EndpointTest {
            endpoint: profile.id,
            name: profile.name.clone(),
            via: profile.via,
            path: path.to_owned(),
            ok: false,
            status: None,
            elapsed_ms: 0,
            attribution: Vec::new(),
            error: None,
            failure: None,
            models: Vec::new(),
            models_total: 0,
            proxy_version: None,
        };
        // Fail early and by name when the credential cannot be read.
        match &profile.auth {
            EndpointAuth::None => {}
            EndpointAuth::Bearer { secret } | EndpointAuth::ApiKey { secret } => {
                if let Err(e) = self.secrets.resolve(secret).await {
                    result.error = Some(e.to_string());
                    result.failure = Some(TestFailure::Credentials);
                    return Ok(result);
                }
            }
        }
        let gateway = self.gateway().await?;
        let probe = SessionId::new();
        let proxy = self.connection_of(profile.id);
        let mut spec = self.route_spec(
            &profile,
            probe,
            None,
            NO_ROUTE_SEQUENCE,
            None,
            proxy.as_ref(),
        )?;
        if let Some(address) = &address {
            address.protect(&mut spec);
        }
        let handle = match gateway.register(spec) {
            Ok(h) => h,
            Err(e) => {
                result.error = Some(format!("gateway route refused: {e}"));
                result.failure = Some(TestFailure::Other);
                return Ok(result);
            }
        };
        let started = Instant::now();
        let answered = tokio::time::timeout(
            TEST_TIMEOUT,
            probe_get(gateway.local_addr(), handle.token(), path),
        )
        .await;
        result.elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        match answered {
            Ok(Ok(answer)) => {
                result.status = Some(answer.status);
                result.ok = (200..300).contains(&answer.status);
                result.proxy_version = answer.proxy_version;
                result.models = answer.models;
                result.models_total = answer.models_total;
                result.failure = classify(answer.status, answer.gateway_code.as_deref());
                result.error = result.failure.map(|failure| {
                    let display = address.as_ref().map_or(&profile.base_url, |a| &a.reference);
                    failure_message(failure, answer.status, display, path)
                });
            }
            Ok(Err(e)) => {
                result.error = Some(e);
                result.failure = Some(TestFailure::Other);
            }
            Err(_elapsed) => {
                result.error = Some(format!(
                    "no answer within {} seconds; check that the upstream is reachable and not overloaded",
                    TEST_TIMEOUT.as_secs()
                ));
                result.failure = Some(TestFailure::Timeout);
            }
        }
        result.attribution = attribution_of(&handle.stats());
        if let Some(private) = address {
            result.models.retain(|model| private.allows(model));
            result.proxy_version = result.proxy_version.filter(|text| private.allows(text));
            result.error = result.error.filter(|text| private.allows(text));
        }
        Ok(result)
    }

    /// Revokes every route (new requests get 404) as the daemon stops.
    ///
    /// There is **no grace period**: the gateway itself is dropped with the
    /// service, which aborts any connection still open. That is deliberate:
    /// the kernel stops every session (and so every in-flight request's
    /// harness) before this runs. `Gateway::shutdown` offers a grace period
    /// but needs ownership of the gateway and an async context, and the
    /// daemon does not use it.
    pub fn shutdown(&self) {
        self.table.routes.lock().clear();
        if let Some(gateway) = self.gateway.get() {
            tracing::debug!(addr = %gateway.local_addr(), "gateway stopping with the daemon");
        }
    }
}

fn attribution_of(stats: &fleet_gateway::RouteStats) -> Vec<RouteAttribution> {
    stats
        .attribution
        .iter()
        .filter(|a| a.count > 0)
        .map(|a| RouteAttribution {
            header: a.header.clone(),
            last_value: a.last_value.clone(),
            count: a.count,
        })
        .collect()
}

/// The path `test_endpoint` requests: `/v1beta/models` for Gemini,
/// `/models` for bases ending in `/v1`, or `/v1/models` otherwise.
fn probe_path(api: EndpointApi, base_url: &str) -> &'static str {
    let base = base_url.trim_end_matches('/');
    if api == EndpointApi::Gemini {
        "/v1beta/models"
    } else if base.ends_with("/v1") {
        "/models"
    } else {
        "/v1/models"
    }
}

/// What `test_endpoint` learned from one answer.
#[derive(Debug, Default, PartialEq, Eq)]
struct ProbeAnswer {
    status: u16,
    /// `X-CPA-VERSION`.
    proxy_version: Option<String>,
    /// `error.code` of the gateway's own error body (`upstream_error`,
    /// `upstream_timeout`); `None` for an upstream's answer.
    gateway_code: Option<String>,
    models: Vec<String>,
    models_total: u64,
}

/// The failure a status stands for; `None` for a 2xx.
///
/// `gateway_code` is the `error.code` of an answer the gateway itself made
/// (`local_response` in `fleet-gateway`): a 502/504 with one of its codes says
/// the upstream could not be reached or did not answer, while any other 5xx
/// is the upstream's own.
fn classify(status: u16, gateway_code: Option<&str>) -> Option<TestFailure> {
    match (status, gateway_code) {
        (200..300, _) => None,
        (502, Some("upstream_error")) => Some(TestFailure::Unreachable),
        (504, Some("upstream_timeout")) => Some(TestFailure::Timeout),
        (401 | 403, _) => Some(TestFailure::Unauthorized),
        (404, _) => Some(TestFailure::NotFound),
        (400..500, _) => Some(TestFailure::Rejected),
        (500..600, _) => Some(TestFailure::ServerError),
        _ => Some(TestFailure::Other),
    }
}

/// `host[:port]` of `base_url` as written (it was validated, so it carries
/// no credentials).
fn authority_of(base_url: &str) -> &str {
    let rest = base_url
        .split_once("://")
        .map_or(base_url, |(_, rest)| rest);
    rest.split('/').next().unwrap_or(rest)
}

/// One short, actionable sentence for a failed probe. Never quotes the
/// answer: an upstream may echo credentials.
fn failure_message(failure: TestFailure, status: u16, base_url: &str, path: &str) -> String {
    match failure {
        TestFailure::Unreachable => format!(
            "could not connect to {}; check that the proxy is running, the host name resolves and the scheme matches (http/https); a failed name lookup, a refused connection and a TLS error look the same from here",
            authority_of(base_url)
        ),
        TestFailure::Timeout => {
            "the upstream did not answer in time; check that it is reachable and not overloaded"
                .to_owned()
        }
        TestFailure::Unauthorized => format!(
            "the upstream answered {status}: the key is missing or was refused; check the profile's secret"
        ),
        TestFailure::NotFound => format!(
            "the upstream answered 404 for {path}; the base URL should be the proxy root (add /v1 only for OpenAI-style profiles)"
        ),
        TestFailure::Rejected => format!("the upstream rejected the request with {status}"),
        TestFailure::ServerError => {
            format!("the upstream answered {status}; it is reachable but failing, check its logs")
        }
        TestFailure::Credentials | TestFailure::Other => format!(
            "unexpected answer {status}; the base URL may redirect or point at something that is not the proxy"
        ),
    }
}

/// `GET <route><path>` over plain HTTP/1.1 to the loopback gateway; returns
/// the status, the proxy version header and the model ids the body lists. At
/// most [`MAX_PROBE_BYTES`] are read, and the body only for
/// [`PROBE_BODY_TIMEOUT`] after the head.
async fn probe_get(addr: SocketAddr, token: &str, path: &str) -> Result<ProbeAnswer, String> {
    let mut stream = TcpStream::connect(addr)
        .await
        .map_err(|e| format!("cannot reach the gateway: {}", e.kind()))?;
    let request = format!(
        "GET /r/{token}{path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\n\
         Accept: application/json\r\nConnection: close\r\n\r\n"
    );
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|e| format!("write failed: {}", e.kind()))?;
    let mut raw: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 8192];
    let mut body_deadline = None;
    while raw.len() < MAX_PROBE_BYTES {
        let read = stream.read(&mut chunk);
        let read = match body_deadline {
            Some(deadline) => match tokio::time::timeout_at(deadline, read).await {
                Ok(read) => read,
                Err(_elapsed) => break,
            },
            None => read.await,
        };
        let n = match read {
            Ok(0) => break,
            Ok(n) => n,
            // A reset after the head still leaves a usable status.
            Err(_) if body_deadline.is_some() => break,
            Err(e) => return Err(format!("read failed: {}", e.kind())),
        };
        let room = MAX_PROBE_BYTES - raw.len();
        raw.extend_from_slice(&chunk[..n.min(room)]);
        if body_deadline.is_none() && head_end(&raw).is_some() {
            body_deadline = Some(tokio::time::Instant::now() + PROBE_BODY_TIMEOUT);
        }
    }
    parse_answer(&raw)
}

/// Offset just past the blank line that ends the head.
fn head_end(raw: &[u8]) -> Option<usize> {
    raw.windows(4).position(|w| w == b"\r\n\r\n").map(|i| i + 4)
}

/// The status, version header and model list of a raw HTTP/1.1 answer (the
/// body may be cut short).
fn parse_answer(raw: &[u8]) -> Result<ProbeAnswer, String> {
    let (head, body) = raw.split_at(head_end(raw).unwrap_or(raw.len()));
    let head = String::from_utf8_lossy(head);
    let mut lines = head.lines();
    let status = lines
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| "the gateway sent no HTTP status".to_owned())?;
    let (mut chunked, mut length, mut proxy_version) = (false, None, None);
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let value = value.trim();
        match name.trim().to_ascii_lowercase().as_str() {
            "content-length" => length = value.parse::<usize>().ok(),
            "transfer-encoding" => chunked = value.to_ascii_lowercase().contains("chunked"),
            "x-cpa-version" => {
                proxy_version = Some(value.chars().take(32).collect::<String>())
                    .filter(|v| !v.is_empty() && v.chars().all(|c| c.is_ascii_graphic()));
            }
            _ => {}
        }
    }
    let body = if chunked {
        std::borrow::Cow::Owned(dechunk(body))
    } else {
        std::borrow::Cow::Borrowed(&body[..length.map_or(body.len(), |n| n.min(body.len()))])
    };
    let mut answer = ProbeAnswer {
        status,
        proxy_version,
        ..ProbeAnswer::default()
    };
    if (200..300).contains(&status) {
        (answer.models, answer.models_total) = model_ids(&body);
    } else if matches!(status, 502 | 504) {
        answer.gateway_code = gateway_code(&body);
    }
    Ok(answer)
}

/// The payload of a `Transfer-Encoding: chunked` body; a truncated body
/// yields what arrived.
fn dechunk(mut rest: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    while let Some(eol) = rest.windows(2).position(|w| w == b"\r\n") {
        let size = String::from_utf8_lossy(&rest[..eol]);
        let size = size.split(';').next().unwrap_or_default().trim();
        let Ok(size) = usize::from_str_radix(size, 16) else {
            break;
        };
        rest = &rest[eol + 2..];
        if size == 0 {
            break;
        }
        let take = size.min(rest.len());
        out.extend_from_slice(&rest[..take]);
        rest = rest.get(take + 2..).unwrap_or_default();
    }
    out
}

/// One entry of a model list: `{"id": ..}` (`OpenAI`, Anthropic,
/// `CLIProxyAPI`) or `{"name": ..}`; anything else is skipped.
#[derive(Deserialize)]
#[serde(untagged)]
enum ModelEntry {
    Object {
        id: Option<String>,
        name: Option<String>,
    },
    Other(serde::de::IgnoredAny),
}

impl ModelEntry {
    fn into_id(self) -> Option<String> {
        match self {
            Self::Object { id, name } => id.or(name).filter(|id| !id.is_empty()),
            Self::Other(_) => None,
        }
    }
}

/// `{"data": [..]}` or `{"models": [..]}`.
#[derive(Deserialize)]
struct ModelList {
    #[serde(default)]
    data: Vec<ModelEntry>,
    #[serde(default)]
    models: Vec<ModelEntry>,
}

/// The first [`MAX_TEST_MODELS`] model ids of a list body and how many it
/// holds; empty for a body that is not such a list.
fn model_ids(body: &[u8]) -> (Vec<String>, u64) {
    let Ok(list) = serde_json::from_slice::<ModelList>(body) else {
        return (Vec::new(), 0);
    };
    let entries = if list.data.is_empty() {
        list.models
    } else {
        list.data
    };
    let mut total = 0u64;
    let mut ids = Vec::new();
    for id in entries.into_iter().filter_map(ModelEntry::into_id) {
        total += 1;
        if ids.len() < MAX_TEST_MODELS {
            ids.push(id);
        }
    }
    (ids, total)
}

/// `error.code` of an answer the gateway itself made (`error.type` is
/// `fleet_gateway_error`); `None` for an upstream's body.
fn gateway_code(body: &[u8]) -> Option<String> {
    #[derive(Deserialize)]
    struct Envelope {
        error: Fault,
    }
    #[derive(Deserialize)]
    struct Fault {
        r#type: Option<String>,
        code: Option<String>,
    }
    let Envelope { error } = serde_json::from_slice(body).ok()?;
    error
        .code
        .filter(|_| error.r#type.as_deref() == Some("fleet_gateway_error"))
}

// -- account-proxy attribution ---------------------------------------------

/// `auth_index` of an `X-CPA-TRACE-ID` value (`<14 digits>-<hex>-<request>`).
fn parse_trace(header: &str) -> Option<String> {
    let rest = header.trim().get(15..).filter(|_| {
        let h = header.trim();
        h.as_bytes().get(14) == Some(&b'-') && h.as_bytes()[..14].iter().all(u8::is_ascii_digit)
    })?;
    let (index, request) = rest.split_once('-')?;
    (!index.is_empty() && index.bytes().all(|b| b.is_ascii_hexdigit()) && !request.is_empty())
        .then(|| index.to_ascii_lowercase())
}

/// What the tracker noticed about a response.
#[derive(Debug, PartialEq, Eq)]
enum Observed {
    /// The latest turn request was served by another account.
    Switched { from: String, to: String },
    /// The proxy reports a version older than 8 (`X-CPA-VERSION`).
    OldProxy(String),
}

/// Structured gateway observations, delivered through the session actor.
#[derive(Debug)]
pub enum RouteEvent {
    /// Warning about proxy health.
    Notice(Notice),
    /// Original timestamp and full ids of a proxy move.
    Transition(fleet_core::event::AccountTransition),
}

impl Observed {
    fn into_event(self, connection: &str) -> RouteEvent {
        match self {
            Self::Switched { from, to } => {
                RouteEvent::Transition(fleet_core::event::AccountTransition {
                    at: fleet_core::Timestamp::now(),
                    first_at: None,
                    count: 1,
                    connection: connection.to_owned(),
                    from,
                    to,
                    from_label: None,
                    to_label: None,
                })
            }
            Self::OldProxy(version) => RouteEvent::Notice(Notice {
                severity: Severity::Warning,
                code: "account_proxy_version".into(),
                message: format!(
                    "the account proxy `{connection}` reports version {version}; fleet expects CLIProxyAPI 8 or newer"
                ),
                limit: None,
                compaction: None,
            }),
        }
    }
}

/// Sessions whose accounts are remembered when `RoutingConfig::tracked_sessions`
/// is unset. Live sessions are bounded by `max_live_sessions` (256 by
/// default); fleetd sizes the tracker at twice that, at least this.
pub const DEFAULT_TRACKED_SESSIONS: usize = 4096;

/// How many sessions the account-proxy tracker remembers: `explicit` (`[gateway]
/// tracked_sessions`) when it is at least twice `max_live_sessions`, else twice
/// that; without an explicit value, at least [`DEFAULT_TRACKED_SESSIONS`]. An
/// explicit larger setting is never shrunk. The one rule fleetd and the kernel
/// share.
#[must_use]
pub fn tracked_sessions_for(explicit: Option<usize>, max_live_sessions: u32) -> usize {
    let live = usize::try_from(max_live_sessions)
        .unwrap_or(usize::MAX)
        .saturating_mul(2);
    match explicit {
        Some(n) => n.max(live),
        None => live.max(DEFAULT_TRACKED_SESSIONS),
    }
}

/// Most accounts remembered per session (least recently used out). A chat
/// that touched more than this many accounts keeps its current account and
/// the most recent ones.
const MAX_ACCOUNTS_PER_SESSION: usize = 16;

#[derive(Debug)]
struct Record {
    connection: Option<String>,
    dropped: u64,
    last: Option<String>,
    /// The latest turn response (by when its request was sent), whatever its
    /// status: the account a stopped turn ran on.
    turn: Option<TurnAccount>,
    /// The session's account for its quota: the latest successful turn
    /// response, or any turn response without a valid trace header (the
    /// account is then unknown). Unlike `last`, never an older request's,
    /// and never the stored account a resume seeds.
    current: Option<TurnAccount>,
    /// When `current`'s account last changed.
    current_since: Option<Instant>,
    /// The route registration (`RouteEntry::seq`) the session runs on: only
    /// its answers set `turn` and `current`, never a retired route's late
    /// answer.
    route_seq: u64,
    /// Responses per proxy account; bounded by [`MAX_ACCOUNTS_PER_SESSION`].
    accounts: lru::Lru<String, u64>,
    version: Option<String>,
}

impl Record {
    fn new() -> Self {
        Self {
            connection: None,
            dropped: 0,
            last: None,
            turn: None,
            current: None,
            current_since: None,
            route_seq: 0,
            accounts: lru::Lru::new(MAX_ACCOUNTS_PER_SESSION),
            version: None,
        }
    }
}

/// The account a turn response named, and when its request was sent.
#[derive(Debug, Clone)]
struct TurnAccount {
    /// `None`: no valid `X-CPA-TRACE-ID`, so the account is unknown.
    index: Option<String>,
    sent: Instant,
}

impl Record {
    /// Sets `current` from a response to a request sent at `sent`, unless a
    /// newer request's response already did.
    fn set_current(&mut self, index: Option<String>, sent: Instant) {
        if self.current.as_ref().is_some_and(|c| c.sent > sent) {
            return;
        }
        if self.current.as_ref().is_none_or(|c| c.index != index) {
            self.current_since = Some(Instant::now());
        }
        self.current = Some(TurnAccount { index, sent });
    }
}

#[derive(Debug)]
struct TrackerState {
    sessions: lru::Lru<SessionId, Record>,
    /// Proxy version already warned about, per connection: the warning is
    /// about the proxy, not the session that happened to see it first.
    warned: HashMap<CompactString, String>,
}

/// Which proxy accounts served each session, from `X-CPA-TRACE-ID`.
///
/// A bounded O(1) LRU of sessions ([`DEFAULT_TRACKED_SESSIONS`], sized to at
/// least `max_live_sessions`): a lookup or update never scans. A session whose
/// route is dropped is *retired* ([`Tracker::retire`]): it stays readable (a
/// resumed session can still be told it moved accounts, so this survives
/// park/resume) but is first in line for eviction, so stopped sessions never
/// push live ones out. Does not survive a daemon restart.
#[derive(Debug)]
struct Tracker {
    inner: Mutex<TrackerState>,
}

impl Default for Tracker {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_TRACKED_SESSIONS)
    }
}

/// A session's accounts, most responses first.
struct AccountsSnapshot {
    dropped: u64,
    version: Option<String>,
    accounts: Vec<RouteAccount>,
}

impl Tracker {
    fn with_capacity(sessions: usize) -> Self {
        Self {
            inner: Mutex::new(TrackerState {
                sessions: lru::Lru::new(sessions),
                warned: HashMap::new(),
            }),
        }
    }

    fn seed(&self, session: SessionId, connection: &str, last: Option<String>, seq: u64) {
        let mut guard = self.inner.lock();
        let record = guard.sessions.touch_or_insert_with(session, Record::new);
        if record.connection.as_deref() != Some(connection) {
            *record = Record::new();
            record.connection = Some(connection.to_owned());
        }
        record.route_seq = seq;
        if let Some(last) = last {
            record.accounts.touch_or_insert_with(last.clone(), || 0);
            // Not the quota's `current`: a stored account may be older than a
            // live one, or than an answer that made it unknown (even one the
            // tracker has since evicted). Only a traced answer sets it.
            record.last = Some(last);
        }
    }

    fn dropped(&self, session: SessionId) {
        let mut guard = self.inner.lock();
        let record = guard.sessions.touch_or_insert_with(session, Record::new);
        record.dropped = record.dropped.saturating_add(1);
    }

    /// Records one response of route registration `seq`. Only a successful
    /// turn request (`moves_chat`) changes the session's current account: a
    /// token count or a failed attempt is counted but the proxy may answer it
    /// from another account without the chat moving. An answer from an older
    /// registration than the record's changes nothing, also when that route
    /// was on another connection. Callers check the active route first
    /// ([`RouteTable::observe`]).
    fn record(
        &self,
        session: SessionId,
        connection: &str,
        seq: u64,
        trace: Option<&str>,
        version: Option<&str>,
        moves_chat: bool,
    ) -> Vec<Observed> {
        let mut out = Vec::new();
        let mut guard = self.inner.lock();
        let TrackerState { sessions, warned } = &mut *guard;
        let record = sessions.touch_or_insert_with(session, || Record {
            route_seq: seq,
            ..Record::new()
        });
        // An older registration's answer changes nothing; a newer one's
        // takes the record (one re-created without it, e.g. by `dropped`).
        if record.route_seq > seq {
            return out;
        }
        record.route_seq = seq;
        if record.connection.as_deref() != Some(connection) {
            *record = Record {
                route_seq: seq,
                connection: Some(connection.to_owned()),
                ..Record::new()
            };
        }
        if let Some(version) = version {
            if record.version.as_deref() != Some(version) {
                record.version = Some(version.to_owned());
            }
            let major = version
                .trim_start_matches('v')
                .split(|c: char| !c.is_ascii_digit())
                .next()
                .and_then(|m| m.parse::<u32>().ok());
            if major.is_some_and(|m| m < 8)
                && warned.get(connection).map(String::as_str) != Some(version)
            {
                warned.insert(CompactString::from(connection), version.to_owned());
                tracing::warn!(
                    connection,
                    version,
                    "the account proxy is older than CLIProxyAPI 8"
                );
                out.push(Observed::OldProxy(version.to_owned()));
            }
        }
        let Some(index) = trace.and_then(parse_trace) else {
            return out;
        };
        *record.accounts.touch_or_insert_with(index.clone(), || 0) += 1;
        if moves_chat {
            let previous = record.last.replace(index.clone());
            if let Some(from) = previous.filter(|p| *p != index) {
                out.push(Observed::Switched { from, to: index });
            }
        }
        out
    }

    /// The session's route is gone: keep what is known (the session may
    /// resume) but make it the first to be evicted.
    fn retire(&self, session: SessionId) {
        self.inner.lock().sessions.demote(&session);
    }

    /// The proxy account serving `session` on `connection` (see
    /// `Record::current`), and since when. Never another account of the pool:
    /// `None` until one is known, after an answer without a valid trace
    /// header, and when the session runs on another connection.
    fn serving(&self, session: SessionId, connection: &str) -> Option<(String, Instant)> {
        self.with_serving(session, connection, |serving| {
            serving.map(|(index, since, _)| (index.to_owned(), since))
        })
    }

    /// Runs `apply` under the tracker lock so the serving account cannot move.
    fn with_serving<T>(
        &self,
        session: SessionId,
        connection: &str,
        apply: impl FnOnce(Option<(&str, Instant, u64)>) -> T,
    ) -> T {
        let guard = self.inner.lock();
        let serving = guard.sessions.peek(&session).and_then(|record| {
            if record.connection.as_deref() != Some(connection) {
                return None;
            }
            let index = record.current.as_ref()?.index.as_deref()?;
            Some((index, record.current_since?, record.route_seq))
        });
        apply(serving)
    }

    /// Notes what the answer (`status`) to a turn request of `session` sent
    /// at `started` on route registration `seq` says of its account; an
    /// answer to an older request, or from a retired route (another `seq`),
    /// replaces nothing. Without a valid trace header the account is
    /// unknown. Called after [`Tracker::record`], which keeps the record on
    /// `connection`.
    fn turn_response(
        &self,
        session: SessionId,
        connection: &str,
        seq: u64,
        trace: Option<&str>,
        status: u16,
        started: Instant,
    ) {
        let index = trace.and_then(parse_trace);
        let mut guard = self.inner.lock();
        let Some(record) = guard.sessions.peek_mut(&session) else {
            return;
        };
        if record.connection.as_deref() != Some(connection) || record.route_seq != seq {
            return;
        }
        if record.turn.as_ref().is_none_or(|t| t.sent <= started) {
            record.turn = Some(TurnAccount {
                index: index.clone(),
                sent: started,
            });
        }
        // A success moves the chat; an unknown account is unknown either way.
        if (200..300).contains(&status) || index.is_none() {
            record.set_current(index, started);
        }
    }

    /// The account of `session`'s latest turn request on `connection` sent
    /// at or after `since`; `None` when it sent none.
    fn turn_account(&self, session: SessionId, connection: &str, since: Instant) -> Option<String> {
        let guard = self.inner.lock();
        let record = guard.sessions.peek(&session)?;
        if record.connection.as_deref() != Some(connection) {
            return None;
        }
        record
            .turn
            .as_ref()
            .filter(|t| t.sent >= since)?
            .index
            .clone()
    }

    fn snapshot(&self, session: SessionId) -> Option<AccountsSnapshot> {
        let guard = self.inner.lock();
        let record = guard.sessions.peek(&session)?;
        let mut accounts: Vec<RouteAccount> = record
            .accounts
            .iter()
            .map(|(index, responses)| RouteAccount {
                auth_index: index.clone(),
                responses: *responses,
                current: record.last.as_deref() == Some(index),
            })
            .collect();
        accounts.sort_by(|a, b| {
            b.responses
                .cmp(&a.responses)
                .then(a.auth_index.cmp(&b.auth_index))
        });
        Some(AccountsSnapshot {
            dropped: record.dropped,
            version: record.version.clone(),
            accounts,
        })
    }
}

// -- credentials ----------------------------------------------------------

#[derive(Debug, Clone, Copy)]
enum CredentialKind {
    Bearer,
    XApiKey,
    XGoogApiKey,
}

/// The gateway's credential for a route: re-resolved from the secret store on
/// every request. A failed read falls back to the last value that worked (a
/// hiccup in the keychain must not take running sessions down), and the
/// generation changes whenever the value does. Availability changes are
/// logged when they happen, not once per request.
struct SecretCredential {
    secrets: Arc<SecretStore>,
    reference: SecretRef,
    kind: CredentialKind,
    last: Mutex<Option<(Secret, u64)>>,
    health: Health,
}

impl SecretCredential {
    fn new(secrets: Arc<SecretStore>, reference: SecretRef, kind: CredentialKind) -> Self {
        Self {
            secrets,
            reference,
            kind,
            last: Mutex::new(None),
            health: Health::default(),
        }
    }

    fn credential(&self, secret: Secret) -> Credential {
        match self.kind {
            CredentialKind::Bearer => Credential::Bearer(secret),
            CredentialKind::XApiKey => Credential::x_api_key(secret),
            CredentialKind::XGoogApiKey => Credential::ApiKey {
                header: HeaderName::from_static("x-goog-api-key"),
                value: secret,
            },
        }
    }
}

#[async_trait]
impl CredentialSource for SecretCredential {
    /// A route with a secret must not fall back to unauthenticated requests.
    fn required(&self) -> bool {
        true
    }

    async fn current(&self) -> Option<(Credential, u64)> {
        let resolved = self.secrets.resolve(&self.reference).await;
        match self.health.observe(resolved.is_ok()) {
            Some(Transition::Failed) => {
                let error = resolved.as_ref().err().map(ToString::to_string);
                tracing::warn!(
                    error = error.as_deref().unwrap_or_default(),
                    "route credential could not be read; using the last good value if there is one"
                );
            }
            Some(Transition::Recovered) => tracing::info!("route credential is readable again"),
            None => {}
        }
        if let Ok(secret) = resolved {
            let generation = {
                let mut last = self.last.lock();
                let generation = match &*last {
                    Some((previous, g)) if *previous == secret => *g,
                    Some((_, g)) => g + 1,
                    None => 1,
                };
                *last = Some((secret.clone(), generation));
                generation
            };
            Some((self.credential(secret), generation))
        } else {
            let last = self.last.lock().clone();
            last.map(|(secret, g)| (self.credential(secret), g))
        }
    }
}

// -- validation -----------------------------------------------------------

pub(crate) fn is_antigravity(harness: &HarnessRef) -> bool {
    harness.kind == HarnessKind::Acp && harness.agent.as_deref() == Some("antigravity")
}

pub(crate) fn check_agent_launch(
    config: &crate::DaemonConfig,
    harness: &HarnessRef,
    origin: crate::ctx::OpenOrigin,
) -> ServiceResult<()> {
    if origin != crate::ctx::OpenOrigin::Person
        && !config.antigravity_delegates
        && is_antigravity(harness)
    {
        return Err(ServiceError::new(
            fleet_protocol::ErrorCode::Unauthorized,
            "Non-person Antigravity launches are disabled by [antigravity] delegates = false.",
        )
        .unsent(crate::error::UnsentCause::AntigravityLaunchDisabled));
    }
    Ok(())
}

fn gemini_model_key(selector: &str) -> Option<&str> {
    let key = selector.strip_prefix("models/").unwrap_or(selector);
    (!key.is_empty()
        && key.len() <= MAX_GEMINI_LIMIT_MODEL_BYTES
        && !matches!(key, "." | "..")
        && key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')))
    .then_some(key)
}

fn check_known_api(profile: &EndpointProfile) -> ServiceResult<()> {
    if profile.api == EndpointApi::Unknown {
        return Err(ServiceError::invalid("unsupported endpoint API"));
    }
    Ok(())
}

/// Whether `profile`'s wire API suits `harness`.
fn check_suits(profile: &EndpointProfile, harness: &HarnessRef) -> ServiceResult<()> {
    check_known_api(profile)?;
    if is_antigravity(harness) && profile.via != EndpointVia::Gateway {
        return Err(ServiceError::invalid(
            "Antigravity endpoints require gateway routing",
        ));
    }
    let ri = harness.kind == HarnessKind::Acp && harness.agent.as_deref() == Some("ri");
    match wanted_apis(harness) {
        Some(apis) if !apis.contains(&profile.api) => Err(ServiceError::invalid(format!(
            "endpoint `{}` speaks {:?}, which {:?} sessions cannot use",
            profile.name, profile.api, harness.kind
        ))),
        _ if ri && profile.via == EndpointVia::Direct && !profile.headers.is_empty() => {
            Err(ServiceError::invalid(
                "ri requires a gateway route for OpenAI Chat endpoints with static headers.",
            ))
        }
        _ => Ok(()),
    }
}

/// Whether a session moving to `harness` keeps `profile`: a positive match
/// only, so an agent whose API fleet does not know never gets another
/// harness's profile (and its credential).
fn keeps_for(profile: &EndpointProfile, harness: &HarnessRef) -> bool {
    check_suits(profile, harness).is_ok()
        && wanted_apis(harness).is_some_and(|apis| apis.contains(&profile.api))
}

/// The wire APIs `harness` speaks; `None` when fleet does not know (an ACP
/// agent it has no table for, the fake harness).
fn wanted_apis(harness: &HarnessRef) -> Option<&'static [EndpointApi]> {
    match harness.kind {
        HarnessKind::Claude => Some(&[EndpointApi::Anthropic]),
        HarnessKind::Codex => Some(&[EndpointApi::OpenAiResponses, EndpointApi::OpenAiChat]),
        HarnessKind::Acp => match harness.agent.as_deref() {
            Some("claude-acp") => Some(&[EndpointApi::Anthropic]),
            Some("codex-acp") => Some(&[EndpointApi::OpenAiResponses, EndpointApi::OpenAiChat]),
            Some("antigravity") => Some(&[EndpointApi::Gemini]),
            Some("ri") => Some(&[EndpointApi::OpenAiChat]),
            _ => None,
        },
        HarnessKind::Fake => None,
    }
}

/// Why a plain-http base URL to another machine is refused.
const PLAIN_HTTP_OFF_BOX: &str = "plain-http base URLs must point to a loopback host (the credential would cross the network in clear text); use https://";

/// `base_url` parses and is plain http to a host that is not loopback.
fn plain_http_off_box(base_url: &str) -> bool {
    parse_base_url(base_url).is_ok_and(|url| !url.https && !url.loopback)
}

/// Checks everything about a profile that does not need the network.
///
/// # Errors
///
/// `InvalidRequest` with the first problem found.
pub fn validate_profile(profile: &EndpointProfile) -> ServiceResult<()> {
    validate_profile_with(profile, false)
}

/// Checks `profile` using host-native write rules for `file:` references.
///
/// # Errors
///
/// `InvalidRequest` with the first problem found.
pub fn validate_profile_for_write(profile: &EndpointProfile) -> ServiceResult<()> {
    validate_profile_with(profile, true)
}

fn validate_profile_with(profile: &EndpointProfile, write: bool) -> ServiceResult<()> {
    check_known_api(profile)?;
    let name = profile.name.as_str();
    let name_ok = (1..=64).contains(&name.len())
        && name.starts_with(|c: char| c.is_ascii_alphanumeric())
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    if !name_ok {
        return Err(ServiceError::invalid(
            "name must be 1-64 characters of letters, digits, `.`, `_` or `-`, starting with a letter or digit",
        ));
    }
    parse_base_url(&profile.base_url).map_err(ServiceError::invalid)?;
    match &profile.auth {
        EndpointAuth::None => {}
        EndpointAuth::Bearer { secret } | EndpointAuth::ApiKey { secret } => {
            let parsed = if write {
                SecretSource::parse_for_write(secret)
            } else {
                SecretSource::parse_stored(secret)
            };
            parsed.map_err(|e| ServiceError::invalid(e.to_string()))?;
        }
    }
    validate_gateway_env_name(gateway_credential_env(profile))?;
    for (header, value) in &profile.headers {
        if HeaderName::from_bytes(header.as_bytes()).is_err() {
            return Err(ServiceError::invalid(format!(
                "invalid header name `{header}`"
            )));
        }
        if HeaderValue::from_str(value).is_err() {
            return Err(ServiceError::invalid(format!(
                "invalid value for header `{header}`"
            )));
        }
    }
    for (from, to) in &profile.model_map {
        if from.is_empty() || to.is_empty() {
            return Err(ServiceError::invalid("model_map entries must not be empty"));
        }
    }
    // Gateway or direct, the credential would cross the network in clear
    // text. Checked last: the start-up skip of an old `direct` profile
    // relies on every other check having passed.
    if plain_http_off_box(&profile.base_url) {
        return Err(ServiceError::invalid(PLAIN_HTTP_OFF_BOX));
    }
    Ok(())
}

/// The URL a management-key request goes to, for an `[[account_proxy]]
/// url` (no trailing `/`): `https://`, or `http://` only to a loopback
/// address (`fleet_gateway::loopback_address`: 127.0.0.0/8, `::1`, or the
/// name `localhost`). The URL is kept, so the `Host` header is the
/// configured one; over plain http the probe connects to the pinned address
/// itself (`localhost` is `127.0.0.1`, never looked up), as a gateway route
/// does. Every management-key request uses this URL.
///
/// # Errors
///
/// Why the key must not go there.
pub(crate) fn check_management_url(url: &str) -> Result<String, String> {
    let base = parse_base_url(url)?;
    let url = url.trim_end_matches('/');
    if base.https {
        return Ok(url.to_owned());
    }
    let loopback = url
        .parse::<http::Uri>()
        .ok()
        .and_then(|uri| fleet_gateway::loopback_address(uri.authority()?.host()));
    match loopback {
        Some(_) => Ok(url.to_owned()),
        None => Err(
            "the account proxy URL must use https://, or http:// only to a loopback \
             address (127.0.0.0/8, ::1, localhost); the management key is not sent"
                .to_owned(),
        ),
    }
}

#[derive(Debug, PartialEq, Eq)]
struct BaseUrl {
    https: bool,
    loopback: bool,
}

/// `http(s)://host[:port][/path]` without userinfo, query or fragment.
fn parse_base_url(raw: &str) -> Result<BaseUrl, String> {
    // The scheme is case-insensitive (RFC 3986 3.1).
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
        return Err("base_url must start with http:// or https://".to_owned());
    };
    if raw.contains(|c: char| c.is_whitespace() || c.is_control()) {
        return Err("base_url must not contain whitespace".to_owned());
    }
    let authority = rest.split('/').next().unwrap_or_default();
    if authority.is_empty() {
        return Err("base_url has no host".to_owned());
    }
    if authority.contains('@') {
        return Err(
            "base_url must not contain credentials; use `auth` with a secret reference".to_owned(),
        );
    }
    if raw.contains(['?', '#']) {
        return Err("base_url must not contain a query or fragment".to_owned());
    }
    let host = match authority.strip_prefix('[') {
        // A bracketed host is an IPv6 literal, never a name.
        Some(v6) => {
            let v6 = v6.split(']').next().unwrap_or_default();
            if v6.parse::<std::net::Ipv6Addr>().is_err() {
                return Err("base_url: a bracketed host must be an IPv6 address".to_owned());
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
        return Err("base_url has no host".to_owned());
    }
    // A stated port must be a port: never read as absent.
    fleet_gateway::explicit_port(authority).map_err(|why| format!("base_url: {why}"))?;
    let loopback = host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    Ok(BaseUrl { https, loopback })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_tempdir as tempfile;

    fn startup_proxy_config() -> AccountProxyConfig {
        AccountProxyConfig {
            name: "configured".into(),
            url: "http://127.0.0.1:9".into(),
            client_key: Some(SecretRef("env:OPENAI_FLEET_TEST_CONFIGURED_PROXY".into())),
            management_key: None,
            keep_chat_on_one_account: true,
            claude: false,
            codex: false,
        }
    }

    fn startup_config_endpoint(name: &str) -> EndpointConfig {
        EndpointConfig {
            name: name.into(),
            api: EndpointApi::OpenAiChat,
            base_url: "http://127.0.0.1:9".into(),
            auth: EndpointAuth::None,
            headers: BTreeMap::new(),
            model_map: BTreeMap::new(),
            compat: EndpointCompat::default(),
            via: EndpointVia::Direct,
        }
    }

    #[cfg(unix)]
    mod provider_environment {
        use super::*;
        use std::os::unix::fs::PermissionsExt as _;

        use fleet_harness::{HarnessDriver, SessionSpec};
        use fleet_harness_acp::{AcpAgentConfig, AcpDriver, AcpDriverConfig};
        use fleet_harness_claude::{ClaudeConfig, ClaudeDriver};
        use fleet_harness_codex::{CodexConfig, CodexDriver};

        const CHILD: &str = "FLEET_TEST_SYNTHETIC_PROXY_CHILD";
        const UNRELATED: &str = "FLEET_TEST_SYNTHETIC_UNRELATED";

        #[tokio::test]
        async fn codex() {
            check("codex").await;
        }
        #[tokio::test]
        async fn codex_explicit() {
            check("codex_explicit").await;
        }
        #[tokio::test]
        async fn claude_session() {
            check("claude_session").await;
        }
        #[tokio::test]
        async fn claude_help() {
            check("claude_help").await;
        }
        #[tokio::test]
        async fn acp() {
            check("acp").await;
        }
        #[tokio::test]
        async fn acp_explicit() {
            check("acp_explicit").await;
        }

        async fn check(case: &str) {
            let prefix = if case.starts_with("claude") {
                "ANTHROPIC"
            } else {
                "OPENAI"
            };
            let client = format!("{prefix}_FLEET_TEST_SYNTHETIC_CLIENT");
            let management = format!("{prefix}_FLEET_TEST_SYNTHETIC_MANAGEMENT");
            let home = tempfile::tempdir().unwrap();
            if std::env::var(CHILD).as_deref() != Ok(case) {
                let status = tokio::process::Command::new(std::env::current_exe().unwrap())
                    .arg("--exact")
                    .arg(std::thread::current().name().expect("named test thread"))
                    .env_clear()
                    .env("PATH", "/usr/bin:/bin")
                    .env("HOME", home.path())
                    .env(CHILD, case)
                    .env(&client, "synthetic-inherited")
                    .env(&management, "synthetic-inherited")
                    .env(UNRELATED, "synthetic-unrelated")
                    .status()
                    .await
                    .unwrap();
                assert!(status.success());
                return;
            }
            for configured in [false, true] {
                let root = tempfile::tempdir().unwrap();
                let binary = root.path().join("recorder");
                std::fs::write(&binary, format!(r#"#!/bin/sh
kind() {{ case "$1" in synthetic-inherited) printf I;; synthetic-agent) printf A;; synthetic-session) printf S;; absent) printf -;; *) printf '?';; esac; }}
printf '%s:%s:%s\n' "$(kind "${{{client}-absent}}")" "$(kind "${{{management}-absent}}")" "${{{UNRELATED}+-}}" > "$0.seen"
"#)).unwrap();
                std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
                let supervisor = fleet_proc::Supervisor::new();
                let driver: Arc<dyn HarnessDriver> = match case {
                    "codex" | "codex_explicit" => Arc::new(CodexDriver::with_supervisor(
                        CodexConfig {
                            binary,
                            ..Default::default()
                        },
                        supervisor.clone(),
                    )),
                    "claude_help" | "claude_session" => Arc::new(ClaudeDriver::new(
                        ClaudeConfig {
                            binary,
                            ..Default::default()
                        },
                        supervisor.clone(),
                    )),
                    "acp" | "acp_explicit" => {
                        let mut agent = AcpAgentConfig::new("synthetic", binary)
                            .inherit_env(fleet_harness_acp::CODEX_ACP_INHERIT.iter().copied());
                        if case == "acp_explicit" {
                            agent = agent
                                .env(&client, "synthetic-agent")
                                .env(&management, "synthetic-agent");
                        }
                        Arc::new(AcpDriver::new(AcpDriverConfig::new().agent(agent)))
                    }
                    _ => unreachable!(),
                };
                let mut routing = RoutingConfig::default();
                if configured {
                    routing.account_proxies.push(AccountProxyConfig {
                        client_key: Some(SecretRef(format!("env:{client}").into())),
                        management_key: Some(SecretRef(format!("env:{management}").into())),
                        ..startup_proxy_config()
                    });
                }
                let kernel = crate::Kernel::open_with(
                    crate::Paths::new(root.path()),
                    crate::DaemonConfig::default(),
                    crate::DriverRegistry::new().with(driver.clone()),
                    supervisor,
                    routing,
                )
                .await
                .unwrap();
                if case == "claude_help" {
                    driver.models(None).await;
                } else {
                    let mut spec =
                        SessionSpec::new(SessionId::new(), driver.kind(), root.path().into());
                    if matches!(case, "acp_explicit" | "codex_explicit") {
                        spec.env
                            .push((management.clone(), Some("synthetic-session".into())));
                    }
                    let (sink, _stream) = fleet_harness::sink::channel(1);
                    assert!(driver.open(spec, sink).await.is_err());
                }
                kernel.shutdown().await;
                let expected = if case == "acp_explicit" {
                    "A:S:"
                } else if case == "codex_explicit" {
                    if configured { "-:S:" } else { "I:S:" }
                } else if configured {
                    "-:-:"
                } else {
                    "I:I:"
                };
                assert_eq!(
                    std::fs::read_to_string(root.path().join("recorder.seen"))
                        .unwrap()
                        .trim_end(),
                    expected,
                    "{case}, configured={configured}"
                );
            }
        }
    }

    #[tokio::test]
    async fn startup_records_configured_proxy_without_generated_profiles() {
        const SIBLING: &str = "FLEET_TEST_SYNTHETIC_PROXY_SIBLING";
        let home = tempfile::tempdir().unwrap();
        let kernel = crate::Kernel::open_with(
            crate::Paths::new(home.path()),
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
            RoutingConfig {
                endpoints: vec![startup_config_endpoint("configured-chat")],
                account_proxies: vec![
                    startup_proxy_config(),
                    AccountProxyConfig {
                        name: "skipped".into(),
                        client_key: Some(SecretRef(format!("env:{SIBLING}").into())),
                        management_key: Some(SecretRef("env:PATH".into())),
                        ..startup_proxy_config()
                    },
                ],
                ..RoutingConfig::default()
            },
        )
        .await
        .unwrap();
        let endpoints = &kernel.deps.endpoints;
        assert!(endpoints.proxies.is_empty());
        assert!(endpoints.table.routes.lock().is_empty());
        let names = endpoints.gateway_env_names().read().clone();
        kernel.shutdown().await;
        assert!(names.contains("OPENAI_FLEET_TEST_CONFIGURED_PROXY"));
        assert!(names.contains(SIBLING));
        assert!(!names.contains("PATH"));
    }

    #[tokio::test]
    async fn saved_proxy_address_policy() {
        const NAME: &str = "OPENAI_FLEET_TEST_SAVED_ADDRESS";
        let Ok(case) = std::env::var("FLEET_PROXY_POLICY_CASE") else {
            let mut failed = Vec::new();
            for case in ["shadow", "invalid", "required", "cache"] {
                let mut child = tokio::process::Command::new(std::env::current_exe().unwrap());
                child
                    .args(["--exact", "endpoints::tests::saved_proxy_address_policy"])
                    .env("FLEET_PROXY_POLICY_CASE", case)
                    .env_remove(NAME);
                match case {
                    "invalid" => {
                        child.env(NAME, "http://example.invalid");
                    }
                    "required" => {
                        child.env(NAME, "http://[::1]:9/r/fixture");
                    }
                    "cache" => {
                        child.env(NAME, "http://LOCALHOST:9/r/fixture");
                    }
                    _ => {}
                }
                let output = child.output().await.unwrap();
                if !output.status.success()
                    || !String::from_utf8_lossy(&output.stdout).contains("1 passed")
                {
                    failed.push(case);
                }
            }
            assert!(failed.is_empty(), "failed saved address cases: {failed:?}");
            return;
        };
        let home = tempfile::tempdir().unwrap();
        let paths = crate::Paths::new(home.path());
        let store = Store::open(&paths.db, fleet_store::StoreConfig::default()).unwrap();
        store
            .write(WriteCmd::PutKv {
                key: account_proxy::KV_CONNECTION.into(),
                value: serde_json::to_vec(&serde_json::json!({"url":format!("env:{NAME}")}))
                    .unwrap(),
            })
            .await
            .unwrap();
        if case == "cache" {
            store
                .write(WriteCmd::PutKv {
                    key: account_proxy::KV_CHECK.into(),
                    value: serde_json::to_vec(&serde_json::json!({
                        "url":format!("env:{NAME}"), "models":[{"id":"old"}],
                        "check":{"ok":true,"checked_at":1,"elapsed_ms":2}
                    }))
                    .unwrap(),
                })
                .await
                .unwrap();
        }
        store.close().await.unwrap();
        let mut routing = RoutingConfig::default();
        if case == "shadow" {
            routing.endpoints.push(startup_config_endpoint("cpa-chat"));
        }
        let kernel = crate::Kernel::open_with(
            paths,
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
            routing,
        )
        .await
        .unwrap();
        let endpoints = &kernel.deps.endpoints;
        assert!(endpoints.gateway_env_names().read().contains(NAME));
        if case == "cache" {
            assert!(endpoints.account_proxy().unwrap().check.is_none());
            assert_eq!(
                endpoints.proxy_models(HarnessKind::Claude),
                [] as [fleet_protocol::ProxyModel; 0]
            );
        } else if case == "required" {
            let harness = HarnessRef {
                kind: HarnessKind::Acp,
                agent: Some("custom".into()),
            };
            let prepare = async || {
                endpoints
                    .prepare(
                        config_profile_id("cpa-claude"),
                        &harness,
                        None,
                        Some(EndpointApi::Anthropic),
                    )
                    .await
                    .unwrap()
            };
            let active = endpoints
                .activate(prepare().await, SessionId::new(), None)
                .await
                .unwrap();
            assert!(active.route.is_some());
            let pending = prepare().await;
            assert!(!format!("{pending:?}").contains("::1"));
            endpoints.remove_account_proxy().await.unwrap();
            assert!(
                endpoints
                    .activate(pending, SessionId::new(), None)
                    .await
                    .is_err()
            );
        } else {
            assert!(endpoints.account_proxy().is_none());
        }
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn startup_records_valid_shadowed_stored_proxy() {
        const NAME: &str = "OPENAI_FLEET_TEST_SHADOWED_PROXY";
        let mut observed = Vec::new();
        for routing in [
            RoutingConfig {
                account_proxies: vec![startup_proxy_config()],
                ..RoutingConfig::default()
            },
            RoutingConfig {
                account_proxies: vec![AccountProxyConfig {
                    client_key: Some(SecretRef("env:PATH".into())),
                    ..startup_proxy_config()
                }],
                ..RoutingConfig::default()
            },
            RoutingConfig {
                endpoints: vec![startup_config_endpoint("cpa-chat")],
                ..RoutingConfig::default()
            },
        ] {
            let home = tempfile::tempdir().unwrap();
            let paths = crate::Paths::new(home.path());
            let store = Store::open(&paths.db, fleet_store::StoreConfig::default()).unwrap();
            store
                .write(WriteCmd::PutKv {
                    key: account_proxy::KV_CONNECTION.into(),
                    value: serde_json::to_vec(&serde_json::json!({
                        "url": "http://127.0.0.1:9", "key_ref": format!("env:{NAME}")
                    }))
                    .unwrap(),
                })
                .await
                .unwrap();
            store.close().await.unwrap();
            let kernel = crate::Kernel::open_with(
                paths,
                crate::DaemonConfig::default(),
                crate::DriverRegistry::new(),
                fleet_proc::Supervisor::new(),
                routing,
            )
            .await
            .unwrap();
            let endpoints = &kernel.deps.endpoints;
            assert!(endpoints.find_by_name("cpa-codex").await.unwrap().is_none());
            assert!(endpoints.table.routes.lock().is_empty());
            observed.push(endpoints.gateway_env_names().read().contains(NAME));
            kernel.shutdown().await;
        }
        assert_eq!(
            observed,
            [true, true, true],
            "config precedence, skipped config precedence, and name conflict"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn startup_policy_ignores_unreadable_and_invalid_stored_rows() {
        use std::os::unix::fs::PermissionsExt as _;

        use fleet_core::session_credential::{SESSION_CREDENTIAL_ENV, SESSION_HOME_ENV};
        use fleet_harness::endpoint::CODEX_KEY_ENV;
        use fleet_harness::{HarnessDriver as _, SessionSpec};
        use fleet_harness_codex::{CodexConfig, CodexDriver};

        const VALID: &str = "OPENAI_FLEET_TEST_VALID_STARTUP_POLICY";
        const OTHER_VALID: &str = "OPENAI_FLEET_TEST_OTHER_VALID_STARTUP_POLICY";
        let home = tempfile::tempdir().unwrap();
        let paths = crate::Paths::new(home.path());
        let store = Store::open(&paths.db, fleet_store::StoreConfig::default()).unwrap();
        let auth = |name| EndpointAuth::Bearer {
            secret: SecretRef(format!("env:{name}").into()),
        };
        let mut valid = profile("http://127.0.0.1:9", EndpointVia::Gateway);
        valid.auth = auth(VALID);
        let other_valid = EndpointProfile {
            id: EndpointId::new(),
            name: "other-valid".into(),
            auth: auth(OTHER_VALID),
            ..valid.clone()
        };
        let valid_ids = [valid.id.min(other_valid.id), valid.id.max(other_valid.id)];
        let mut malformed_id = valid_ids[0].as_bytes().to_vec();
        malformed_id.push(0);
        let invalid = EndpointProfile {
            id: EndpointId::new(),
            name: "invalid".into(),
            auth: auth(SESSION_HOME_ENV),
            ..valid.clone()
        };
        store
            .write(WriteCmd::Batch(vec![
                WriteCmd::UpsertEndpointProfile(valid),
                WriteCmd::UpsertEndpointProfile(other_valid),
                WriteCmd::UpsertEndpointProfile(invalid),
                WriteCmd::PutKv {
                    key: account_proxy::KV_CONNECTION.into(),
                    value: serde_json::to_vec(&serde_json::json!({
                        "url": "http://127.0.0.1:9", "key_ref": format!("env:{SESSION_CREDENTIAL_ENV}")
                    }))
                    .unwrap(),
                },
            ]))
            .await
            .unwrap();
        store.close().await.unwrap();
        let db = rusqlite::Connection::open(&paths.db).unwrap();
        db.execute(
            "INSERT INTO endpoint_profiles (id, name, data) VALUES (?1, 'unreadable', '{')",
            [EndpointId::new().as_bytes().as_slice()],
        )
        .unwrap();
        db.execute(
            "INSERT INTO endpoint_profiles (id, name, data) VALUES (?1, 'malformed-id', (SELECT data FROM endpoint_profiles WHERE name = 'other-valid'))",
            [malformed_id],
        )
        .unwrap();
        drop(db);

        let binary = home.path().join("fake-codex");
        let observed = home.path().join("observed");
        std::fs::write(
            &binary,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"${{{SESSION_HOME_ENV}+x}}:${{{SESSION_CREDENTIAL_ENV}+x}}:${{{CODEX_KEY_ENV}+x}}:${{{VALID}+x}}\" > '{}'\n",
                observed.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
        let supervisor = fleet_proc::Supervisor::new();
        let driver = Arc::new(CodexDriver::with_supervisor(
            CodexConfig {
                binary,
                extra_env: [
                    SESSION_HOME_ENV,
                    SESSION_CREDENTIAL_ENV,
                    CODEX_KEY_ENV,
                    VALID,
                ]
                .map(|name| (name.into(), Some("obvious-fake-value".into())))
                .into(),
                ..CodexConfig::default()
            },
            supervisor.clone(),
        ));
        let kernel = crate::Kernel::open_with(
            paths.clone(),
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new().with(driver.clone()),
            supervisor,
            RoutingConfig::default(),
        )
        .await
        .unwrap();
        let names = kernel.deps.endpoints.gateway_env_names().read().clone();
        assert!(kernel.deps.endpoints.account_proxy().is_none());
        kernel.deps.endpoints.remove_account_proxy().await.unwrap();
        let spec = SessionSpec::new(SessionId::new(), HarnessKind::Codex, home.path().into());
        let (sink, _stream) = fleet_harness::sink::channel(1);
        assert!(driver.open(spec, sink).await.is_err());
        kernel.shutdown().await;
        assert_eq!(std::fs::read_to_string(observed).unwrap(), "x:x:x:\n");
        assert_eq!(names, [VALID.into(), OTHER_VALID.into()].into());

        let db = rusqlite::Connection::open(&paths.db).unwrap();
        let mut page = Page {
            after: None,
            limit: 1,
        };
        let mut paged_ids = Vec::new();
        for _ in 0..4 {
            let profiles = endpoint_profiles::list(&db, &page).unwrap();
            paged_ids.extend(profiles.rows.into_iter().map(|profile| profile.id));
            page.after = profiles.next;
            if page.after.is_none() {
                break;
            }
        }
        assert!(page.after.is_none(), "paging must reach the end");
        assert_eq!(
            paged_ids.len(),
            3,
            "three rows hold decodable profiles and IDs"
        );
        assert!(paged_ids.contains(&valid_ids[0]) && paged_ids.contains(&valid_ids[1]));
    }

    #[tokio::test]
    async fn diagnostic_route_records_only_gateway_credentials() {
        const NAME: &str = "OPENAI_FLEET_TEST_DIAGNOSTIC_POLICY";
        let home = tempfile::tempdir().unwrap();
        let kernel = crate::Kernel::open_with(
            crate::Paths::new(home.path()),
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
            RoutingConfig::default(),
        )
        .await
        .unwrap();
        let endpoints = &kernel.deps.endpoints;
        let mut profile = profile("http://127.0.0.1:9", EndpointVia::Direct);
        profile.auth = EndpointAuth::Bearer {
            secret: SecretRef(format!("env:{NAME}").into()),
        };
        let probe = |profile: &EndpointProfile| {
            let proxy = endpoints.connection_of(profile.id);
            let id = SessionId::new();
            endpoints.route_spec(profile, id, None, NO_ROUTE_SEQUENCE, None, proxy.as_ref())
        };
        probe(&profile).unwrap();
        let direct = endpoints.gateway_env_names().read().contains(NAME);
        profile.via = EndpointVia::Gateway;
        probe(&profile).unwrap();
        let gateway = endpoints.gateway_env_names().read().contains(NAME);
        kernel.shutdown().await;
        assert_eq!((direct, gateway), (false, true));
    }

    #[tokio::test]
    async fn stored_gateway_policy_covers_pending_and_cancelled_writes() {
        const OLD: &str = "OPENAI_FLEET_TEST_OLD_POLICY";
        const NEW: &str = "OPENAI_FLEET_TEST_NEW_POLICY";
        const REJECTED: &str = "OPENAI_FLEET_TEST_REJECTED_POLICY";
        let auth = |name| EndpointAuth::Bearer {
            secret: SecretRef(format!("env:{name}").into()),
        };
        let home = tempfile::tempdir().unwrap();
        let kernel = crate::Kernel::open_with(
            crate::Paths::new(home.path()),
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
            RoutingConfig::default(),
        )
        .await
        .unwrap();
        let endpoints = &kernel.deps.endpoints;
        let store = &endpoints.store;
        let names = endpoints.gateway_env_names();
        let mut edited = profile("http://127.0.0.1:9", EndpointVia::Gateway);
        edited.auth = auth(OLD);
        endpoints.put(edited.clone()).await.unwrap();
        edited.auth = auth(NEW);

        let (entered, wait_entered) = tokio::sync::oneshot::channel();
        let entered = Mutex::new(Some(entered));
        let (release, wait_release) = std::sync::mpsc::sync_channel(1);
        let wait_release = Mutex::new(wait_release);
        let block_writer = tokio::spawn({
            let store = store.clone();
            async move {
                store
                    .write_if(WriteCmd::Batch(Vec::new()), move || {
                        entered.lock().take().unwrap().send(()).unwrap();
                        wait_release
                            .lock()
                            .recv_timeout(Duration::from_secs(10))
                            .is_ok()
                    })
                    .await
            }
        });
        wait_entered.await.unwrap();
        let mut put = Box::pin(endpoints.put(edited.clone()));
        tokio::select! {
            result = &mut put => panic!("write finished before release: {:?}", result.err()),
            queued = tokio::time::timeout(Duration::from_secs(5), async {
                while store.stats().queue_depth == 0 || !names.read().contains(NEW) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }) => queued.unwrap(),
        }
        let while_pending = names.read().clone();
        drop(put);
        release.send(()).unwrap();
        block_writer.await.unwrap().unwrap();
        store.flush().await.unwrap();
        let after_commit = {
            let _writing = endpoints.proxy_writing.lock().await;
            names.read().clone()
        };

        let mut duplicate = edited.clone();
        duplicate.id = EndpointId::new();
        duplicate.auth = auth(REJECTED);
        let error = endpoints.put(duplicate).await.unwrap_err();
        let after_rejection = names.read().clone();
        kernel.shutdown().await;
        assert_eq!(while_pending, [NEW.into(), OLD.into()].into());
        assert_eq!(after_commit, while_pending);
        assert_eq!(error.code, fleet_protocol::error::ErrorCode::Conflict);
        assert!(after_rejection.contains(REJECTED));
    }

    #[tokio::test]
    async fn codex_policy_keeps_a_removed_endpoint_name_after_the_last_route_closes() {
        use fleet_harness::{HarnessDriver as _, SessionSpec};
        use fleet_harness_codex::process::{Connector, Process, SpawnProfile};
        use fleet_harness_codex::{CodexConfig, CodexDriver, CodexError};

        const NAME: &str = "OPENAI_FLEET_TEST_ROUTE_POLICY";
        #[derive(Default)]
        struct ObservePolicy(Mutex<Vec<bool>>);

        #[async_trait::async_trait]
        impl Connector for ObservePolicy {
            async fn connect(&self, profile: &SpawnProfile) -> Result<Process, CodexError> {
                self.0.lock().push(
                    profile
                        .env()
                        .iter()
                        .any(|(name, value)| name == NAME && value.is_none()),
                );
                Err(CodexError::Launch {
                    program: "fake-app-server".into(),
                    message: "profile checked".into(),
                })
            }
        }

        let home = tempfile::tempdir().unwrap();
        let connector = Arc::new(ObservePolicy::default());
        let driver = Arc::new(CodexDriver::with_connector(
            CodexConfig::default(),
            connector.clone(),
        ));
        let kernel = crate::Kernel::open_with(
            crate::Paths::new(home.path()),
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new().with(driver.clone()),
            fleet_proc::Supervisor::new(),
            RoutingConfig::default(),
        )
        .await
        .unwrap();
        let endpoints = &kernel.deps.endpoints;
        let mut profile = profile("http://127.0.0.1:9", EndpointVia::Gateway);
        profile.auth = EndpointAuth::Bearer {
            secret: SecretRef(format!("env:{NAME}").into()),
        };
        endpoints.put(profile.clone()).await.unwrap();
        let activate = || {
            endpoints.activate(
                Prepared {
                    profile: profile.clone(),
                    address: None,
                    required: None,
                    catalog: tokio_util::sync::CancellationToken::new(),
                    base: ResolvedEndpoint {
                        name: profile.name.clone(),
                        api: profile.api,
                        base_url: profile.base_url.clone(),
                        auth: ResolvedAuth::Bearer(Secret::new("obvious-fake-value")),
                        headers: BTreeMap::new(),
                        compat: EndpointCompat::default(),
                        model_override: None,
                    },
                },
                SessionId::new(),
                None,
            )
        };
        let first = activate().await.unwrap();
        let second = activate().await.unwrap();
        let observe = || async {
            let spec = SessionSpec::new(SessionId::new(), HarnessKind::Codex, home.path().into());
            let (sink, _stream) = fleet_harness::sink::channel(1);
            assert!(driver.open(spec, sink).await.is_err());
        };

        endpoints.remove(profile.id).await.unwrap();
        observe().await;
        drop(first);
        observe().await;
        drop(second);
        observe().await;
        kernel.shutdown().await;
        assert_eq!(connector.0.lock().as_slice(), [true, true, true]);
    }

    #[tokio::test]
    async fn a_route_credential_failure_logs_no_secret_location() {
        let logs = crate::secrets::log_capture::logs();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("route-key-location-marker");
        let credential = SecretCredential::new(
            Arc::new(SecretStore::with_ttl(Duration::ZERO)),
            SecretRef(format!("file:{}", path.display()).into()),
            CredentialKind::Bearer,
        );
        assert!(credential.current().await.is_none());
        let text = logs.text();
        assert!(
            text.contains("route credential could not be read"),
            "{text}"
        );
        assert!(!text.contains("route-key-location-marker"), "{text}");
    }

    /// A handoff keeps a profile only for a harness known to speak its API.
    #[test]
    fn a_handoff_keeps_a_profile_only_on_a_known_api_match() {
        let anthropic = profile("https://api.example.com", EndpointVia::Direct);
        assert_eq!(anthropic.api, EndpointApi::Anthropic);
        let acp = |agent: &str| HarnessRef {
            kind: HarnessKind::Acp,
            agent: Some(agent.into()),
        };
        assert!(keeps_for(&anthropic, &HarnessRef::new(HarnessKind::Claude)));
        assert!(keeps_for(&anthropic, &acp("claude-acp")));
        assert!(!keeps_for(&anthropic, &acp("some-unknown-agent")));
        assert!(!keeps_for(&anthropic, &HarnessRef::new(HarnessKind::Codex)));
    }

    fn profile(base_url: &str, via: EndpointVia) -> EndpointProfile {
        EndpointProfile {
            id: EndpointId::new(),
            name: "cpa".into(),
            api: EndpointApi::Anthropic,
            base_url: base_url.into(),
            auth: EndpointAuth::None,
            headers: BTreeMap::new(),
            model_map: BTreeMap::new(),
            compat: EndpointCompat::default(),
            via,
        }
    }

    #[test]
    fn urls_are_checked() {
        for ok in [
            "http://127.0.0.1:8317",
            "https://api.anthropic.com",
            "https://example.com/v1",
            "http://localhost:9/x/y",
            "http://[::1]:8317",
        ] {
            assert!(
                validate_profile(&profile(ok, EndpointVia::Gateway)).is_ok(),
                "{ok}"
            );
        }
        for bad in [
            "",
            "ftp://x",
            "127.0.0.1:8317",
            "http://",
            "http://user:pw@host",
            "https://host/p?q=1",
            "https://host/#f",
            "https://ho st",
        ] {
            assert!(
                validate_profile(&profile(bad, EndpointVia::Gateway)).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn plain_http_off_box_is_refused_for_every_mode() {
        let remote = "http://gw.internal:8080";
        for via in [EndpointVia::Gateway, EndpointVia::Direct] {
            let err = validate_profile(&profile(remote, via)).unwrap_err();
            assert!(
                err.message.contains("plain-http"),
                "{via:?}: {}",
                err.message
            );
            assert!(!err.message.contains("direct"), "{}", err.message);
        }
        validate_profile(&profile("http://127.0.0.1:1", EndpointVia::Direct)).unwrap();
        validate_profile(&profile("https://gw.internal:8443", EndpointVia::Direct)).unwrap();
        // A stated port must be a port.
        let err =
            validate_profile(&profile("http://127.0.0.1:65536", EndpointVia::Direct)).unwrap_err();
        assert!(err.message.contains("port"), "{}", err.message);
    }

    #[test]
    fn names_auth_and_headers_are_checked() {
        let mut p = profile("http://127.0.0.1:1", EndpointVia::Direct);
        p.name = "has space".into();
        assert!(validate_profile(&p).is_err());
        p.name = "ok.name-1_x".into();
        validate_profile(&p).unwrap();
        p.auth = EndpointAuth::Bearer {
            secret: SecretRef("vault:nope".into()),
        };
        assert!(validate_profile(&p).unwrap_err().message.contains("secret"));
        p.auth = EndpointAuth::Bearer {
            secret: SecretRef("env:CPA_KEY".into()),
        };
        validate_profile(&p).unwrap();
        p.headers.insert("bad header".into(), "v".into());
        assert!(validate_profile(&p).is_err());
        p.headers.clear();
        p.headers.insert("X-Ok".into(), "line\nbreak".into());
        assert!(validate_profile(&p).is_err());
    }

    #[cfg(windows)]
    #[test]
    fn windows_profile_file_reference_write_and_load_rules() {
        let with_file = |raw: &str| {
            let mut p = profile("http://127.0.0.1:1", EndpointVia::Direct);
            p.auth = EndpointAuth::Bearer {
                secret: SecretRef(raw.into()),
            };
            p
        };
        for ok in [
            r"file:C:\tokens\tok",
            "file:C:/tokens/tok",
            r"file:~\sub\tok",
            "file:~/sub/tok",
        ] {
            assert!(validate_profile(&with_file(ok)).is_ok(), "{ok}");
            assert!(validate_profile_for_write(&with_file(ok)).is_ok(), "{ok}");
        }
        for stored in ["file:/etc/tok", "file://?/C:/tokens/tok"] {
            assert!(validate_profile(&with_file(stored)).is_ok(), "{stored}");
            assert!(
                validate_profile_for_write(&with_file(stored)).is_err(),
                "{stored}"
            );
        }
        for stored_unusable in [
            "file://127.0.0.1/share/tok",
            "file://?/UNC/127.0.0.1/share/tok",
            "file:~///127.0.0.1/share/tok",
            "file://./pipe/x",
            r"file:~/C:\x",
            "file:~/../x",
            "file:~/",
        ] {
            assert!(
                validate_profile(&with_file(stored_unusable)).is_ok(),
                "{stored_unusable}"
            );
            assert!(
                validate_profile_for_write(&with_file(stored_unusable)).is_err(),
                "{stored_unusable}"
            );
            assert!(
                SecretSource::parse(&SecretRef(stored_unusable.into())).is_err(),
                "{stored_unusable}"
            );
        }
        for bad in [
            r"file:~\",
            r"file:~\..\x",
            r"file:C:\CON",
            "file:C:rel",
            "file:relative/path",
            "file:",
            "file:/a\0b",
        ] {
            assert!(validate_profile(&with_file(bad)).is_err(), "{bad}");
            assert!(
                validate_profile_for_write(&with_file(bad)).is_err(),
                "{bad}"
            );
            assert!(
                SecretSource::parse(&SecretRef(bad.into())).is_err(),
                "{bad}"
            );
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_startup_allows_stored_unusable_file_ref_and_refuses_resolution() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(
            dir.path().join("fleet.db"),
            fleet_store::StoreConfig::default(),
        )
        .unwrap();
        let secrets = Arc::new(SecretStore::with_ttl(Duration::ZERO));
        let unusable = SecretRef("file:~/../shared/token".into());
        let routing = RoutingConfig {
            endpoints: vec![EndpointConfig {
                name: "stored-ep".into(),
                api: EndpointApi::Anthropic,
                base_url: "http://127.0.0.1:1".into(),
                auth: EndpointAuth::Bearer {
                    secret: unusable.clone(),
                },
                headers: BTreeMap::new(),
                model_map: BTreeMap::new(),
                compat: EndpointCompat::default(),
                via: EndpointVia::Direct,
            }],
            account_proxies: vec![AccountProxyConfig {
                name: "stored-proxy".into(),
                url: "http://127.0.0.1:8317".into(),
                client_key: Some(unusable.clone()),
                management_key: None,
                keep_chat_on_one_account: true,
                claude: true,
                codex: false,
            }],
            ..RoutingConfig::default()
        };
        let bus = crate::bus::EventBus::new(
            fleet_protocol::event::Epoch(1),
            crate::bus::BusConfig::default(),
        );
        let catalogs = CatalogEvents::new(bus, Duration::ZERO, Duration::ZERO);
        let service = EndpointService::new(store, Arc::clone(&secrets), routing, catalogs)
            .await
            .unwrap();
        assert!(
            service
                .list()
                .await
                .unwrap()
                .iter()
                .any(|p| p.profile.name == "stored-ep")
        );
        assert!(matches!(
            secrets.resolve(&unusable).await,
            Err(crate::secrets::SecretError::Invalid(_))
        ));
    }

    #[cfg(windows)]
    #[test]
    fn windows_gateway_validation_refuses_reserved_and_essential_env_names() {
        use fleet_protocol::error::ErrorCode;

        let with_env = |name: &str| {
            let mut p = profile("http://127.0.0.1:8317", EndpointVia::Gateway);
            p.auth = EndpointAuth::Bearer {
                secret: SecretRef(format!("env:{name}").into()),
            };
            p
        };
        let assert_reserved = |err: ServiceError, name: &str| {
            assert_eq!(err.code, ErrorCode::InvalidRequest, "{name}: {err:?}");
            assert!(
                err.message.contains("reserved for Codex processes"),
                "{name}: {}",
                err.message
            );
        };
        for reserved in [
            "CODEX_HOME",
            "Codex_Home",
            "codex_home",
            "path",
            "home",
            "user",
            "shell",
            "tmpdir",
            "lang",
            "systemroot",
            "WinDir",
            "ComSpec",
            "PathExt",
            "UserProfile",
            "AppData",
            "LocalAppData",
            "Temp",
            "tmp",
            "Fleet_Session_Home",
            "Fleet_Session_Credential",
            "Fleet_Session_Id",
            "Fleet_Endpoint_Api_Key",
        ] {
            assert_reserved(
                validate_gateway_env_name(Some(reserved)).unwrap_err(),
                reserved,
            );
            assert_reserved(validate_profile(&with_env(reserved)).unwrap_err(), reserved);
            assert_reserved(
                validate_profile_for_write(&with_env(reserved)).unwrap_err(),
                reserved,
            );
        }
        // Windows ordinal lookup does not fold long-s, sharp-s, Kelvin K, or dotless i into ASCII.
        for distinct in [
            "\u{017f}hell",
            "FLEET_SE\u{00df}ION_CREDENTIAL",
            "FLEET_ENDPOINT_API_\u{212a}EY",
            "W\u{0131}NDIR",
        ] {
            validate_gateway_env_name(Some(distinct)).unwrap();
        }
        for allowed in ["CUSTOM_GATEWAY_TOKEN", "OPENAI_API_KEY"] {
            validate_gateway_env_name(Some(allowed)).unwrap();
            validate_profile(&with_env(allowed)).unwrap();
            validate_profile_for_write(&with_env(allowed)).unwrap();
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_startup_and_writes_scope_rejected_env_suppression_per_driver() {
        use fleet_protocol::error::ErrorCode;

        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(
            dir.path().join("fleet.db"),
            fleet_store::StoreConfig::default(),
        )
        .unwrap();
        let mut stored_codex_lower = profile("http://127.0.0.1:8317", EndpointVia::Gateway);
        stored_codex_lower.name = "stored-codex-lower".into();
        stored_codex_lower.api = EndpointApi::OpenAiResponses;
        stored_codex_lower.auth = EndpointAuth::Bearer {
            secret: SecretRef("env:codex_home".into()),
        };
        let stored_codex_lower_id = stored_codex_lower.id;

        let mut stored_codex_exact = profile("http://127.0.0.1:8317", EndpointVia::Gateway);
        stored_codex_exact.name = "stored-codex-exact".into();
        stored_codex_exact.api = EndpointApi::OpenAiResponses;
        stored_codex_exact.auth = EndpointAuth::Bearer {
            secret: SecretRef("env:CODEX_HOME".into()),
        };

        let mut stored_codex_bad_url = profile("ftp://invalid.example", EndpointVia::Gateway);
        stored_codex_bad_url.name = "stored-codex-bad-url".into();
        stored_codex_bad_url.api = EndpointApi::OpenAiResponses;
        stored_codex_bad_url.auth = EndpointAuth::Bearer {
            secret: SecretRef("env:OPENAI_STORED_TOKEN_KEY".into()),
        };
        let stored_codex_bad_url_id = stored_codex_bad_url.id;

        let mut stored_claude_bad_url = profile("ftp://invalid.example", EndpointVia::Gateway);
        stored_claude_bad_url.name = "stored-claude-bad-url".into();
        stored_claude_bad_url.api = EndpointApi::Anthropic;
        stored_claude_bad_url.auth = EndpointAuth::Bearer {
            secret: SecretRef("env:ANTHROPIC_STORED_TOKEN_KEY".into()),
        };

        let mut stored_gemini_bad_url = profile("ftp://invalid.example", EndpointVia::Gateway);
        stored_gemini_bad_url.name = "stored-gemini-bad-url".into();
        stored_gemini_bad_url.api = EndpointApi::Gemini;
        stored_gemini_bad_url.auth = EndpointAuth::Bearer {
            secret: SecretRef("env:GEMINI_STORED_TOKEN_KEY".into()),
        };

        let mut stored_essential = profile("http://127.0.0.1:8317", EndpointVia::Gateway);
        stored_essential.name = "stored-essential".into();
        stored_essential.api = EndpointApi::OpenAiResponses;
        stored_essential.auth = EndpointAuth::Bearer {
            secret: SecretRef("env:systemroot".into()),
        };

        store
            .write(WriteCmd::Batch(vec![
                WriteCmd::UpsertEndpointProfile(stored_codex_lower),
                WriteCmd::UpsertEndpointProfile(stored_codex_exact),
                WriteCmd::UpsertEndpointProfile(stored_codex_bad_url),
                WriteCmd::UpsertEndpointProfile(stored_claude_bad_url),
                WriteCmd::UpsertEndpointProfile(stored_gemini_bad_url),
                WriteCmd::UpsertEndpointProfile(stored_essential),
                WriteCmd::PutKv {
                    key: account_proxy::KV_CONNECTION.into(),
                    value: serde_json::to_vec(&serde_json::json!({
                        "url": "http://127.0.0.1:8317",
                        "key_ref": "env:user"
                    }))
                    .unwrap(),
                },
            ]))
            .await
            .unwrap();
        let secrets = Arc::new(SecretStore::with_ttl(Duration::ZERO));
        let routing = RoutingConfig {
            endpoints: vec![
                EndpointConfig {
                    name: "reserved-codex-gw".into(),
                    api: EndpointApi::OpenAiResponses,
                    base_url: "http://127.0.0.1:8317".into(),
                    auth: EndpointAuth::Bearer {
                        secret: SecretRef("env:Codex_Home".into()),
                    },
                    headers: BTreeMap::new(),
                    model_map: BTreeMap::new(),
                    compat: EndpointCompat::default(),
                    via: EndpointVia::Gateway,
                },
                EndpointConfig {
                    name: "reserved-claude-codex-home".into(),
                    api: EndpointApi::Anthropic,
                    base_url: "http://127.0.0.1:8317".into(),
                    auth: EndpointAuth::Bearer {
                        secret: SecretRef("env:codex_home".into()),
                    },
                    headers: BTreeMap::new(),
                    model_map: BTreeMap::new(),
                    compat: EndpointCompat::default(),
                    via: EndpointVia::Gateway,
                },
                EndpointConfig {
                    name: "reserved-essential-userprofile".into(),
                    api: EndpointApi::Anthropic,
                    base_url: "http://127.0.0.1:8317".into(),
                    auth: EndpointAuth::Bearer {
                        secret: SecretRef("env:userprofile".into()),
                    },
                    headers: BTreeMap::new(),
                    model_map: BTreeMap::new(),
                    compat: EndpointCompat::default(),
                    via: EndpointVia::Gateway,
                },
                EndpointConfig {
                    name: "allowed-gw".into(),
                    api: EndpointApi::OpenAiResponses,
                    base_url: "http://127.0.0.1:8317".into(),
                    auth: EndpointAuth::Bearer {
                        secret: SecretRef("env:CUSTOM_GATEWAY_TOKEN".into()),
                    },
                    headers: BTreeMap::new(),
                    model_map: BTreeMap::new(),
                    compat: EndpointCompat::default(),
                    via: EndpointVia::Gateway,
                },
            ],
            account_proxies: vec![
                AccountProxyConfig {
                    name: "reserved-proxy-client".into(),
                    url: "http://127.0.0.1:8317".into(),
                    client_key: Some(SecretRef("env:path".into())),
                    management_key: Some(SecretRef("env:home".into())),
                    keep_chat_on_one_account: true,
                    claude: false,
                    codex: true,
                },
                AccountProxyConfig {
                    name: "reserved-proxy-mgmt".into(),
                    url: "http://127.0.0.1:8317".into(),
                    client_key: Some(SecretRef("env:PROXY_OK".into())),
                    management_key: Some(SecretRef("env:Fleet_Session_Credential".into())),
                    keep_chat_on_one_account: true,
                    claude: false,
                    codex: true,
                },
                AccountProxyConfig {
                    name: "allowed-proxy".into(),
                    url: "http://127.0.0.1:8317".into(),
                    client_key: Some(SecretRef("env:PROXY_CLIENT_TOKEN".into())),
                    management_key: None,
                    keep_chat_on_one_account: true,
                    claude: false,
                    codex: true,
                },
            ],
            ..RoutingConfig::default()
        };
        let bus = crate::bus::EventBus::new(
            fleet_protocol::event::Epoch(1),
            crate::bus::BusConfig::default(),
        );
        let catalogs = CatalogEvents::new(bus, Duration::ZERO, Duration::ZERO);
        let service = Arc::new(
            EndpointService::new(store, secrets, routing, catalogs)
                .await
                .unwrap(),
        );

        let listed: Vec<_> = service
            .list()
            .await
            .unwrap()
            .into_iter()
            .map(|entry| entry.profile.name)
            .collect();
        assert!(!listed.iter().any(|name| name == "reserved-codex-gw"));
        assert!(
            !listed
                .iter()
                .any(|name| name == "reserved-claude-codex-home")
        );
        assert!(listed.iter().any(|name| name == "allowed-gw"));
        assert!(
            !listed
                .iter()
                .any(|name| name.starts_with("reserved-proxy-"))
        );
        assert!(listed.iter().any(|name| name == "allowed-proxy-codex"));
        let stored_reserved_err = service
            .get_for_use(stored_codex_lower_id)
            .await
            .unwrap_err();
        assert_eq!(stored_reserved_err.code, ErrorCode::InvalidRequest);
        assert!(
            stored_reserved_err
                .message
                .contains("reserved for Codex processes"),
            "{}",
            stored_reserved_err.message
        );
        let stored_url_err = service
            .get_for_use(stored_codex_bad_url_id)
            .await
            .unwrap_err();
        assert_eq!(stored_url_err.code, ErrorCode::InvalidRequest);

        let shared_names = service.gateway_env_names().read().clone();
        let codex_names = service
            .gateway_env_names_for(HarnessKind::Codex)
            .read()
            .clone();
        let claude_names = service
            .gateway_env_names_for(HarnessKind::Claude)
            .read()
            .clone();
        let acp_names = service
            .gateway_env_names_for(HarnessKind::Acp)
            .read()
            .clone();

        // Valid gateway/proxy credentials are shared across all drivers.
        for valid in ["CUSTOM_GATEWAY_TOKEN", "PROXY_CLIENT_TOKEN", "PROXY_OK"] {
            for (label, set) in [
                ("shared", &shared_names),
                ("codex", &codex_names),
                ("claude", &claude_names),
                ("acp", &acp_names),
            ] {
                assert!(
                    set.contains(valid),
                    "{valid} must be in {label} set: {set:?}"
                );
            }
        }

        // Rejected CODEX_HOME spellings stay scoped to native Codex only.
        for codex_home in ["CODEX_HOME", "Codex_Home", "codex_home"] {
            assert!(
                codex_names.contains(codex_home),
                "{codex_home} must be in codex set: {codex_names:?}"
            );
            assert!(
                !claude_names.contains(codex_home),
                "{codex_home} must stay out of claude set: {claude_names:?}"
            );
            assert!(
                !acp_names.contains(codex_home),
                "{codex_home} must stay out of acp set: {acp_names:?}"
            );
            assert!(
                !shared_names.contains(codex_home),
                "{codex_home} must stay out of shared set: {shared_names:?}"
            );
        }

        // Ordinary rejected OpenAI, Anthropic, and Gemini credentials enter the shared removal set.
        for rejected_ord in [
            "OPENAI_STORED_TOKEN_KEY",
            "ANTHROPIC_STORED_TOKEN_KEY",
            "GEMINI_STORED_TOKEN_KEY",
        ] {
            for (label, set) in [
                ("shared", &shared_names),
                ("codex", &codex_names),
                ("claude", &claude_names),
                ("acp", &acp_names),
            ] {
                assert!(
                    set.contains(rejected_ord),
                    "{rejected_ord} must be in {label} set: {set:?}"
                );
            }
        }

        // Essential OS/runtime/Fleet variables never enter any driver's suppression set.
        for essential in [
            "path",
            "home",
            "user",
            "systemroot",
            "userprofile",
            "Fleet_Session_Credential",
        ] {
            for (label, set) in [
                ("shared", &shared_names),
                ("codex", &codex_names),
                ("claude", &claude_names),
                ("acp", &acp_names),
            ] {
                assert!(
                    !set.contains(essential),
                    "{essential} must stay excluded from {label} set: {set:?}"
                );
            }
        }

        // A rejected Claude profile naming env:codex_home does not touch Codex when no Codex
        // profile names it.
        let dir_iso = tempfile::tempdir().unwrap();
        let store_iso = Store::open(
            dir_iso.path().join("fleet.db"),
            fleet_store::StoreConfig::default(),
        )
        .unwrap();
        let bus_iso = crate::bus::EventBus::new(
            fleet_protocol::event::Epoch(1),
            crate::bus::BusConfig::default(),
        );
        let catalogs_iso = CatalogEvents::new(bus_iso, Duration::ZERO, Duration::ZERO);
        let routing_iso = RoutingConfig {
            endpoints: vec![EndpointConfig {
                name: "claude-only-codex-home".into(),
                api: EndpointApi::Anthropic,
                base_url: "http://127.0.0.1:8317".into(),
                auth: EndpointAuth::Bearer {
                    secret: SecretRef("env:codex_home".into()),
                },
                headers: BTreeMap::new(),
                model_map: BTreeMap::new(),
                compat: EndpointCompat::default(),
                via: EndpointVia::Gateway,
            }],
            ..RoutingConfig::default()
        };
        let service_iso = EndpointService::new(
            store_iso,
            Arc::new(SecretStore::with_ttl(Duration::ZERO)),
            routing_iso,
            catalogs_iso,
        )
        .await
        .unwrap();
        assert!(
            service_iso
                .gateway_env_names_for(HarnessKind::Codex)
                .read()
                .is_empty(),
            "rejected Claude env:codex_home must not suppress CODEX_HOME in Codex"
        );
        assert!(
            service_iso
                .gateway_env_names_for(HarnessKind::Claude)
                .read()
                .is_empty()
        );
        assert!(
            service_iso
                .gateway_env_names_for(HarnessKind::Acp)
                .read()
                .is_empty()
        );

        let mut bad_put = profile("http://127.0.0.1:8317", EndpointVia::Gateway);
        bad_put.name = "bad-put".into();
        bad_put.auth = EndpointAuth::Bearer {
            secret: SecretRef("env:Fleet_Endpoint_Api_Key".into()),
        };
        let put_err = service.put(bad_put).await.unwrap_err();
        assert_eq!(put_err.code, ErrorCode::InvalidRequest);
        assert!(
            put_err.message.contains("reserved for Codex processes"),
            "{}",
            put_err.message
        );
        assert!(
            !service
                .gateway_env_names_for(HarnessKind::Codex)
                .read()
                .contains("Fleet_Endpoint_Api_Key")
        );

        // Verify set_account_proxy also refuses a reserved env name without enrolling it.
        let dir2 = tempfile::tempdir().unwrap();
        let store2 = Store::open(
            dir2.path().join("fleet.db"),
            fleet_store::StoreConfig::default(),
        )
        .unwrap();
        let bus2 = crate::bus::EventBus::new(
            fleet_protocol::event::Epoch(1),
            crate::bus::BusConfig::default(),
        );
        let catalogs2 = CatalogEvents::new(bus2, Duration::ZERO, Duration::ZERO);
        let service2 = EndpointService::new(
            store2,
            Arc::new(SecretStore::with_ttl(Duration::ZERO)),
            RoutingConfig::default(),
            catalogs2,
        )
        .await
        .unwrap();
        let saved = service2
            .set_account_proxy(
                "http://127.0.0.1:8317",
                Some(SecretRef("env:Codex_Home".into())),
            )
            .await
            .unwrap();
        assert!(!saved.check.ok);
        assert!(saved.proxy.is_none());
        assert!(
            saved
                .check
                .message
                .as_deref()
                .is_some_and(|msg| msg.contains("reserved for Codex processes"))
        );
        assert!(service2.gateway_env_names().read().is_empty());
        assert!(
            service2
                .gateway_env_names_for(HarnessKind::Codex)
                .read()
                .is_empty()
        );
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rejected_startup_env_policy_matrix() {
        let open_service = |stored_cmds: Vec<WriteCmd>, routing: RoutingConfig| async move {
            let dir = tempfile::tempdir().unwrap();
            let store = Store::open(
                dir.path().join("fleet.db"),
                fleet_store::StoreConfig::default(),
            )
            .unwrap();
            if !stored_cmds.is_empty() {
                store.write(WriteCmd::Batch(stored_cmds)).await.unwrap();
            }
            let bus = crate::bus::EventBus::new(
                fleet_protocol::event::Epoch(1),
                crate::bus::BusConfig::default(),
            );
            let catalogs = CatalogEvents::new(bus, Duration::ZERO, Duration::ZERO);
            let service = EndpointService::new(
                store,
                Arc::new(SecretStore::with_ttl(Duration::ZERO)),
                routing,
                catalogs,
            )
            .await
            .unwrap();
            (dir, service)
        };

        let assert_membership = |label: &str,
                                 service: &EndpointService,
                                 name: &str,
                                 shared_all: bool,
                                 codex_only: bool| {
            let shared = service.gateway_env_names().read().clone();
            let codex = service
                .gateway_env_names_for(HarnessKind::Codex)
                .read()
                .clone();
            let claude = service
                .gateway_env_names_for(HarnessKind::Claude)
                .read()
                .clone();
            let acp = service
                .gateway_env_names_for(HarnessKind::Acp)
                .read()
                .clone();
            assert_eq!(shared.contains(name), shared_all, "{label}: shared({name})");
            assert_eq!(
                codex.contains(name),
                shared_all || codex_only,
                "{label}: codex({name})"
            );
            assert_eq!(claude.contains(name), shared_all, "{label}: claude({name})");
            assert_eq!(acp.contains(name), shared_all, "{label}: acp({name})");
        };

        // Row group 1: rejected stored gateway endpoints across every EndpointApi variant.
        let api_rows = [
            (
                "openai-responses",
                EndpointApi::OpenAiResponses,
                "OPENAI_RESP_TOKEN",
                true,
            ),
            (
                "openai-chat",
                EndpointApi::OpenAiChat,
                "OPENAI_CHAT_TOKEN",
                true,
            ),
            (
                "anthropic",
                EndpointApi::Anthropic,
                "ANTHROPIC_STORED_TOKEN",
                false,
            ),
            ("gemini", EndpointApi::Gemini, "GEMINI_STORED_TOKEN", false),
            ("unknown", EndpointApi::Unknown, "UNKNOWN_API_TOKEN", true),
        ];
        for (label, api, ord_key, codex_compat) in api_rows {
            let make_stored = |suffix: &str, env_name: &str| {
                let mut p = profile("ftp://invalid.example", EndpointVia::Gateway);
                p.name = format!("{label}-{suffix}").into();
                p.api = api;
                p.auth = EndpointAuth::Bearer {
                    secret: SecretRef(format!("env:{env_name}").into()),
                };
                p
            };
            let p_ord = make_stored("ord", ord_key);
            let p_ord_id = p_ord.id;
            let cmds = vec![
                WriteCmd::UpsertEndpointProfile(p_ord),
                WriteCmd::UpsertEndpointProfile(make_stored("ch", "codex_home")),
                WriteCmd::UpsertEndpointProfile(make_stored("logname", "logname")),
                WriteCmd::UpsertEndpointProfile(make_stored("ess", "windir")),
                WriteCmd::UpsertEndpointProfile(make_stored("bad", "1BAD_NAME")),
            ];
            let (_dir, service) = open_service(cmds, RoutingConfig::default()).await;
            let err = service.get_for_use(p_ord_id).await.unwrap_err();
            assert_eq!(err.code, fleet_protocol::error::ErrorCode::InvalidRequest);
            assert_membership(label, &service, ord_key, true, false);
            assert_membership(label, &service, "logname", true, false);
            assert_membership(label, &service, "codex_home", false, codex_compat);
            assert_membership(label, &service, "windir", false, false);
            assert_membership(label, &service, "1BAD_NAME", false, false);
        }

        // Row group 2: rejected configured account proxies (with chat, without chat, orphan).
        let chat_shadow_endpoint = EndpointConfig {
            name: "p-chat".into(),
            api: EndpointApi::OpenAiChat,
            base_url: "http://127.0.0.1:8317".into(),
            auth: EndpointAuth::None,
            headers: BTreeMap::new(),
            model_map: BTreeMap::new(),
            compat: EndpointCompat::default(),
            via: EndpointVia::Direct,
        };
        let proxy_rows = [
            ("proxy-with-chat", true, false, false, true),
            ("proxy-without-chat", true, false, true, false),
            ("proxy-orphan", false, false, true, false),
        ];
        for (label, claude_on, codex_on, shadow_chat, expect_codex_home) in proxy_rows {
            let routing = RoutingConfig {
                endpoints: if shadow_chat {
                    vec![chat_shadow_endpoint.clone()]
                } else {
                    Vec::new()
                },
                account_proxies: vec![AccountProxyConfig {
                    name: "p".into(),
                    url: "http://127.0.0.1:8317".into(),
                    client_key: Some(SecretRef("env:PROXY_SIBLING_ORD".into())),
                    management_key: Some(SecretRef("env:Codex_Home".into())),
                    keep_chat_on_one_account: true,
                    claude: claude_on,
                    codex: codex_on,
                }],
                ..RoutingConfig::default()
            };
            let (_dir, service) = open_service(Vec::new(), routing).await;
            assert_membership(label, &service, "PROXY_SIBLING_ORD", true, false);
            assert_membership(label, &service, "Codex_Home", false, expect_codex_home);
        }

        // Row group 3: rejected stored account proxy (bad URL and invalid profile).
        let stored_proxy_rows = [
            (
                "stored-proxy-bad-url-ord",
                "ftp://bad.example",
                "STORED_PROXY_ORD",
                true,
                false,
            ),
            (
                "stored-proxy-bad-url-ch",
                "ftp://bad.example",
                "codex_home",
                false,
                true,
            ),
            (
                "stored-proxy-bad-url-ess",
                "ftp://bad.example",
                "user",
                false,
                false,
            ),
            (
                "stored-proxy-invalid-ord",
                "http://remote.example:8317",
                "STORED_PROXY_OFFBOX",
                true,
                false,
            ),
            (
                "stored-proxy-invalid-ch",
                "http://127.0.0.1:8317",
                "Codex_Home",
                false,
                true,
            ),
        ];
        for (label, url, env_name, shared_all, codex_only) in stored_proxy_rows {
            let cmds = vec![WriteCmd::PutKv {
                key: account_proxy::KV_CONNECTION.into(),
                value: serde_json::to_vec(&serde_json::json!({
                    "url": url,
                    "key_ref": format!("env:{env_name}")
                }))
                .unwrap(),
            }];
            let (_dir, service) = open_service(cmds, RoutingConfig::default()).await;
            assert_membership(label, &service, env_name, shared_all, codex_only);
        }

        // Row group 4: skipped Direct config endpoint and invalid stored Direct endpoint record no names.
        let mut stored_direct = profile("ftp://invalid.example", EndpointVia::Direct);
        stored_direct.name = "stored-direct-invalid".into();
        stored_direct.api = EndpointApi::Anthropic;
        stored_direct.auth = EndpointAuth::Bearer {
            secret: SecretRef("env:DIRECT_STORED_KEY".into()),
        };
        let routing_direct = RoutingConfig {
            endpoints: vec![EndpointConfig {
                name: "config-direct-offbox".into(),
                api: EndpointApi::OpenAiResponses,
                base_url: "http://remote.example:8317".into(),
                auth: EndpointAuth::Bearer {
                    secret: SecretRef("env:DIRECT_CONFIG_KEY".into()),
                },
                headers: BTreeMap::new(),
                model_map: BTreeMap::new(),
                compat: EndpointCompat::default(),
                via: EndpointVia::Direct,
            }],
            ..RoutingConfig::default()
        };
        let (_dir_direct, service_direct) = open_service(
            vec![WriteCmd::UpsertEndpointProfile(stored_direct)],
            routing_direct,
        )
        .await;
        assert_membership(
            "direct-stored",
            &service_direct,
            "DIRECT_STORED_KEY",
            false,
            false,
        );
        assert_membership(
            "direct-config",
            &service_direct,
            "DIRECT_CONFIG_KEY",
            false,
            false,
        );
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rejected_config_proxy_chat_availability_controls_codex_scope() {
        let open_service = |routing: RoutingConfig| async move {
            let dir = tempfile::tempdir().unwrap();
            let store = Store::open(
                dir.path().join("fleet.db"),
                fleet_store::StoreConfig::default(),
            )
            .unwrap();
            let bus = crate::bus::EventBus::new(
                fleet_protocol::event::Epoch(1),
                crate::bus::BusConfig::default(),
            );
            let catalogs = CatalogEvents::new(bus, Duration::ZERO, Duration::ZERO);
            let service = EndpointService::new(
                store,
                Arc::new(SecretStore::with_ttl(Duration::ZERO)),
                routing,
                catalogs,
            )
            .await
            .unwrap();
            (dir, service)
        };

        let proxy = AccountProxyConfig {
            name: "p".into(),
            url: "http://127.0.0.1:8317".into(),
            client_key: Some(SecretRef("env:Codex_Home".into())),
            management_key: None,
            keep_chat_on_one_account: true,
            claude: true,
            codex: false,
        };

        // Derived `p-chat` (OpenAiChat) is available when unshadowed, so native Codex receives `Codex_Home`.
        let (_dir_avail, avail) = open_service(RoutingConfig {
            account_proxies: vec![proxy.clone()],
            ..RoutingConfig::default()
        })
        .await;
        assert!(
            avail
                .gateway_env_names_for(HarnessKind::Codex)
                .read()
                .contains("Codex_Home"),
            "available derived -chat must include Codex in rejected proxy scope"
        );
        assert!(
            !avail
                .gateway_env_names_for(HarnessKind::Claude)
                .read()
                .contains("Codex_Home")
        );
        assert!(
            !avail
                .gateway_env_names_for(HarnessKind::Acp)
                .read()
                .contains("Codex_Home")
        );

        // Shadowed by an accepted `[[endpoints]]` profile named `p-chat`: Codex does not receive `Codex_Home`.
        let (_dir_shadow, shadow) = open_service(RoutingConfig {
            endpoints: vec![EndpointConfig {
                name: "p-chat".into(),
                api: EndpointApi::OpenAiChat,
                base_url: "http://127.0.0.1:8317".into(),
                auth: EndpointAuth::None,
                headers: BTreeMap::new(),
                model_map: BTreeMap::new(),
                compat: EndpointCompat::default(),
                via: EndpointVia::Direct,
            }],
            account_proxies: vec![proxy.clone()],
            ..RoutingConfig::default()
        })
        .await;
        assert!(
            !shadow
                .gateway_env_names_for(HarnessKind::Codex)
                .read()
                .contains("Codex_Home"),
            "shadowed -chat must exclude Codex when codex is disabled"
        );

        // Shadowed by an earlier skipped `[[endpoints]]` profile named `p-chat`: Codex does not receive `Codex_Home`.
        let (_dir_skip, skip_shadow) = open_service(RoutingConfig {
            endpoints: vec![EndpointConfig {
                name: "p-chat".into(),
                api: EndpointApi::Anthropic,
                base_url: "http://127.0.0.1:8317".into(),
                auth: EndpointAuth::Bearer {
                    secret: SecretRef("env:path".into()),
                },
                headers: BTreeMap::new(),
                model_map: BTreeMap::new(),
                compat: EndpointCompat::default(),
                via: EndpointVia::Gateway,
            }],
            account_proxies: vec![proxy.clone()],
            ..RoutingConfig::default()
        })
        .await;
        assert!(
            !skip_shadow
                .gateway_env_names_for(HarnessKind::Codex)
                .read()
                .contains("Codex_Home"),
            "skipped -chat endpoint must shadow derived -chat consistently"
        );

        // Default Codex proxy reference alone does not add Codex_Home when codex is false and -chat is shadowed,
        // while skipped-route diagnostics still report p-codex as skipped.
        let (_dir_default, default_ref) = open_service(RoutingConfig {
            endpoints: vec![EndpointConfig {
                name: "p-chat".into(),
                api: EndpointApi::OpenAiChat,
                base_url: "http://127.0.0.1:8317".into(),
                auth: EndpointAuth::None,
                headers: BTreeMap::new(),
                model_map: BTreeMap::new(),
                compat: EndpointCompat::default(),
                via: EndpointVia::Direct,
            }],
            account_proxies: vec![proxy],
            codex_account_proxy: Some("p".into()),
            ..RoutingConfig::default()
        })
        .await;
        for kind in [HarnessKind::Codex, HarnessKind::Claude, HarnessKind::Acp] {
            assert!(
                !default_ref
                    .gateway_env_names_for(kind)
                    .read()
                    .contains("Codex_Home"),
                "default Codex proxy ref must not add Codex_Home to {kind:?} when codex is false and -chat is shadowed"
            );
        }
        let skipped_err = default_ref
            .get_for_use(config_profile_id("p-codex"))
            .await
            .unwrap_err();
        assert!(
            skipped_err.message.contains("was skipped"),
            "skipped-route diagnostic must still report p-codex: {}",
            skipped_err.message
        );
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_acp_presets_spawn_without_rejected_matching_api_envs() {
        use fleet_harness::{HarnessDriver as _, SessionSpec};
        use fleet_harness_acp::{
            AcpAgentConfig, AcpDriver, AcpDriverConfig, CLAUDE_ACP_ID, CLAUDE_ACP_INHERIT,
            CODEX_ACP_ID, CODEX_ACP_INHERIT,
        };

        const PARENT_MODE: &str = "FLEET_DAEMON_ACP_REJECTED_ENV_PARENT";
        const CHILD_DUMP_PATH: &str = "FLEET_DAEMON_ACP_REJECTED_ENV_DUMP";
        const TEST_NAME: &str =
            "endpoints::tests::windows_acp_presets_spawn_without_rejected_matching_api_envs";

        if let Ok(dump_path) = std::env::var(CHILD_DUMP_PATH) {
            let read = |k: &str| std::env::var(k).unwrap_or_else(|_| "<missing>".to_owned());
            let body = format!(
                "OPENAI_REJECTED={}\nOPENAI_KEPT={}\nANTHROPIC_REJECTED={}\nANTHROPIC_KEPT={}\nCODEX_HOME={}\nHOME={}\n",
                read("OPENAI_STORED_TOKEN_KEY"),
                read("OPENAI_UNRELATED_VAR"),
                read("ANTHROPIC_STORED_TOKEN_KEY"),
                read("ANTHROPIC_UNRELATED_VAR"),
                read("CODEX_HOME"),
                read("HOME"),
            );
            std::fs::write(&dump_path, body).unwrap();
            return;
        }

        if std::env::var_os(PARENT_MODE).is_none() {
            let exe = std::env::current_exe().unwrap();
            let output = std::process::Command::new(&exe)
                .args(["--exact", TEST_NAME, "--nocapture"])
                .env(PARENT_MODE, "1")
                .env("OPENAI_STORED_TOKEN_KEY", "ambient-openai-rejected")
                .env("OPENAI_UNRELATED_VAR", "ambient-openai-kept")
                .env("ANTHROPIC_STORED_TOKEN_KEY", "ambient-anthropic-rejected")
                .env("ANTHROPIC_UNRELATED_VAR", "ambient-anthropic-kept")
                .env("CODEX_HOME", r"C:\ambient\codex-home")
                .env("HOME", r"C:\ambient\home")
                .output()
                .expect("run ambient parent helper");
            assert!(
                output.status.success(),
                "parent helper failed:\nstdout:\n{}\nstderr:\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        let home = tempfile::tempdir().unwrap();
        let paths = crate::Paths::new(home.path());
        let store = Store::open(&paths.db, fleet_store::StoreConfig::default()).unwrap();

        let mut stored_openai = profile("ftp://invalid.example", EndpointVia::Gateway);
        stored_openai.name = "stored-openai-bad-url".into();
        stored_openai.api = EndpointApi::OpenAiResponses;
        stored_openai.auth = EndpointAuth::Bearer {
            secret: SecretRef("env:OPENAI_STORED_TOKEN_KEY".into()),
        };

        let mut stored_codex_home = profile("http://127.0.0.1:8317", EndpointVia::Gateway);
        stored_codex_home.name = "stored-codex-home".into();
        stored_codex_home.api = EndpointApi::OpenAiResponses;
        stored_codex_home.auth = EndpointAuth::Bearer {
            secret: SecretRef("env:CODEX_HOME".into()),
        };

        let mut stored_anthropic = profile("ftp://invalid.example", EndpointVia::Gateway);
        stored_anthropic.name = "stored-anthropic-bad-url".into();
        stored_anthropic.api = EndpointApi::Anthropic;
        stored_anthropic.auth = EndpointAuth::Bearer {
            secret: SecretRef("env:ANTHROPIC_STORED_TOKEN_KEY".into()),
        };

        store
            .write(WriteCmd::Batch(vec![
                WriteCmd::UpsertEndpointProfile(stored_openai),
                WriteCmd::UpsertEndpointProfile(stored_codex_home),
                WriteCmd::UpsertEndpointProfile(stored_anthropic),
            ]))
            .await
            .unwrap();
        store.close().await.unwrap();

        let exe = std::env::current_exe().unwrap();
        let codex_dump = home.path().join("codex-acp.env");
        let claude_dump = home.path().join("claude-acp.env");

        let codex_agent = AcpAgentConfig::new(CODEX_ACP_ID, &exe)
            .args(["--exact", TEST_NAME, "--nocapture"])
            .inherit_env(CODEX_ACP_INHERIT.iter().copied())
            .env(CHILD_DUMP_PATH, codex_dump.to_string_lossy().as_ref());
        let claude_agent = AcpAgentConfig::new(CLAUDE_ACP_ID, &exe)
            .args(["--exact", TEST_NAME, "--nocapture"])
            .inherit_env(CLAUDE_ACP_INHERIT.iter().copied())
            .env(CHILD_DUMP_PATH, claude_dump.to_string_lossy().as_ref());

        let supervisor = fleet_proc::Supervisor::new();
        let driver = Arc::new(AcpDriver::new(
            AcpDriverConfig::new()
                .agent(codex_agent)
                .agent(claude_agent)
                .supervisor(supervisor.clone()),
        ));
        let kernel = crate::Kernel::open_with(
            paths,
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new().with(driver.clone()),
            supervisor,
            RoutingConfig::default(),
        )
        .await
        .unwrap();

        for (agent_id, dump_path) in [(CODEX_ACP_ID, &codex_dump), (CLAUDE_ACP_ID, &claude_dump)] {
            let mut spec = SessionSpec::new(SessionId::new(), HarnessKind::Acp, home.path().into());
            spec.harness.agent = Some(agent_id.into());
            let (sink, _stream) = fleet_harness::sink::channel(1);
            // Helper dumps its spawned env and exits immediately without ACP handshake.
            let _ = driver.open(spec, sink).await;
            assert!(
                dump_path.exists(),
                "ACP child for {agent_id} must run and dump its spawned env"
            );
        }

        driver.shutdown().await;
        kernel.shutdown().await;

        let parse_dump = |path: &std::path::Path| -> BTreeMap<String, String> {
            std::fs::read_to_string(path)
                .unwrap()
                .lines()
                .filter_map(|line| line.split_once('='))
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .collect()
        };

        let codex_seen = parse_dump(&codex_dump);
        assert_eq!(
            codex_seen.get("OPENAI_REJECTED").map(String::as_str),
            Some("<missing>"),
            "codex-acp must not inherit rejected OpenAI env: {codex_seen:?}"
        );
        assert_eq!(
            codex_seen.get("OPENAI_KEPT").map(String::as_str),
            Some("ambient-openai-kept"),
            "codex-acp must keep unrelated OpenAI env: {codex_seen:?}"
        );
        assert_eq!(
            codex_seen.get("CODEX_HOME").map(String::as_str),
            Some(r"C:\ambient\codex-home"),
            "codex-acp must keep CODEX_HOME intact: {codex_seen:?}"
        );
        assert_eq!(
            codex_seen.get("HOME").map(String::as_str),
            Some(r"C:\ambient\home"),
            "codex-acp must keep essential HOME: {codex_seen:?}"
        );

        let claude_seen = parse_dump(&claude_dump);
        assert_eq!(
            claude_seen.get("ANTHROPIC_REJECTED").map(String::as_str),
            Some("<missing>"),
            "claude-acp must not inherit rejected Anthropic env: {claude_seen:?}"
        );
        assert_eq!(
            claude_seen.get("ANTHROPIC_KEPT").map(String::as_str),
            Some("ambient-anthropic-kept"),
            "claude-acp must keep unrelated Anthropic env: {claude_seen:?}"
        );
        assert_eq!(
            claude_seen.get("HOME").map(String::as_str),
            Some(r"C:\ambient\home"),
            "claude-acp must keep essential HOME: {claude_seen:?}"
        );
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rejected_anthropic_env_dropped_across_drivers_while_active_endpoint_wins() {
        use std::os::windows::process::CommandExt as _;

        use fleet_harness::endpoint::{ResolvedAuth, ResolvedEndpoint, Secret};
        use fleet_harness::{EnvInherit, HarnessDriver as _, SessionSpec};
        use fleet_harness_acp::{
            AcpAgentConfig, AcpDriver, AcpDriverConfig, CLAUDE_ACP_ID, CLAUDE_ACP_INHERIT,
            CODEX_ACP_ID, CODEX_ACP_INHERIT, EndpointEnvMapping,
        };
        use fleet_harness_claude::{ClaudeConfig, ClaudeDriver};
        use fleet_harness_codex::{CodexConfig, CodexDriver};

        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        const PARENT_MODE: &str = "FLEET_DAEMON_ACTIVE_PRECEDENCE_PARENT";
        const CHILD_DUMP_PATH: &str = "FLEET_DAEMON_ACTIVE_PRECEDENCE_DUMP";
        const TEST_NAME: &str = "endpoints::tests::windows_rejected_anthropic_env_dropped_across_drivers_while_active_endpoint_wins";

        if std::env::var_os(PARENT_MODE).is_none() {
            let exe = std::env::current_exe().unwrap();
            let output = std::process::Command::new(&exe)
                .args(["--exact", TEST_NAME, "--nocapture"])
                .env(PARENT_MODE, "1")
                .env("ANTHROPIC_API_KEY", "ambient-rejected-anthropic-key")
                .env("CODEX_HOME", r"C:\ambient\codex-home")
                .env("LOGNAME", "ambient-user-logname")
                .env("HOME", r"C:\ambient\home")
                .creation_flags(CREATE_NO_WINDOW)
                .output()
                .expect("run ambient parent helper");
            assert!(
                output.status.success(),
                "parent helper failed:\nstdout:\n{}\nstderr:\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        let helper_dir = tempfile::tempdir().unwrap();
        let helper_src = helper_dir.path().join("env_dump.rs");
        let helper_exe = helper_dir.path().join("env_dump.exe");
        std::fs::write(
            &helper_src,
            format!(
                r#"fn main() {{
    let dump = std::env::var("{CHILD_DUMP_PATH}").unwrap();
    let read = |k: &str| std::env::var(k).unwrap_or_else(|_| "<missing>".to_owned());
    let body = format!(
        "ANTHROPIC_API_KEY={{}}\nCODEX_HOME={{}}\nLOGNAME={{}}\nHOME={{}}\n",
        read("ANTHROPIC_API_KEY"),
        read("CODEX_HOME"),
        read("LOGNAME"),
        read("HOME"),
    );
    let tmp = format!("{{dump}}.tmp");
    std::fs::write(&tmp, body).unwrap();
    std::fs::rename(&tmp, &dump).unwrap();
}}
"#
            ),
        )
        .unwrap();
        let rustc = std::env::var_os("RUSTC").unwrap_or_else(|| "rustc".into());
        let compile = std::process::Command::new(rustc)
            .args(["--edition=2024", "-C", "opt-level=0"])
            .arg(&helper_src)
            .arg("-o")
            .arg(&helper_exe)
            .creation_flags(CREATE_NO_WINDOW)
            .output()
            .expect("compile test env_dump helper");
        assert!(
            compile.status.success(),
            "rustc failed:\n{}",
            String::from_utf8_lossy(&compile.stderr)
        );

        let wait_and_parse = |path: std::path::PathBuf| async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            while !path.exists() {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "timed out waiting for env dump at {}",
                    path.display()
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            std::fs::read_to_string(&path)
                .unwrap()
                .lines()
                .filter_map(|line| line.split_once('='))
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .collect::<BTreeMap<String, String>>()
        };

        // Phase A: rejected Anthropic, Codex-compatible CODEX_HOME, and LOGNAME startup profiles.
        let home = tempfile::tempdir().unwrap();
        let paths = crate::Paths::new(home.path());
        let store = Store::open(&paths.db, fleet_store::StoreConfig::default()).unwrap();

        let mut stored_anthropic = profile("ftp://invalid.example", EndpointVia::Gateway);
        stored_anthropic.name = "stored-anthropic-bad-url".into();
        stored_anthropic.api = EndpointApi::Anthropic;
        stored_anthropic.auth = EndpointAuth::Bearer {
            secret: SecretRef("env:ANTHROPIC_API_KEY".into()),
        };

        let mut stored_codex_home = profile("http://127.0.0.1:8317", EndpointVia::Gateway);
        stored_codex_home.name = "stored-codex-home".into();
        stored_codex_home.api = EndpointApi::OpenAiResponses;
        stored_codex_home.auth = EndpointAuth::Bearer {
            secret: SecretRef("env:CODEX_HOME".into()),
        };

        let mut stored_logname = profile("http://127.0.0.1:8317", EndpointVia::Gateway);
        stored_logname.name = "stored-logname".into();
        stored_logname.api = EndpointApi::OpenAiResponses;
        stored_logname.auth = EndpointAuth::Bearer {
            secret: SecretRef("env:LOGNAME".into()),
        };

        store
            .write(WriteCmd::Batch(vec![
                WriteCmd::UpsertEndpointProfile(stored_anthropic),
                WriteCmd::UpsertEndpointProfile(stored_codex_home),
                WriteCmd::UpsertEndpointProfile(stored_logname),
            ]))
            .await
            .unwrap();
        store.close().await.unwrap();

        let codex_all_dump = home.path().join("codex-all.env");
        let codex_min_dump = home.path().join("codex-min.env");
        let codex_acp_dump = home.path().join("codex-acp.env");
        let claude_acp_routed_dump = home.path().join("claude-acp-routed.env");
        let claude_routed_dump = home.path().join("claude-routed.env");

        let codex_acp_agent = AcpAgentConfig::new(CODEX_ACP_ID, &helper_exe)
            .inherit_env(CODEX_ACP_INHERIT.iter().copied())
            .env(CHILD_DUMP_PATH, codex_acp_dump.to_string_lossy().as_ref());
        let mut claude_acp_agent = AcpAgentConfig::new(CLAUDE_ACP_ID, &helper_exe)
            .inherit_env(CLAUDE_ACP_INHERIT.iter().copied())
            .env(
                CHILD_DUMP_PATH,
                claude_acp_routed_dump.to_string_lossy().as_ref(),
            );
        claude_acp_agent.env_from_endpoint = Some(EndpointEnvMapping::Claude);

        let supervisor = fleet_proc::Supervisor::new();
        let codex_driver = Arc::new(CodexDriver::with_supervisor(
            CodexConfig {
                binary: helper_exe.clone(),
                ..CodexConfig::default()
            },
            supervisor.clone(),
        ));
        let claude_driver = Arc::new(ClaudeDriver::new(
            ClaudeConfig {
                binary: helper_exe.clone(),
                ..ClaudeConfig::default()
            },
            supervisor.clone(),
        ));
        let acp_driver = Arc::new(AcpDriver::new(
            AcpDriverConfig::new()
                .agent(codex_acp_agent)
                .agent(claude_acp_agent)
                .supervisor(supervisor.clone()),
        ));
        let kernel = crate::Kernel::open_with(
            paths,
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new()
                .with(codex_driver.clone())
                .with(claude_driver.clone())
                .with(acp_driver.clone()),
            supervisor,
            RoutingConfig::default(),
        )
        .await
        .unwrap();

        // 1. Registered native Codex driver drops ANTHROPIC_API_KEY, CODEX_HOME, and LOGNAME.
        for (inherit, dump_path) in [
            (EnvInherit::All, &codex_all_dump),
            (EnvInherit::Minimal, &codex_min_dump),
        ] {
            let mut spec =
                SessionSpec::new(SessionId::new(), HarnessKind::Codex, home.path().into());
            spec.env_inherit = inherit;
            spec.env.push((
                CHILD_DUMP_PATH.to_owned(),
                Some(dump_path.to_string_lossy().into_owned()),
            ));
            let (sink, _stream) = fleet_harness::sink::channel(1);
            let _ = codex_driver.open(spec, sink).await;
        }

        // 2. Registered ACP driver: unrouted codex-acp drops ANTHROPIC_API_KEY & LOGNAME, keeps CODEX_HOME.
        let mut codex_acp_spec =
            SessionSpec::new(SessionId::new(), HarnessKind::Acp, home.path().into());
        codex_acp_spec.harness.agent = Some(CODEX_ACP_ID.into());
        codex_acp_spec.env_inherit = EnvInherit::All;
        let (sink1, _stream1) = fleet_harness::sink::channel(1);
        let _ = acp_driver.open(codex_acp_spec, sink1).await;

        // 3. Registered ACP driver: routed claude-acp keeps its active ANTHROPIC_API_KEY, drops LOGNAME.
        let active_acp_endpoint = ResolvedEndpoint {
            name: "active-acp".into(),
            api: EndpointApi::Anthropic,
            base_url: "http://127.0.0.1:8317".into(),
            auth: ResolvedAuth::ApiKey(Secret::new("active-acp-endpoint-key")),
            headers: BTreeMap::new(),
            compat: EndpointCompat::default(),
            model_override: None,
        };
        let mut claude_acp_spec =
            SessionSpec::new(SessionId::new(), HarnessKind::Acp, home.path().into());
        claude_acp_spec.harness.agent = Some(CLAUDE_ACP_ID.into());
        claude_acp_spec.endpoint = Some(active_acp_endpoint);
        let (sink2, _stream2) = fleet_harness::sink::channel(1);
        let _ = acp_driver.open(claude_acp_spec, sink2).await;

        // 4. Registered native Claude driver: routed session keeps active ANTHROPIC_API_KEY, drops LOGNAME.
        let active_claude_endpoint = ResolvedEndpoint {
            name: "active-claude".into(),
            api: EndpointApi::Anthropic,
            base_url: "http://127.0.0.1:8317".into(),
            auth: ResolvedAuth::ApiKey(Secret::new("active-claude-endpoint-key")),
            headers: BTreeMap::new(),
            compat: EndpointCompat::default(),
            model_override: None,
        };
        let mut claude_spec =
            SessionSpec::new(SessionId::new(), HarnessKind::Claude, home.path().into());
        claude_spec.endpoint = Some(active_claude_endpoint);
        claude_spec.env.push((
            CHILD_DUMP_PATH.to_owned(),
            Some(claude_routed_dump.to_string_lossy().into_owned()),
        ));
        let (sink3, _stream3) = fleet_harness::sink::channel(1);
        let _claude_session = claude_driver.open(claude_spec, sink3).await;

        let codex_all = wait_and_parse(codex_all_dump).await;
        let codex_min = wait_and_parse(codex_min_dump).await;
        let codex_acp = wait_and_parse(codex_acp_dump).await;
        let claude_acp = wait_and_parse(claude_acp_routed_dump).await;
        let claude_routed = wait_and_parse(claude_routed_dump).await;

        acp_driver.shutdown().await;
        kernel.shutdown().await;

        assert_eq!(
            codex_all.get("ANTHROPIC_API_KEY").map(String::as_str),
            Some("<missing>")
        );
        assert_eq!(
            codex_all.get("CODEX_HOME").map(String::as_str),
            Some("<missing>")
        );
        assert_eq!(
            codex_all.get("LOGNAME").map(String::as_str),
            Some("<missing>")
        );
        assert_eq!(
            codex_all.get("HOME").map(String::as_str),
            Some(r"C:\ambient\home")
        );

        assert_eq!(
            codex_min.get("CODEX_HOME").map(String::as_str),
            Some("<missing>")
        );
        assert_eq!(
            codex_min.get("LOGNAME").map(String::as_str),
            Some("<missing>")
        );
        assert_eq!(
            codex_min.get("HOME").map(String::as_str),
            Some(r"C:\ambient\home")
        );

        assert_eq!(
            codex_acp.get("ANTHROPIC_API_KEY").map(String::as_str),
            Some("<missing>")
        );
        assert_eq!(
            codex_acp.get("CODEX_HOME").map(String::as_str),
            Some(r"C:\ambient\codex-home")
        );
        assert_eq!(
            codex_acp.get("LOGNAME").map(String::as_str),
            Some("<missing>")
        );
        assert_eq!(
            codex_acp.get("HOME").map(String::as_str),
            Some(r"C:\ambient\home")
        );

        assert_eq!(
            claude_acp.get("ANTHROPIC_API_KEY").map(String::as_str),
            Some("active-acp-endpoint-key")
        );
        assert_eq!(
            claude_acp.get("LOGNAME").map(String::as_str),
            Some("<missing>")
        );

        assert_eq!(
            claude_routed.get("ANTHROPIC_API_KEY").map(String::as_str),
            Some("active-claude-endpoint-key")
        );
        assert_eq!(
            claude_routed.get("LOGNAME").map(String::as_str),
            Some("<missing>")
        );
        assert_eq!(
            claude_routed.get("HOME").map(String::as_str),
            Some(r"C:\ambient\home")
        );

        // Phase B: ordinary startup without rejected references keeps LOGNAME and CODEX_HOME.
        let clean_home = tempfile::tempdir().unwrap();
        let clean_paths = crate::Paths::new(clean_home.path());
        let clean_sup = fleet_proc::Supervisor::new();
        let clean_codex = Arc::new(CodexDriver::with_supervisor(
            CodexConfig {
                binary: helper_exe.clone(),
                ..CodexConfig::default()
            },
            clean_sup.clone(),
        ));
        let clean_claude = Arc::new(ClaudeDriver::new(
            ClaudeConfig {
                binary: helper_exe.clone(),
                ..ClaudeConfig::default()
            },
            clean_sup.clone(),
        ));
        let clean_kernel = crate::Kernel::open_with(
            clean_paths,
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new()
                .with(clean_codex.clone())
                .with(clean_claude.clone()),
            clean_sup,
            RoutingConfig::default(),
        )
        .await
        .unwrap();

        let clean_codex_dump = clean_home.path().join("clean-codex.env");
        let clean_claude_dump = clean_home.path().join("clean-claude.env");

        let mut clean_codex_spec = SessionSpec::new(
            SessionId::new(),
            HarnessKind::Codex,
            clean_home.path().into(),
        );
        clean_codex_spec.env.push((
            CHILD_DUMP_PATH.to_owned(),
            Some(clean_codex_dump.to_string_lossy().into_owned()),
        ));
        let (sink4, _stream4) = fleet_harness::sink::channel(1);
        let _ = clean_codex.open(clean_codex_spec, sink4).await;

        let mut clean_claude_spec = SessionSpec::new(
            SessionId::new(),
            HarnessKind::Claude,
            clean_home.path().into(),
        );
        clean_claude_spec.env.push((
            CHILD_DUMP_PATH.to_owned(),
            Some(clean_claude_dump.to_string_lossy().into_owned()),
        ));
        let (sink5, _stream5) = fleet_harness::sink::channel(1);
        let _clean_claude_session = clean_claude.open(clean_claude_spec, sink5).await;

        let clean_codex_seen = wait_and_parse(clean_codex_dump).await;
        let clean_claude_seen = wait_and_parse(clean_claude_dump).await;
        clean_kernel.shutdown().await;

        assert_eq!(
            clean_codex_seen.get("LOGNAME").map(String::as_str),
            Some("ambient-user-logname")
        );
        assert_eq!(
            clean_codex_seen.get("CODEX_HOME").map(String::as_str),
            Some(r"C:\ambient\codex-home")
        );
        assert_eq!(
            clean_codex_seen.get("HOME").map(String::as_str),
            Some(r"C:\ambient\home")
        );
        assert_eq!(
            clean_claude_seen.get("LOGNAME").map(String::as_str),
            Some("ambient-user-logname")
        );
        assert_eq!(
            clean_claude_seen.get("HOME").map(String::as_str),
            Some(r"C:\ambient\home")
        );

        // Phase C: default Codex proxy reference with codex=false and shadowed -chat keeps CODEX_HOME
        // on a native Codex launch routed through another endpoint while reporting p-codex as skipped.
        let ref_home = tempfile::tempdir().unwrap();
        let ref_paths = crate::Paths::new(ref_home.path());
        let ref_sup = fleet_proc::Supervisor::new();
        let ref_codex = Arc::new(CodexDriver::with_supervisor(
            CodexConfig {
                binary: helper_exe,
                ..CodexConfig::default()
            },
            ref_sup.clone(),
        ));
        let ref_routing = RoutingConfig {
            endpoints: vec![
                EndpointConfig {
                    name: "p-chat".into(),
                    api: EndpointApi::OpenAiChat,
                    base_url: "http://127.0.0.1:8317".into(),
                    auth: EndpointAuth::None,
                    headers: BTreeMap::new(),
                    model_map: BTreeMap::new(),
                    compat: EndpointCompat::default(),
                    via: EndpointVia::Direct,
                },
                EndpointConfig {
                    name: "alt-codex".into(),
                    api: EndpointApi::OpenAiResponses,
                    base_url: "http://127.0.0.1:8317".into(),
                    auth: EndpointAuth::None,
                    headers: BTreeMap::new(),
                    model_map: BTreeMap::new(),
                    compat: EndpointCompat::default(),
                    via: EndpointVia::Direct,
                },
            ],
            account_proxies: vec![AccountProxyConfig {
                name: "p".into(),
                url: "http://127.0.0.1:8317".into(),
                client_key: Some(SecretRef("env:Codex_Home".into())),
                management_key: None,
                keep_chat_on_one_account: true,
                claude: true,
                codex: false,
            }],
            codex_account_proxy: Some("p".into()),
            ..RoutingConfig::default()
        };
        let ref_kernel = crate::Kernel::open_with(
            ref_paths,
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new().with(ref_codex.clone()),
            ref_sup,
            ref_routing,
        )
        .await
        .unwrap();
        let ref_skipped_err = ref_kernel
            .deps
            .endpoints
            .get_for_use(config_profile_id("p-codex"))
            .await
            .unwrap_err();
        assert!(ref_skipped_err.message.contains("was skipped"));

        let ref_codex_dump = ref_home.path().join("ref-codex.env");
        let mut ref_codex_spec =
            SessionSpec::new(SessionId::new(), HarnessKind::Codex, ref_home.path().into());
        ref_codex_spec.endpoint = Some(ResolvedEndpoint {
            name: "alt-codex".into(),
            api: EndpointApi::OpenAiResponses,
            base_url: "http://127.0.0.1:8317".into(),
            auth: ResolvedAuth::None,
            headers: BTreeMap::new(),
            compat: EndpointCompat::default(),
            model_override: None,
        });
        ref_codex_spec.env.push((
            CHILD_DUMP_PATH.to_owned(),
            Some(ref_codex_dump.to_string_lossy().into_owned()),
        ));
        let (sink6, _stream6) = fleet_harness::sink::channel(1);
        let _ = ref_codex.open(ref_codex_spec, sink6).await;

        let ref_codex_seen = wait_and_parse(ref_codex_dump).await;
        ref_kernel.shutdown().await;
        assert_eq!(
            ref_codex_seen.get("CODEX_HOME").map(String::as_str),
            Some(r"C:\ambient\codex-home")
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_live_credential_enrollment_publishes_atomically_across_drivers() {
        let assert_atomic =
            |key: &'static str, write_op: fn(&DriverGatewayEnvNames, &'static str)| {
                let names = Arc::new(DriverGatewayEnvNames::from_startup(
                    StartupGatewayEnvNames::default(),
                ));
                let codex_set = names.for_driver(HarnessKind::Codex);
                let shared_set = names.shared();
                let codex_guard = codex_set.read();
                let ready = Arc::new(std::sync::Barrier::new(2));
                let writer_ready = Arc::clone(&ready);
                let writer_names = Arc::clone(&names);
                let writer = std::thread::spawn(move || {
                    writer_ready.wait();
                    write_op(&writer_names, key);
                });
                ready.wait();

                let mut blocked_streak = 0u8;
                loop {
                    match shared_set.try_read() {
                        None => {
                            blocked_streak += 1;
                            if blocked_streak >= 16 {
                                break;
                            }
                            std::thread::yield_now();
                        }
                        Some(guard) => {
                            blocked_streak = 0;
                            assert!(
                                !guard.contains(key),
                                "shared set published {key} while Codex read guard still missed it"
                            );
                            std::thread::yield_now();
                        }
                    }
                }

                assert!(!codex_guard.contains(key));
                drop(codex_guard);
                writer.join().unwrap();

                assert!(shared_set.read().contains(key));
                assert!(codex_set.read().contains(key));
            };

        assert_atomic("LIVE_ENROLLED_KEY", DriverGatewayEnvNames::insert_shared);
        assert_atomic("AUDIT_ENROLLED_KEY", |names, key| {
            names.extend_audit(&[key.to_owned()], BTreeSet::new(), BTreeSet::new());
        });
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn the_route_credential_follows_rotation_and_survives_a_failed_read() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("key");
        let write = |text: &str| {
            std::fs::write(&path, text).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        };
        write("key-one\n");
        let credential = SecretCredential::new(
            Arc::new(SecretStore::with_ttl(Duration::ZERO)),
            SecretRef(format!("file:{}", path.display()).into()),
            CredentialKind::Bearer,
        );
        let bearer = |c: Option<(Credential, u64)>| match c {
            Some((Credential::Bearer(s), g)) => (s.expose().to_owned(), g),
            other => panic!("unexpected {other:?}"),
        };
        assert_eq!(bearer(credential.current().await), ("key-one".into(), 1));
        assert_eq!(bearer(credential.current().await), ("key-one".into(), 1));
        write("key-two\n");
        assert_eq!(bearer(credential.current().await), ("key-two".into(), 2));
        // An unreadable file keeps the last good key (and says so in the log).
        std::fs::remove_file(&path).unwrap();
        assert_eq!(bearer(credential.current().await), ("key-two".into(), 2));
        assert!(credential.required());
    }

    #[test]
    fn api_must_suit_the_harness() {
        let p = profile("http://127.0.0.1:1", EndpointVia::Direct);
        check_suits(&p, &HarnessRef::new(HarnessKind::Claude)).unwrap();
        check_suits(&p, &HarnessRef::new(HarnessKind::Fake)).unwrap();
        assert!(check_suits(&p, &HarnessRef::new(HarnessKind::Codex)).is_err());
        let mut acp = HarnessRef::new(HarnessKind::Acp);
        acp.agent = Some("codex-acp".into());
        assert!(check_suits(&p, &acp).is_err());
    }

    #[test]
    fn probe_path_follows_the_base() {
        assert_eq!(
            probe_path(EndpointApi::Anthropic, "https://h"),
            "/v1/models"
        );
        assert_eq!(
            probe_path(EndpointApi::OpenAiResponses, "https://api.openai.com/v1"),
            "/models"
        );
        assert_eq!(
            probe_path(EndpointApi::OpenAiResponses, "https://api.openai.com/v1/"),
            "/models"
        );
        assert_eq!(
            probe_path(EndpointApi::Gemini, "https://h"),
            "/v1beta/models"
        );
    }

    #[test]
    fn failures_are_classified_by_status_and_gateway_code() {
        use TestFailure::{Other, Rejected, ServerError, Timeout, Unauthorized, Unreachable};
        let table: [(u16, Option<&str>, Option<TestFailure>); 17] = [
            (200, None, None),
            (204, None, None),
            (502, Some("upstream_error"), Some(Unreachable)),
            (504, Some("upstream_timeout"), Some(Timeout)),
            // The same statuses from the upstream itself are its own failure.
            (502, None, Some(ServerError)),
            (504, None, Some(ServerError)),
            (502, Some("upstream_timeout"), Some(ServerError)),
            (503, None, Some(ServerError)),
            (500, None, Some(ServerError)),
            (401, None, Some(Unauthorized)),
            (403, None, Some(Unauthorized)),
            (404, None, Some(TestFailure::NotFound)),
            (400, Some("invalid_request"), Some(Rejected)),
            (429, None, Some(Rejected)),
            (301, None, Some(Other)),
            (307, None, Some(Other)),
            (100, None, Some(Other)),
        ];
        for (status, code, want) in table {
            assert_eq!(classify(status, code), want, "{status} {code:?}");
        }
    }

    #[test]
    fn failure_messages_name_the_host_never_the_answer() {
        let unreachable = failure_message(
            TestFailure::Unreachable,
            502,
            "https://cpa.example.test:8443/v1",
            "/models",
        );
        assert!(
            unreachable.contains("cpa.example.test:8443"),
            "{unreachable}"
        );
        assert!(!unreachable.contains("/v1"), "{unreachable}");
        let missing = failure_message(TestFailure::NotFound, 404, "http://h:1", "/v1/models");
        assert!(missing.contains("/v1/models") && missing.contains("proxy root"));
        assert_eq!(authority_of("http://127.0.0.1:8317"), "127.0.0.1:8317");
        assert_eq!(authority_of("https://h.test/a/b"), "h.test");
    }

    fn answer(head: &str, body: &str) -> ProbeAnswer {
        parse_answer(format!("{head}\r\n\r\n{body}").as_bytes()).unwrap()
    }

    #[test]
    fn a_model_list_is_read_whatever_the_framing() {
        let body = r#"{"data":[{"id":"a"},{"id":"b","object":"model"},{"x":1},"junk"]}"#;
        let plain = answer(
            &format!(
                "HTTP/1.1 200 OK\r\nX-CPA-Version: 8.0.27\r\ncontent-length: {}",
                body.len()
            ),
            body,
        );
        assert_eq!(plain.status, 200);
        assert_eq!(plain.proxy_version.as_deref(), Some("8.0.27"));
        assert_eq!(
            (plain.models.as_slice(), plain.models_total),
            (&["a".to_owned(), "b".to_owned()][..], 2)
        );
        // Two chunks that split the JSON mid-token, then the terminator.
        let (first, second) = body.split_at(17);
        let chunked_body = format!(
            "{:x}\r\n{first}\r\n{:X};ext=1\r\n{second}\r\n0\r\n\r\n",
            first.len(),
            second.len()
        );
        let chunked = answer(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked",
            &chunked_body,
        );
        assert_eq!(chunked.models, plain.models);
        // Another shape: a top-level `models` list keyed by `name`.
        let named = answer(
            "HTTP/1.1 200 OK",
            r#"{"models":[{"name":"models/g1"},{"name":"models/g2"}]}"#,
        );
        assert_eq!(named.models_total, 2);
    }

    #[test]
    fn an_unreadable_body_is_not_a_failure() {
        for body in [
            "",
            "not json",
            "[]",
            r#"{"data":"x"}"#,
            r#"{"data":[]}"#,
            "{}",
        ] {
            let a = answer("HTTP/1.1 200 OK\r\ncontent-length: 99", body);
            assert_eq!((a.status, a.models_total), (200, 0), "{body}");
            assert_eq!(a.models, Vec::<String>::new());
        }
        // A head with no body at all still has its status.
        assert_eq!(
            parse_answer(b"HTTP/1.1 204 No Content\r\n").unwrap().status,
            204
        );
        assert!(parse_answer(b"garbage").is_err());
    }

    #[test]
    fn at_most_sixty_four_ids_but_the_full_count() {
        let items: Vec<String> = (0..200).map(|i| format!(r#"{{"id":"m{i}"}}"#)).collect();
        let body = format!(r#"{{"data":[{}]}}"#, items.join(","));
        let (ids, total) = model_ids(body.as_bytes());
        assert_eq!((ids.len(), total), (MAX_TEST_MODELS, 200));
        assert_eq!(ids[0], "m0");
        assert_eq!(ids[MAX_TEST_MODELS - 1], "m63");
    }

    #[test]
    fn only_the_gateways_own_errors_carry_a_code() {
        let own =
            r#"{"error":{"type":"fleet_gateway_error","code":"upstream_error","message":"m"}}"#;
        assert_eq!(
            gateway_code(own.as_bytes()).as_deref(),
            Some("upstream_error")
        );
        // An upstream that happens to use the same code is not the gateway.
        let theirs = r#"{"error":{"type":"api_error","code":"upstream_error"}}"#;
        assert_eq!(gateway_code(theirs.as_bytes()), None);
        assert_eq!(gateway_code(br#"{"error":"upstream_error"}"#), None);
        let a = answer("HTTP/1.1 502 Bad Gateway", own);
        assert_eq!(a.gateway_code.as_deref(), Some("upstream_error"));
    }

    #[test]
    fn a_hostile_version_header_is_dropped() {
        let a = answer("HTTP/1.1 200 OK\r\nx-cpa-version: a b\x01", "{}");
        assert_eq!(a.proxy_version, None);
    }

    #[test]
    fn trace_ids_name_the_account() {
        assert_eq!(
            parse_trace("20260101120000-AbC123-req_9").as_deref(),
            Some("abc123")
        );
        for bad in [
            "",
            "trace-1",
            "2026-abc-req",
            "20260101120000-xyz-req",
            "20260101120000-abc-",
        ] {
            assert_eq!(parse_trace(bad), None, "{bad}");
        }
    }

    #[test]
    fn switches_are_reported_only_when_a_turn_moves_accounts() {
        let t = Tracker::default();
        let s = SessionId::new();
        let trace = |idx: &str| format!("20260101120000-{idx}-r");
        assert_eq!(
            t.record(s, "cpa", 0, Some(&trace("aa")), Some("8.0.27"), true),
            Vec::<Observed>::new()
        );
        assert_eq!(
            t.record(s, "cpa", 0, Some(&trace("aa")), None, true),
            Vec::<Observed>::new()
        );
        // A token count answered by another account is counted, not a move.
        assert_eq!(
            t.record(s, "cpa", 0, Some(&trace("bb")), None, false),
            Vec::<Observed>::new()
        );
        assert_eq!(
            t.record(s, "cpa", 0, Some(&trace("bb")), None, true),
            vec![Observed::Switched {
                from: "aa".into(),
                to: "bb".into()
            }]
        );
        let snap = t.snapshot(s).unwrap();
        assert_eq!(snap.version.as_deref(), Some("8.0.27"));
        let counts: Vec<_> = snap
            .accounts
            .iter()
            .map(|a| (a.auth_index.as_str(), a.responses, a.current))
            .collect();
        assert_eq!(counts, [("aa", 2, false), ("bb", 2, true)]);
    }

    #[test]
    fn an_old_proxy_is_reported_once_per_connection_not_per_session() {
        let t = Tracker::default();
        let (a, b) = (SessionId::new(), SessionId::new());
        assert_eq!(
            t.record(a, "cpa", 0, None, Some("7.9.1"), false),
            vec![Observed::OldProxy("7.9.1".into())]
        );
        // Neither the same session nor another one on the same connection.
        for s in [a, b, SessionId::new()] {
            assert_eq!(
                t.record(s, "cpa", 0, None, Some("7.9.1"), false),
                Vec::<Observed>::new()
            );
        }
        // A different connection is a different proxy; so is an upgrade that
        // is still too old.
        assert_eq!(
            t.record(b, "other", 0, None, Some("7.9.1"), false),
            vec![Observed::OldProxy("7.9.1".into())]
        );
        assert_eq!(
            t.record(b, "cpa", 0, None, Some("7.9.2"), false),
            vec![Observed::OldProxy("7.9.2".into())]
        );
        assert_eq!(
            t.record(SessionId::new(), "cpa", 0, None, Some("8.0.27"), false),
            Vec::<Observed>::new()
        );
    }

    fn trace(idx: &str) -> String {
        format!("20260101120000-{idx}-r")
    }

    /// Only a traced answer from this daemon sets the quota account.
    /// A resume's stored account never sets it: not after an eviction or a
    /// restart, not over a newer live account, and not over an
    /// account an untraced answer made unknown.
    /// Item 3 of the gate: a retired route's late traced answer changes
    /// nothing after a resume (a new route registration), with or without a
    /// newer account on the new route.
    #[test]
    fn a_retired_routes_late_answer_does_not_set_the_quota_account() {
        let t = Tracker::default();
        let s = SessionId::new();
        let serving = |t: &Tracker| t.serving(s, "cpa").map(|(index, _)| index);
        let answer = |t: &Tracker, seq, index: &str, sent| {
            let trace = trace(index);
            t.record(s, "cpa", seq, Some(&trace), None, true);
            t.turn_response(s, "cpa", seq, Some(&trace), 200, sent);
        };
        t.seed(s, "cpa", None, 1);
        answer(&t, 1, "aa", Instant::now());
        // A request on route 1 is held while the session resumes on route 2.
        let held = Instant::now();
        t.seed(s, "cpa", Some("aa".into()), 2);
        // Without a newer account: the late answer leaves it as it was.
        answer(&t, 1, "bb", held);
        assert_eq!(serving(&t).as_deref(), Some("aa"));
        // With a newer account on route 2: the late answer does not replace it.
        answer(&t, 2, "cc", Instant::now());
        answer(&t, 1, "bb", Instant::now());
        assert_eq!(serving(&t).as_deref(), Some("cc"));
        // And it is not the stopped turn's account either.
        assert_eq!(t.turn_account(s, "cpa", held).as_deref(), Some("cc"));
    }

    /// Gate re-check item 1: the route moves from proxy A to proxy B, then
    /// A's held answer arrives. B's attribution stays.
    #[test]
    fn a_retired_route_on_another_proxy_keeps_the_new_attribution() {
        let t = Tracker::default();
        let s = SessionId::new();
        let answer = |t: &Tracker, connection, seq, index: &str, sent| {
            let trace = trace(index);
            t.record(s, connection, seq, Some(&trace), None, true);
            t.turn_response(s, connection, seq, Some(&trace), 200, sent);
        };
        t.seed(s, "a", None, 1);
        answer(&t, "a", 1, "aa", Instant::now());
        let held = Instant::now();
        t.seed(s, "b", None, 2);
        answer(&t, "b", 2, "bb", Instant::now());
        answer(&t, "a", 1, "cc", held);
        assert_eq!(t.serving(s, "b").map(|(i, _)| i).as_deref(), Some("bb"));
        assert_eq!(t.turn_account(s, "b", held).as_deref(), Some("bb"));
        assert_eq!(t.serving(s, "a"), None);
    }

    /// Narrow check item 1: after the session's record is evicted, a late
    /// answer from a retired route changes nothing (the active route is
    /// checked before the tracker is touched).
    #[test]
    fn a_retired_answer_after_an_eviction_changes_nothing() {
        let table = RouteTable::new(1);
        let s = SessionId::new();
        table.tracker.seed(s, "cpa", None, 2);
        // Another session evicts `s`'s record.
        table.tracker.seed(SessionId::new(), "cpa", None, 3);
        // `s` has no active route with registration 1.
        let observed = table.observe(
            s,
            "cpa",
            1,
            Some(&trace("cc")),
            Some("7.9.1"),
            Some((200, Instant::now())),
        );
        assert_eq!(observed.len(), 0);
        assert!(table.tracker.inner.lock().sessions.peek(&s).is_none());
    }

    /// Narrow check item 1: a live answer after an eviction re-creates the
    /// record with its own registration, so the attribution recovers.
    #[test]
    fn a_live_answer_after_an_eviction_recovers_the_attribution() {
        let t = Tracker::with_capacity(1);
        let s = SessionId::new();
        let answer = |t: &Tracker, index: &str| {
            let trace = trace(index);
            t.record(s, "cpa", 2, Some(&trace), None, true);
            t.turn_response(s, "cpa", 2, Some(&trace), 200, Instant::now());
        };
        t.seed(s, "cpa", None, 2);
        answer(&t, "aa");
        t.seed(SessionId::new(), "cpa", None, 3);
        assert_eq!(t.serving(s, "cpa"), None, "evicted");
        answer(&t, "bb");
        assert_eq!(t.serving(s, "cpa").map(|(i, _)| i).as_deref(), Some("bb"));
        // Also after a delivery drop re-created it without a registration.
        t.seed(SessionId::new(), "cpa", None, 4);
        t.dropped(s);
        answer(&t, "cc");
        assert_eq!(t.serving(s, "cpa").map(|(i, _)| i).as_deref(), Some("cc"));
    }

    #[test]
    fn a_resume_never_sets_the_quota_account() {
        let t = Tracker::with_capacity(1);
        let s = SessionId::new();
        let serving = |t: &Tracker| t.serving(s, "cpa").map(|(index, _)| index);
        let answer = |t: &Tracker, index: Option<&str>| {
            let trace = index.map(trace);
            t.record(s, "cpa", 1, trace.as_deref(), None, true);
            t.turn_response(s, "cpa", 1, trace.as_deref(), 200, Instant::now());
        };
        // A fresh record (a restart, or after an eviction): unknown.
        t.seed(s, "cpa", Some("aa".into()), 1);
        assert_eq!(serving(&t), None);
        answer(&t, Some("bb"));
        assert_eq!(serving(&t).as_deref(), Some("bb"));
        // An older stored account does not replace the live one.
        t.seed(s, "cpa", Some("aa".into()), 1);
        assert_eq!(serving(&t).as_deref(), Some("bb"));
        // Unknown after an untraced answer, and a resume keeps it so.
        answer(&t, None);
        assert_eq!(serving(&t), None);
        t.seed(s, "cpa", Some("aa".into()), 1);
        assert_eq!(serving(&t), None);
        // Evicted (capacity 1), then resumed: still unknown.
        t.record(SessionId::new(), "cpa", 0, None, None, false);
        t.seed(s, "cpa", Some("bb".into()), 1);
        assert_eq!(serving(&t), None, "no traced answer since the eviction");
    }

    #[test]
    fn two_thousand_sessions_keep_their_switch_notices() {
        // Sized for the sessions in play (the daemon sizes it at 2 x
        // `max_live_sessions`): nothing is evicted, no notice is lost.
        let t = Tracker::with_capacity(2_048);
        let sessions: Vec<SessionId> = (0..2_000).map(|_| SessionId::new()).collect();
        for s in &sessions {
            assert_eq!(
                t.record(*s, "cpa", 0, Some(&trace("aa")), None, true),
                Vec::<Observed>::new()
            );
        }
        // Interleaved: every session moves to another account and is told.
        let mut notices = 0;
        for s in sessions.iter().rev() {
            let seen = t.record(*s, "cpa", 0, Some(&trace("bb")), None, true);
            if seen
                == [Observed::Switched {
                    from: "aa".into(),
                    to: "bb".into(),
                }]
            {
                notices += 1;
            }
        }
        assert_eq!(notices, 2_000);
        assert_eq!(t.inner.lock().sessions.evictions(), 0);
        // The first session is as readable as the last.
        assert_eq!(t.snapshot(sessions[0]).unwrap().accounts.len(), 2);
    }

    #[test]
    fn retired_sessions_are_evicted_before_live_ones_but_stay_readable() {
        let t = Tracker::with_capacity(3);
        let (live_a, live_b, stopped) = (SessionId::new(), SessionId::new(), SessionId::new());
        t.record(stopped, "cpa", 0, Some(&trace("aa")), None, true);
        t.record(live_a, "cpa", 0, Some(&trace("aa")), None, true);
        t.record(live_b, "cpa", 0, Some(&trace("aa")), None, true);
        t.retire(stopped);
        // Still known (a resume can be told it moved accounts)...
        assert_eq!(
            t.record(stopped, "cpa", 0, Some(&trace("bb")), None, true),
            vec![Observed::Switched {
                from: "aa".into(),
                to: "bb".into()
            }]
        );
        t.retire(stopped);
        // ...but a new session displaces it, not the older live ones.
        t.record(SessionId::new(), "cpa", 0, Some(&trace("aa")), None, true);
        assert!(t.snapshot(stopped).is_none());
        assert!(t.snapshot(live_a).is_some() && t.snapshot(live_b).is_some());
    }

    #[test]
    fn accounts_per_session_are_capped() {
        let t = Tracker::with_capacity(4);
        let s = SessionId::new();
        for i in 0..100 {
            t.record(s, "cpa", 0, Some(&trace(&format!("{i:02x}"))), None, true);
        }
        let snap = t.snapshot(s).unwrap();
        assert_eq!(snap.accounts.len(), MAX_ACCOUNTS_PER_SESSION);
        // The current account is always among those kept.
        assert!(
            snap.accounts
                .iter()
                .any(|a| a.current && a.auth_index == "63")
        );
    }

    #[test]
    fn session_ids_are_hashed() {
        let s = SessionId::new();
        let id = opaque_session_id(s);
        assert!(id.starts_with("fleet-") && id.len() == 6 + 32);
        assert!(!id.contains(&s.to_string()));
        assert_eq!(id, opaque_session_id(s));
        assert_ne!(id, opaque_session_id(SessionId::new()));
    }
}
