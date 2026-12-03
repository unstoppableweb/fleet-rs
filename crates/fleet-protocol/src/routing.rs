//! Wire payloads for endpoint routing and managed MCP server slots.
//!
//! Endpoint profiles hold [`SecretRef`](fleet_core::endpoint::SecretRef)s
//! (`env:NAME`, `file:PATH`, `keychain:SERVICE/ACCOUNT`), which only name where
//! the daemon reads the value from. [`McpSecretValue`] carries a supplied MCP
//! secret only in a set request and redacts it from debug output.

use std::fmt;

use compact_str::CompactString;
use fleet_core::Timestamp;
use fleet_core::endpoint::{EndpointProfile, EndpointVia, SecretRef};
use fleet_core::model::{HarnessKind, HarnessRef};
use fleet_core::{EndpointId, SessionId};
use serde::{Deserialize, Serialize};

pub use fleet_core::mcp_servers::McpSecretSlotId;

/// Secret value sent to the daemon to populate a managed MCP server slot.
/// Its serialized form is the contained string, but its debug output is
/// always redacted.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct McpSecretValue(String);

impl McpSecretValue {
    /// The secret value, for the daemon to store in the vault.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl From<String> for McpSecretValue {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for McpSecretValue {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl fmt::Debug for McpSecretValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// Where an endpoint profile is defined.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndpointSource {
    /// Created through `put_endpoint`; stored in the daemon's database and
    /// editable.
    Store,
    /// Declared in `config.toml` (`[[endpoints]]`); read-only through the API.
    Config,
}

/// A profile plus where it comes from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndpointInfo {
    /// The profile.
    pub profile: EndpointProfile,
    /// Where it is defined.
    pub source: EndpointSource,
    /// A stored profile whose name a config profile took over: it still
    /// resolves by id (existing sessions keep working) but not by name.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub shadowed: bool,
    /// Harness families that route new sessions through this profile when a
    /// session names none (`[claude]`/`[codex]` `endpoint` or
    /// `account_proxy` in `config.toml`). Announced by the
    /// `endpoint.details` manifest feature; an older daemon sends none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub default_for: Vec<HarnessKind>,
    /// Agent selections that use this profile by default. An entry without
    /// an agent means that omitting the agent also selects this profile.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub default_for_agents: Vec<HarnessRef>,
    /// The `[[account_proxy]]` connection this profile was derived from
    /// (`cpa` for `cpa-claude` and `cpa-codex`); `None` for a generic
    /// profile. Announced by `endpoint.details`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection: Option<CompactString>,
}

/// Why a `test_endpoint` did not succeed, in terms a client can turn into
/// advice. A leaf enum: a build that does not know a newer reason reads
/// [`TestFailure::Other`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TestFailure {
    /// The profile's secret reference could not be read.
    Credentials,
    /// The upstream could not be connected to (name lookup, refused
    /// connection or TLS failure; the daemon cannot tell them apart).
    Unreachable,
    /// The upstream did not answer in time.
    Timeout,
    /// The upstream answered 401 or 403: the key is missing or wrong.
    Unauthorized,
    /// The upstream answered 404: nothing is served at the base path.
    NotFound,
    /// The upstream answered another 4xx.
    Rejected,
    /// The upstream answered 5xx.
    ServerError,
    /// Anything else (a redirect, a refused route, an unreadable answer).
    #[serde(other)]
    Other,
}

/// Outcome of `test_endpoint`: one cheap request (`GET /v1/models`) through
/// the profile's resolved route.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndpointTest {
    /// The profile that was tested.
    pub endpoint: EndpointId,
    /// Its name.
    pub name: CompactString,
    /// Its routing mode.
    pub via: EndpointVia,
    /// The path requested (relative to the profile's base URL).
    pub path: String,
    /// The upstream answered with a 2xx status.
    pub ok: bool,
    /// HTTP status, when an answer was received.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<u16>,
    /// Round-trip time through the route, in milliseconds.
    pub elapsed_ms: u64,
    /// Attribution headers the upstream answered with (`X-CPA-TRACE-ID`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attribution: Vec<RouteAttribution>,
    /// Why the test failed before an answer (secret unresolved, connection
    /// refused, timeout). Never contains a credential.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Why it failed, when it did. Announced by the `endpoint.details`
    /// manifest feature.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<TestFailure>,
    /// Model ids the upstream listed (at most 64, in the order served).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<String>,
    /// How many models the upstream listed in all (0 when the answer held no
    /// list).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub models_total: u64,
    /// `X-CPA-VERSION` of a `CLIProxyAPI` upstream, when it sent one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_version: Option<String>,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if passes a reference"
)]
const fn is_zero(n: &u64) -> bool {
    *n == 0
}

/// Last value of one upstream attribution header on a route.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteAttribution {
    /// Header name (lowercase).
    pub header: String,
    /// Most recent value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_value: Option<String>,
    /// Responses that carried the header.
    pub count: u64,
}

/// Live statistics of a session's gateway route (`get_session_route`).
/// Counters restart whenever the session is resumed (each open registers a
/// fresh route).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRoute {
    /// The session.
    pub session: SessionId,
    /// The endpoint profile it is routed through.
    pub endpoint: EndpointId,
    /// Profile name.
    pub name: CompactString,
    /// Requests that reached the route.
    pub requests: u64,
    /// Requests whose response is still streaming.
    pub in_flight: u64,
    /// 2xx responses.
    pub success: u64,
    /// 4xx responses (including the gateway's own 401/403/404).
    pub client_errors: u64,
    /// 5xx responses.
    pub server_errors: u64,
    /// Requests the upstream never answered (502/504).
    pub upstream_errors: u64,
    /// Upstream 401/403 answers (a rejected credential).
    pub credential_rejections: u64,
    /// Account observations that exceeded the bounded delivery deadline.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub observation_drops: u64,
    /// Request body bytes forwarded upstream.
    pub bytes_in: u64,
    /// Response body bytes returned to the harness.
    pub bytes_out: u64,
    /// Attribution headers seen (`x-cpa-trace-id`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attribution: Vec<RouteAttribution>,
    /// The account-proxy connection serving the route, when it is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection: Option<CompactString>,
    /// `X-CPA-VERSION` of the proxy, once it answered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpa_version: Option<String>,
    /// Proxy accounts that served the session (kept across park/resume for
    /// as long as the daemon runs), most responses first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub accounts: Vec<RouteAccount>,
}

/// One proxy account (`auth_index` of `X-CPA-TRACE-ID`) that served a
/// session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteAccount {
    /// The proxy's index of the credential.
    pub auth_index: String,
    /// Responses it served for this session.
    pub responses: u64,
    /// The account that served the latest turn request.
    pub current: bool,
}

/// Why an account-proxy check failed, in terms a client can turn into
/// advice. A leaf enum: a build that does not know a newer reason reads
/// [`ProxyFailure::Other`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxyFailure {
    /// The address is not an `http(s)` URL with a host.
    BadUrl,
    /// The host name did not resolve.
    Dns,
    /// Nothing listens at the address (connection refused or reset).
    Refused,
    /// The TLS handshake or the certificate failed.
    Tls,
    /// No answer in time.
    Timeout,
    /// Something answered, but it is not a `CLIProxyAPI` (no `X-CPA-VERSION`
    /// header, no model list).
    NotProxy,
    /// The proxy rejected the client key, or wants one. Never retried
    /// automatically: repeated bad keys get the address blocked.
    Unauthorized,
    /// The proxy has blocked this address after too many bad keys.
    Blocked,
    /// The key reference could not be read (`env:`, `file:`, `keychain:`).
    Credentials,
    /// The proxy answered 5xx.
    ServerError,
    /// A reason this build does not know.
    #[serde(other)]
    Other,
}

/// One model an account proxy serves, as its model list reports it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProxyModel {
    /// The model id a session names.
    pub id: CompactString,
    /// Who the proxy says owns the model (its provider), when it says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owned_by: Option<CompactString>,
}

/// The outcome of checking an account proxy: reachability, identity and the
/// models it serves.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProxyCheck {
    /// Whether the proxy answered as a `CLIProxyAPI` and served its models.
    pub ok: bool,
    /// Why not, when `ok` is false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<ProxyFailure>,
    /// The HTTP status the proxy answered, when one did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<u16>,
    /// The proxy's version (its `X-CPA-VERSION` header), when it sent one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// The models the proxy serves; empty when the check failed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<ProxyModel>,
    /// When the check ran.
    pub checked_at: Timestamp,
    /// How long it took, in milliseconds.
    pub elapsed_ms: u64,
    /// A human-readable note on a failure. Never carries a secret.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// The one account-proxy (`CLIProxyAPI`) connection: where it is, which key
/// reference unlocks it, and what the last check found.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountProxy {
    /// The connection's name (`cpa`).
    pub name: CompactString,
    /// The base URL as saved: normalized, without a trailing slash.
    pub url: String,
    /// A reference to the client key (`env:`, `file:`, `keychain:`), never the
    /// key itself; `None` for a proxy that wants none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<SecretRef>,
    /// Where it is defined: `Store` (set through the API) or `Config`
    /// (`[[account_proxy]]` in `config.toml`, read-only through the API).
    pub source: EndpointSource,
    /// Harnesses whose new sessions route through it by default. `Acp`
    /// denotes the Antigravity preset, not every ACP agent.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub routes: Vec<HarnessKind>,
    /// The last check, cached.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check: Option<ProxyCheck>,
}

/// Answer to `set_account_proxy` and `test_account_proxy`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountProxyResult {
    /// The check that just ran.
    pub check: ProxyCheck,
    /// The connection as now saved, when there is one (a failed
    /// `set_account_proxy` saves nothing).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy: Option<AccountProxy>,
}
