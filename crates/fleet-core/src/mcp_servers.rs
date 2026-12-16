//! Managed MCP server catalog. Configurations contain secret slots, never values.

use std::{collections::HashSet, fmt, str::FromStr};

use serde::{Deserialize, Serialize};

use crate::{McpSignInId, Timestamp, endpoint::SecretRef};

/// A lower-case catalog slug, excluding fleet's own and plugin namespaces.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct McpServerName(String);

/// A configuration violates a catalog invariant. Messages contain no values.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid MCP server configuration: {0}")]
pub struct McpConfigError(pub &'static str);

impl McpServerName {
    /// Parses a catalog name.
    ///
    /// # Errors
    /// Returns an error for reserved, overlong or malformed names.
    pub fn new(name: impl Into<String>) -> Result<Self, McpConfigError> {
        let name = name.into();
        if name.is_empty()
            || name.len() > 64
            || name == "fleet"
            || name.starts_with("plugin-")
            || !name.as_bytes()[0].is_ascii_alphanumeric()
            || !name
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        {
            return Err(McpConfigError(
                "name must be a lower-case slug of at most 64 bytes, excluding fleet and plugin-*",
            ));
        }
        Ok(Self(name))
    }

    /// The validated slug.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
impl fmt::Display for McpServerName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl FromStr for McpServerName {
    type Err = McpConfigError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}
impl TryFrom<String> for McpServerName {
    type Error = McpConfigError;
    fn try_from(s: String) -> Result<Self, Self::Error> {
        Self::new(s)
    }
}
impl From<McpServerName> for String {
    fn from(name: McpServerName) -> Self {
        name.0
    }
}

/// Where one secret value comes from. Stored values have no caller-chosen id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "SlotWire", into = "SlotWire")]
pub enum SecretSlot {
    /// No value supplied yet.
    Unset,
    /// A source managed by the person.
    Ref(SecretRef),
    /// A value held in fleet's vault under the derived server/slot key.
    Stored,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum SlotWire {
    Unset {},
    Ref {
        #[serde(rename = "ref")]
        reference: SecretRef,
    },
    Stored {},
}
impl From<SlotWire> for SecretSlot {
    fn from(slot: SlotWire) -> Self {
        match slot {
            SlotWire::Unset {} => Self::Unset,
            SlotWire::Ref { reference } => Self::Ref(reference),
            SlotWire::Stored {} => Self::Stored,
        }
    }
}
impl From<SecretSlot> for SlotWire {
    fn from(slot: SecretSlot) -> Self {
        match slot {
            SecretSlot::Unset => Self::Unset {},
            SecretSlot::Ref(reference) => Self::Ref { reference },
            SecretSlot::Stored => Self::Stored {},
        }
    }
}

/// A slot's identity, scoped to a single server.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum McpSecretSlotId {
    /// Environment variable (stdio).
    Env {
        /// Variable name.
        key: String,
    },
    /// HTTP header (case insensitive).
    Header {
        /// Header name.
        name: String,
    },
    /// Bearer credential.
    Bearer,
    /// OAuth client credential.
    ClientSecret,
}
impl McpSecretSlotId {
    /// Stable, collision-free slot component of the vault's logical key.
    #[must_use]
    pub fn key(&self) -> String {
        match self {
            Self::Env { key } => format!("env/{key}"),
            Self::Header { name } => format!("header/{}", name.to_ascii_lowercase()),
            Self::Bearer => "bearer".into(),
            Self::ClientSecret => "client-secret".into(),
        }
    }
}

/// How to reach the MCP server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum McpServerTransport {
    /// A subprocess launched by the harness.
    Stdio {
        /// Executable (config, not a credential).
        command: String,
        /// Arguments (config, not credentials).
        args: Vec<String>,
        /// Environment variable names and secret slots.
        env: Vec<(String, SecretSlot)>,
    },
    /// A streamable HTTP endpoint.
    Http {
        /// HTTP(S) URL without userinfo, query or fragment.
        url: String,
        /// Header names and secret slots.
        headers: Vec<(String, SecretSlot)>,
    },
}

/// Allowed IPv4 loopback redirect host.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CallbackHost {
    /// IPv4 loopback literal.
    #[serde(rename = "127.0.0.1")]
    Loopback127,
    /// Provider-registered localhost name.
    #[serde(rename = "localhost")]
    Localhost,
}
/// A provider's fixed loopback redirect.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpCallback {
    /// Loopback host.
    pub host: CallbackHost,
    /// Port (zero requests an ephemeral port).
    pub port: u16,
    /// Absolute callback path.
    pub path: String,
}
/// Authentication owned by fleet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum McpAuth {
    /// No additional authentication.
    None,
    /// Authorization bearer header.
    Bearer {
        /// Credential slot.
        secret: SecretSlot,
    },
    /// OAuth credentials are owned and refreshed by fleet.
    #[serde(rename = "oauth")]
    OAuth {
        /// Requested scopes.
        scopes: Vec<String>,
        /// Public client id for providers without dynamic registration.
        client_id: Option<String>,
        /// Optional client credential.
        client_secret: SecretSlot,
        /// Optional registered redirect.
        callback: Option<McpCallback>,
    },
}
/// Provenance, without imported credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum McpServerSource {
    /// Created by the person.
    User,
    /// Imported config only.
    Import {
        /// Source tool.
        tool: String,
        /// Source item identity.
        item: String,
    },
}
/// Public catalog config; never contains secret values.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpServerConfig {
    /// Unique catalog key.
    pub name: McpServerName,
    /// Optional description.
    pub description: Option<String>,
    /// Transport and secret slots.
    pub transport: McpServerTransport,
    /// Authentication.
    pub auth: McpAuth,
    /// Provenance.
    pub source: McpServerSource,
}
/// Derived readiness, including the current OAuth sign-in state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum McpServerStatus {
    /// All static slots filled.
    Ready,
    /// Unfilled slot keys.
    NeedsValue {
        /// Missing slot keys, in configuration order.
        keys: Vec<String>,
    },
    /// OAuth sign-in required.
    NeedsSignIn,
}
/// A versioned catalog row plus derived readiness.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpServerEntry {
    /// Config only.
    pub config: McpServerConfig,
    /// Optimistic concurrency version.
    pub revision: u64,
    /// Creation time.
    pub created_at: Timestamp,
    /// Last mutation time.
    pub updated_at: Timestamp,
    /// Public sign-in state; never contains credentials.
    #[serde(default, skip_serializing_if = "McpAuthState::is_none")]
    pub auth_state: McpAuthState,
    /// Derived readiness.
    pub status: McpServerStatus,
}

/// Public OAuth state, safe for catalogs, events and session fingerprints.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum McpAuthState {
    /// Authentication is not OAuth.
    #[default]
    None,
    /// A fresh sign-in is required.
    SignedOut {
        /// Why the previous grant stopped being usable.
        reason: Option<SignOutReason>,
    },
    /// A loopback or pasted callback is pending.
    SigningIn,
    /// A usable token set is held privately by the daemon.
    SignedIn {
        /// Access-token expiry, if supplied by the provider.
        expires_at: Option<Timestamp>,
        /// Granted scopes.
        scopes: Vec<String>,
    },
    /// A transient refresh failure is being retried.
    RefreshFailing {
        /// First failure time.
        since: Timestamp,
        /// Next scheduled attempt.
        retry_at: Timestamp,
    },
    /// An auth state introduced by a newer daemon. Treat it as unavailable.
    #[serde(other)]
    Unknown,
}
impl McpAuthState {
    /// Whether this state is the default for a non-OAuth server.
    #[must_use]
    pub fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    /// Whether an existing grant can still serve gateway requests.
    #[must_use]
    pub fn is_signed_in(&self) -> bool {
        matches!(self, Self::SignedIn { .. } | Self::RefreshFailing { .. })
    }
}

/// Value-free explanation for a grant becoming unavailable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SignOutReason {
    /// The access token expired before refresh succeeded.
    Expired,
    /// The authorization server rejected the refresh grant.
    RefreshRefused,
    /// The person signed out.
    Revoked,
    /// The configured target changed.
    ServerChanged,
    /// The OS keychain that seals stored sign-ins is unavailable, locked or
    /// refused access, so a sign-in can be neither read nor stored.
    StorageUnavailable,
    /// A reason introduced by a newer daemon.
    #[serde(other)]
    Unknown,
}

/// Details a client needs to open an authorization page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpSignInStarted {
    /// Attempt identity.
    pub attempt: McpSignInId,
    /// Authorization page; opened by the client only.
    pub authorize_url: String,
    /// Exact loopback redirect URI.
    pub redirect_uri: String,
    /// Attempt deadline.
    pub expires_at: Timestamp,
}

/// Outcome of a managed MCP sign-in. Failure fields never contain provider bodies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum McpSignInResult {
    /// The grant was committed to the vault.
    SignedIn {
        /// Updated public catalog entry.
        entry: Box<McpServerEntry>,
    },
    /// The person denied access.
    Denied,
    /// Callback state or advertised issuer did not match.
    StateMismatch,
    /// The ten-minute deadline elapsed.
    Expired,
    /// The client cancelled this attempt.
    Cancelled,
    /// A later attempt replaced this one.
    Replaced,
    /// The catalog revision or exact configured URL changed.
    ServerChanged,
    /// Metadata discovery failed with a value-free reason.
    DiscoveryFailed {
        /// Safe error category.
        reason: String,
    },
    /// Client registration failed with a value-free reason.
    RegistrationFailed {
        /// Safe error category.
        reason: String,
    },
    /// Token exchange failed.
    ExchangeFailed {
        /// HTTP response status, when available.
        status: Option<u16>,
    },
    /// The private token set could not be stored.
    Storage,
}

/// Local sign-out always completes before best-effort provider revocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpSignOutResult {
    /// Updated public catalog entry.
    pub entry: McpServerEntry,
    /// Whether the provider accepted revocation.
    pub revoked: bool,
}

impl McpServerEntry {
    /// Recomputes readiness from config and the public authentication state.
    pub fn derive_status(&mut self) {
        self.status = self.config.status_with_auth(&self.auth_state);
    }
}

impl McpServerConfig {
    /// Checks bounded sizes, transport/auth compatibility and URL/key syntax.
    ///
    /// # Errors
    /// Returns a value-free reason for invalid input.
    /// [`validate`](Self::validate) plus the rules a new or edited record must
    /// meet but a stored one may predate (stored rows are read with `validate`
    /// alone, so tightening these never turns an old row into corruption):
    /// no dot segment or encoded dot in an HTTP URL path, and no OAuth client
    /// secret without a client id.
    ///
    /// # Errors
    ///
    /// The first rule the config breaks.
    pub fn validate_for_write(&self) -> Result<(), McpConfigError> {
        self.validate_write_rules(None)
    }

    /// Checks write rules against `previous`, allowing unchanged stored `file:` slots.
    ///
    /// # Errors
    ///
    /// The first rule the config breaks.
    pub fn validate_for_update(&self, previous: &Self) -> Result<(), McpConfigError> {
        self.validate_write_rules(Some(previous))
    }

    fn validate_write_rules(&self, previous: Option<&Self>) -> Result<(), McpConfigError> {
        self.validate()?;
        if let McpServerTransport::Http { url, .. } = &self.transport
            && url
                .split_once("://")
                .and_then(|(_, rest)| rest.split_once('/'))
                .is_some_and(|(_, path)| {
                    // Any encoded dot too: the gateway's route check refuses
                    // them all, so accepting one here would only fail later.
                    path.to_ascii_lowercase().contains("%2e")
                        || path.split('/').any(|segment| matches!(segment, "." | ".."))
                })
        {
            return Err(McpConfigError(
                "URL path must not contain dot segments or encoded dots",
            ));
        }
        if let McpAuth::OAuth {
            client_id: None,
            client_secret,
            ..
        } = &self.auth
            && !matches!(client_secret, SecretSlot::Unset)
        {
            return Err(McpConfigError("OAuth client secret requires a client id"));
        }
        let previous_slots: std::collections::HashMap<_, _> = previous
            .map(|prev| {
                prev.slots()
                    .into_iter()
                    .map(|(id, slot)| (id.key(), slot))
                    .collect()
            })
            .unwrap_or_default();
        for (id, slot) in self.slots() {
            if let SecretSlot::Ref(reference) = slot
                && let Some(path) = reference.0.strip_prefix("file:")
                && previous_slots.get(&id.key()).copied() != Some(slot)
                && !crate::file_uri::is_host_secret_file_path(path)
            {
                return Err(McpConfigError("invalid secret reference"));
            }
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<(), McpConfigError> {
        if self
            .description
            .as_ref()
            .is_some_and(|s| !text(s, 4096, true))
        {
            return Err(McpConfigError(
                "description exceeds its limit or contains NUL",
            ));
        }
        match &self.transport {
            McpServerTransport::Stdio { command, args, env } => {
                if !text(command, 4096, false)
                    || args.len() > 256
                    || args.iter().any(|s| !text(s, 4096, true))
                {
                    return Err(McpConfigError("invalid command or arguments"));
                }
                validate_pairs(env, false)?;
                if !matches!(self.auth, McpAuth::None) {
                    return Err(McpConfigError("authentication requires HTTP"));
                }
            }
            McpServerTransport::Http { url, headers } => {
                canonical_http_url(url)?;
                validate_pairs(headers, true)?;
                if !matches!(self.auth, McpAuth::None)
                    && headers
                        .iter()
                        .any(|(name, _)| name.eq_ignore_ascii_case("authorization"))
                {
                    return Err(McpConfigError("authorization header conflicts with auth"));
                }
            }
        }
        match &self.auth {
            McpAuth::None => {}
            McpAuth::Bearer { secret } => validate_slot(secret)?,
            McpAuth::OAuth {
                scopes,
                client_id,
                client_secret,
                callback,
            } => {
                if scopes.len() > 64
                    || scopes
                        .iter()
                        .any(|s| !text(s, 256, false) || s.chars().any(char::is_whitespace))
                    || client_id.as_ref().is_some_and(|s| !text(s, 1024, false))
                {
                    return Err(McpConfigError("invalid OAuth scopes or client id"));
                }
                validate_slot(client_secret)?;
                if callback.as_ref().is_some_and(|c| {
                    !text(&c.path, 1024, false)
                        || !c.path.starts_with('/')
                        || c.path.starts_with("//")
                        || c.path.contains(['?', '#', '\\'])
                        || c.path.chars().any(char::is_whitespace)
                }) {
                    return Err(McpConfigError("invalid callback path"));
                }
            }
        }
        if let McpServerSource::Import { tool, item } = &self.source
            && (!text(tool, 128, false) || !text(item, 1024, false))
        {
            return Err(McpConfigError("invalid import provenance"));
        }
        Ok(())
    }

    /// All slots with stable identities in configuration order.
    #[must_use]
    pub fn slots(&self) -> Vec<(McpSecretSlotId, &SecretSlot)> {
        let mut slots: Vec<_> = match &self.transport {
            McpServerTransport::Stdio { env, .. } => env
                .iter()
                .map(|(key, slot)| (McpSecretSlotId::Env { key: key.clone() }, slot))
                .collect(),
            McpServerTransport::Http { headers, .. } => headers
                .iter()
                .map(|(name, slot)| (McpSecretSlotId::Header { name: name.clone() }, slot))
                .collect(),
        };
        match &self.auth {
            McpAuth::None => {}
            McpAuth::Bearer { secret } => slots.push((McpSecretSlotId::Bearer, secret)),
            McpAuth::OAuth { client_secret, .. } => {
                slots.push((McpSecretSlotId::ClientSecret, client_secret));
            }
        }
        slots
    }

    /// Finds a slot; header names compare case insensitively.
    #[must_use]
    pub fn slot_mut(&mut self, id: &McpSecretSlotId) -> Option<&mut SecretSlot> {
        match (id, &mut self.transport, &mut self.auth) {
            (McpSecretSlotId::Env { key }, McpServerTransport::Stdio { env, .. }, _) => {
                env.iter_mut().find(|(k, _)| k == key).map(|(_, s)| s)
            }
            (McpSecretSlotId::Header { name }, McpServerTransport::Http { headers, .. }, _) => {
                headers
                    .iter_mut()
                    .find(|(k, _)| k.eq_ignore_ascii_case(name))
                    .map(|(_, s)| s)
            }
            (McpSecretSlotId::Bearer, _, McpAuth::Bearer { secret }) => Some(secret),
            (McpSecretSlotId::ClientSecret, _, McpAuth::OAuth { client_secret, .. }) => {
                Some(client_secret)
            }
            _ => None,
        }
    }

    /// Computes readiness without resolving person-managed references.
    #[must_use]
    pub fn status(&self) -> McpServerStatus {
        self.status_with_auth(&McpAuthState::None)
    }

    /// Computes readiness using the daemon's public OAuth state.
    #[must_use]
    pub fn status_with_auth(&self, auth_state: &McpAuthState) -> McpServerStatus {
        let oauth = matches!(self.auth, McpAuth::OAuth { .. });
        if oauth && !auth_state.is_signed_in() {
            return McpServerStatus::NeedsSignIn;
        }
        let keys: Vec<_> = self
            .slots()
            .into_iter()
            .filter(|(id, s)| {
                !matches!(id, McpSecretSlotId::ClientSecret) && matches!(s, SecretSlot::Unset)
            })
            .map(|(id, _)| id.key())
            .collect();
        if keys.is_empty() {
            McpServerStatus::Ready
        } else {
            McpServerStatus::NeedsValue { keys }
        }
    }
}

fn text(s: &str, max: usize, empty: bool) -> bool {
    (empty || !s.is_empty()) && s.len() <= max && !s.contains('\0')
}
fn env_key(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 256
        && !s.starts_with(|c: char| c.is_ascii_digit())
        && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
}
fn validate_pairs(pairs: &[(String, SecretSlot)], header: bool) -> Result<(), McpConfigError> {
    if pairs.len() > 128 {
        return Err(McpConfigError("too many secret slots"));
    }
    let mut seen = HashSet::new();
    for (key, slot) in pairs {
        let valid = if header {
            !key.is_empty()
                && key.len() <= 256
                && key
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&c))
        } else {
            env_key(key)
        };
        if !valid
            || !seen.insert(if header {
                key.to_ascii_lowercase()
            } else {
                key.clone()
            })
        {
            return Err(McpConfigError("invalid or duplicate slot name"));
        }
        validate_slot(slot)?;
    }
    Ok(())
}
fn validate_slot(slot: &SecretSlot) -> Result<(), McpConfigError> {
    let SecretSlot::Ref(reference) = slot else {
        return Ok(());
    };
    let s = reference.0.as_str();
    let valid = text(s, 4096, false)
        && if let Some(key) = s.strip_prefix("env:") {
            env_key(key)
        } else if let Some(path) = s.strip_prefix("file:") {
            crate::file_uri::is_host_secret_file_path(path)
                || path.starts_with('/')
                || path.starts_with("~/")
        } else if let Some(rest) = s.strip_prefix("keychain:") {
            rest.split_once('/')
                .is_some_and(|(a, b)| !a.is_empty() && !b.is_empty() && !rest.contains('\n'))
        } else {
            false
        };
    if valid {
        Ok(())
    } else {
        Err(McpConfigError("invalid secret reference"))
    }
}

/// Validates and normalizes the target URL (host case, default port and path).
///
/// # Errors
/// Rejects non-HTTP URLs, credentials, queries, fragments and malformed authorities.
pub fn canonical_http_url(raw: &str) -> Result<String, McpConfigError> {
    let bad =
        || McpConfigError("URL must be http(s) with a host, without userinfo, query or fragment");
    if !text(raw, 8192, false)
        || raw.contains(['?', '#', '\\'])
        || raw.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(bad());
    }
    let (scheme, rest) = raw.split_once("://").ok_or_else(bad)?;
    let scheme = scheme.to_ascii_lowercase();
    if scheme != "https" && scheme != "http" {
        return Err(bad());
    }
    let (authority, path) = rest.split_once('/').map_or((rest, ""), |(a, p)| (a, p));
    if authority.contains('@') {
        return Err(bad());
    }
    let (host, port) = if let Some(v6) = authority.strip_prefix('[') {
        let (ip, tail) = v6.split_once(']').ok_or_else(bad)?;
        let ip: std::net::Ipv6Addr = ip.parse().map_err(|_| bad())?;
        let port = if tail.is_empty() {
            None
        } else {
            Some(tail.strip_prefix(':').ok_or_else(bad)?)
        };
        (format!("[{ip}]"), port)
    } else {
        let (host, port) = authority
            .split_once(':')
            .map_or((authority, None), |(h, p)| (h, Some(p)));
        if host.is_empty()
            || !host
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b".-_".contains(&c))
        {
            return Err(bad());
        }
        (host.to_ascii_lowercase(), port)
    };
    let port = port.map(str::parse::<u16>).transpose().map_err(|_| bad())?;
    let port =
        port.filter(|p| !((scheme == "http" && *p == 80) || (scheme == "https" && *p == 443)));
    let authority = port.map_or(host.clone(), |p| format!("{host}:{p}"));
    // Normalize literal and percent-encoded dot segments while retaining every other path byte.
    let mut segments = Vec::new();
    let mut trailing = path.ends_with('/');
    for part in path.split('/') {
        let dots = part.to_ascii_lowercase().replace("%2e", ".");
        match dots.as_str() {
            "." => trailing = true,
            ".." => {
                segments.pop();
                trailing = true;
            }
            _ => {
                segments.push(part);
                trailing = part.is_empty();
            }
        }
    }
    let mut path = segments.join("/");
    if trailing && !path.is_empty() && !path.ends_with('/') {
        path.push('/');
    }
    Ok(format!("{scheme}://{authority}/{path}"))
}

/// Stored selections that enable one managed server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpServerUsage {
    /// Projects whose defaults enable the server.
    pub project_defaults: Vec<crate::ProjectId>,
    /// Newest sessions, bounded by `plugins::MAX_USAGE_SESSIONS`.
    pub sessions: Vec<crate::SessionId>,
    /// Exact count including ended sessions.
    pub session_total: u64,
    /// Sessions with a live harness.
    pub live_sessions: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    fn config() -> McpServerConfig {
        McpServerConfig {
            name: "server-1".parse().unwrap(),
            description: None,
            transport: McpServerTransport::Http {
                url: "https://example.com/mcp".into(),
                headers: vec![],
            },
            auth: McpAuth::None,
            source: McpServerSource::User,
        }
    }
    #[test]
    fn future_oauth_states_and_reasons_decode_conservatively() {
        let unknown: McpAuthState =
            serde_json::from_str(r#"{"kind":"newer_state","future":true}"#).unwrap();
        assert_eq!(unknown, McpAuthState::Unknown);
        assert!(!unknown.is_signed_in());
        let reason: SignOutReason = serde_json::from_str(r#""newer_reason""#).unwrap();
        assert_eq!(reason, SignOutReason::Unknown);
        let state: McpAuthState =
            serde_json::from_str(r#"{"kind":"signed_out","reason":"newer_reason"}"#).unwrap();
        assert_eq!(
            state,
            McpAuthState::SignedOut {
                reason: Some(SignOutReason::Unknown)
            }
        );
    }

    #[test]
    fn names_validate_at_the_serde_boundary() {
        for (s, valid) in [
            ("x", true),
            ("1-x", true),
            ("fleet", false),
            ("plugin-x", false),
            ("X", false),
            ("-a", false),
            ("", false),
            ("a/b", false),
        ] {
            assert_eq!(s.parse::<McpServerName>().is_ok(), valid, "{s}");
            assert_eq!(
                serde_json::from_value::<McpServerName>(serde_json::json!(s)).is_ok(),
                valid,
                "{s}"
            );
        }
        assert!(McpServerName::new("x".repeat(65)).is_err());
    }
    #[test]
    fn slot_serde_has_no_stored_identifier() {
        assert!(
            serde_json::from_value::<SecretSlot>(
                serde_json::json!({"kind":"stored","id":"another-server"})
            )
            .is_err()
        );
        for (slot, json) in [
            (SecretSlot::Unset, serde_json::json!({"kind":"unset"})),
            (
                SecretSlot::Ref(SecretRef("env:X".into())),
                serde_json::json!({"kind":"ref","ref":"env:X"}),
            ),
            (SecretSlot::Stored, serde_json::json!({"kind":"stored"})),
        ] {
            assert_eq!(serde_json::to_value(&slot).unwrap(), json);
            assert_eq!(serde_json::from_value::<SecretSlot>(json).unwrap(), slot);
        }
    }
    #[test]
    fn configuration_validation_table() {
        for (url, valid) in [
            ("https://example.com/mcp", true),
            ("http://[::1]:42/a", true),
            ("https://u:p@example.com", false),
            ("https://example.com/?k=secret", false),
            ("https://example.com/#x", false),
            ("ftp://example.com", false),
            ("https:///a", false),
            ("https://x:bad/", false),
            ("https://x:65536/", false),
            ("https://x\\a", false),
            ("https://example.com/./mcp", false),
            ("https://example.com/a/../mcp", false),
            ("https://example.com/%2e/mcp", false),
            ("https://example.com/%2E%2e/mcp", false),
            ("https://example.com/a/.%2E", false),
            ("https://example.com/a/%2e.", false),
            ("https://example.com/a/..", false),
            ("https://example.com/%2efile", false),
            ("https://example.com/foo..bar", true),
        ] {
            let mut c = config();
            c.transport = McpServerTransport::Http {
                url: url.into(),
                headers: vec![],
            };
            assert_eq!(c.validate_for_write().is_ok(), valid, "{url}");
            if url.contains("%2e") || url.contains("%2E") || url.contains("/.") {
                // A stored row that predates the write rule still loads.
                let shape_ok = canonical_http_url(url).is_ok();
                assert_eq!(c.validate().is_ok(), shape_ok, "{url} (load)");
            }
        }
        for (client_id, client_secret, valid) in [
            (None, SecretSlot::Unset, true),
            (
                None,
                SecretSlot::Ref(SecretRef("env:OAUTH_CLIENT_SECRET".into())),
                false,
            ),
            (None, SecretSlot::Stored, false),
            (Some("public-client".to_owned()), SecretSlot::Unset, true),
            (
                Some("public-client".to_owned()),
                SecretSlot::Ref(SecretRef("env:OAUTH_CLIENT_SECRET".into())),
                true,
            ),
            (Some("public-client".to_owned()), SecretSlot::Stored, true),
        ] {
            let mut c = config();
            c.auth = McpAuth::OAuth {
                scopes: vec![],
                client_id,
                client_secret,
                callback: None,
            };
            assert_eq!(c.validate_for_write().is_ok(), valid, "{:?}", c.auth);
            assert!(c.validate().is_ok(), "a stored row still loads");
            if !valid {
                assert_eq!(
                    c.validate_for_write(),
                    Err(McpConfigError("OAuth client secret requires a client id"))
                );
            }
        }
        for headers in [
            vec![("bad header".into(), SecretSlot::Unset)],
            vec![
                ("X-Key".into(), SecretSlot::Unset),
                ("x-key".into(), SecretSlot::Stored),
            ],
            vec![("x".into(), SecretSlot::Ref(SecretRef("vault:other".into())))],
        ] {
            let mut c = config();
            c.transport = McpServerTransport::Http {
                url: "https://example.com".into(),
                headers,
            };
            assert!(c.validate().is_err());
        }
        let mut c = config();
        c.transport = McpServerTransport::Stdio {
            command: "npx".into(),
            args: vec![],
            env: vec![("1BAD".into(), SecretSlot::Unset)],
        };
        assert!(c.validate().is_err());
        c.transport = McpServerTransport::Stdio {
            command: "npx".into(),
            args: vec![],
            env: vec![],
        };
        c.auth = McpAuth::OAuth {
            scopes: vec![],
            client_id: None,
            client_secret: SecretSlot::Unset,
            callback: None,
        };
        assert!(c.validate().is_err());
    }
    #[test]
    fn dot_segment_url_error_names_the_rejected_path_shape() {
        let mut c = config();
        c.transport = McpServerTransport::Http {
            url: "https://example.com/a/%2E./mcp".into(),
            headers: vec![],
        };
        assert_eq!(
            c.validate_for_write(),
            Err(McpConfigError(
                "URL path must not contain dot segments or encoded dots"
            ))
        );
    }

    #[test]
    fn configuration_limits_and_callback_validation() {
        let mut cases = Vec::new();
        let mut c = config();
        c.description = Some("x".repeat(4097));
        cases.push(("description", c));
        let mut c = config();
        c.transport = McpServerTransport::Stdio {
            command: "npx".into(),
            args: vec!["x".into(); 257],
            env: vec![],
        };
        cases.push(("argument count", c));
        let mut c = config();
        c.transport = McpServerTransport::Stdio {
            command: "npx".into(),
            args: vec!["x".repeat(4097)],
            env: vec![],
        };
        cases.push(("argument length", c));
        let mut c = config();
        c.transport = McpServerTransport::Http {
            url: "https://example.com".into(),
            headers: (0..129)
                .map(|i| (format!("X-{i}"), SecretSlot::Unset))
                .collect(),
        };
        cases.push(("slot count", c));
        let mut c = config();
        c.auth = McpAuth::OAuth {
            scopes: vec!["x".into(); 65],
            client_id: None,
            client_secret: SecretSlot::Unset,
            callback: None,
        };
        cases.push(("scope count", c));
        for path in [
            "relative",
            "//host",
            "/callback?secret",
            "/callback#fragment",
            "/bad\npath",
        ] {
            let mut c = config();
            c.auth = McpAuth::OAuth {
                scopes: vec![],
                client_id: None,
                client_secret: SecretSlot::Unset,
                callback: Some(McpCallback {
                    host: CallbackHost::Localhost,
                    port: 3118,
                    path: path.into(),
                }),
            };
            cases.push(("callback path", c));
        }
        for (label, c) in cases {
            assert!(c.validate().is_err(), "{label}");
        }
        let callback = serde_json::json!({"host":"localhost","port":3118,"path":"/callback"});
        let callback: McpCallback = serde_json::from_value(callback).unwrap();
        let mut c = config();
        c.auth = McpAuth::OAuth {
            scopes: vec!["tools.read".into()],
            client_id: Some("public-id".into()),
            client_secret: SecretSlot::Unset,
            callback: Some(callback),
        };
        c.validate().unwrap();
        assert!(
            serde_json::from_value::<McpCallback>(
                serde_json::json!({"host":"0.0.0.0","port":1,"path":"/"})
            )
            .is_err()
        );
    }

    #[test]
    fn canonical_targets_and_oauth_status() {
        assert_eq!(
            canonical_http_url("HTTPS://EXAMPLE.COM:443/a/../mcp").unwrap(),
            "https://example.com/mcp"
        );
        let mut c = config();
        c.auth = McpAuth::OAuth {
            scopes: vec![],
            client_id: None,
            client_secret: SecretSlot::Unset,
            callback: None,
        };
        assert_eq!(c.status(), McpServerStatus::NeedsSignIn);
    }
    #[test]
    fn oauth_readiness_uses_auth_state_and_optional_client_secret() {
        let mut c = config();
        c.auth = McpAuth::OAuth {
            scopes: vec![],
            client_id: Some("client".into()),
            client_secret: SecretSlot::Unset,
            callback: None,
        };
        for auth in [
            McpAuthState::None,
            McpAuthState::SignedOut { reason: None },
            McpAuthState::SigningIn,
        ] {
            assert_eq!(c.status_with_auth(&auth), McpServerStatus::NeedsSignIn);
        }
        let signed_in = McpAuthState::SignedIn {
            expires_at: Some(Timestamp(60_000)),
            scopes: vec!["read".into()],
        };
        assert_eq!(c.status_with_auth(&signed_in), McpServerStatus::Ready);
        c.transport = McpServerTransport::Http {
            url: "https://example.com/mcp".into(),
            headers: vec![("x-key".into(), SecretSlot::Unset)],
        };
        assert_eq!(
            c.status_with_auth(&signed_in),
            McpServerStatus::NeedsValue {
                keys: vec!["header/x-key".into()]
            }
        );
    }

    #[test]
    fn old_catalog_entry_defaults_to_non_oauth_auth_state() {
        let old = serde_json::json!({"config":config(),"revision":1,"created_at":0,"updated_at":0,"status":{"kind":"ready"}});
        let entry: McpServerEntry = serde_json::from_value(old.clone()).unwrap();
        assert_eq!(entry.auth_state, McpAuthState::None);
        assert_eq!(serde_json::to_value(entry).unwrap(), old);
    }

    #[test]
    fn secret_file_slot_validation_follows_host_path_rules() {
        let with_ref = |raw: &str| {
            let mut c = config();
            c.auth = McpAuth::Bearer {
                secret: SecretSlot::Ref(SecretRef(raw.into())),
            };
            c
        };
        assert!(with_ref("file:~/sub/token").validate_for_write().is_ok());
        for bad in [r"file:~\..\x", "file:C:rel", "file:relative/tok", "file:"] {
            assert!(with_ref(bad).validate().is_err(), "{bad}");
            assert!(with_ref(bad).validate_for_write().is_err(), "{bad}");
        }
        #[cfg(windows)]
        {
            for ok in [
                r"file:C:\tokens\tok",
                "file:C:/tokens/tok",
                r"file:\\?\C:\tokens\tok",
                r"file:~\sub\tok",
                "file:~/sub/tok",
            ] {
                assert!(with_ref(ok).validate().is_ok(), "{ok}");
                assert!(with_ref(ok).validate_for_write().is_ok(), "{ok}");
            }
            for stored in [
                "file:/etc/tok",
                "file://?/C:/tokens/tok",
                "file:~/",
                "file:~/../shared/token",
                r"file:~/C:\x",
                "file:~///127.0.0.1/share/tok",
                "file://127.0.0.1/share/tok",
                "file://?/UNC/127.0.0.1/share/tok",
                "file://./pipe/x",
            ] {
                let row = with_ref(stored);
                assert!(row.validate().is_ok(), "{stored}");
                assert!(row.validate_for_write().is_err(), "{stored}");
                assert!(row.validate_for_update(&row).is_ok(), "{stored}");
            }
            assert!(with_ref(r"file:C:\CON").validate().is_err());
            assert!(with_ref(r"file:C:\CON").validate_for_write().is_err());
        }
        #[cfg(not(windows))]
        {
            for ok in [
                "file:/etc/tok",
                "file:~/sub/token",
                "file:~/../shared/token",
                "file:~/C:token",
                "file:~/",
            ] {
                assert!(with_ref(ok).validate().is_ok(), "{ok}");
                assert!(with_ref(ok).validate_for_write().is_ok(), "{ok}");
            }
            for bad in [r"file:C:\tokens\tok", r"file:~\sub\tok"] {
                assert!(with_ref(bad).validate().is_err(), "{bad}");
                assert!(with_ref(bad).validate_for_write().is_err(), "{bad}");
            }
        }
    }
}
