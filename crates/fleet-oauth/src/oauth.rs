use std::collections::HashSet;
use std::fmt;
use std::time::SystemTime;

use bytes::Bytes;
use http::header::{AUTHORIZATION, CONTENT_TYPE};
use http::{HeaderMap, HeaderValue, Method};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::address::ParsedUrl;
use crate::http::{HttpResponse, request};
use crate::{
    AddressPolicy, DiscoveryStep, OAuthError, Pkce, Secret, State, TerminalError, TokenError,
};

/// RFC 9728 protected-resource metadata fields consumed by this crate.
#[derive(Clone, Serialize, Deserialize)]
pub struct ProtectedResourceMetadata {
    /// Canonical resource identifier, required during discovery and restoration.
    pub resource: Option<String>,
    /// Authorization-server issuers that can protect this resource.
    #[serde(default)]
    pub authorization_servers: Vec<String>,
    /// Scopes advertised for the protected resource.
    #[serde(default)]
    pub scopes_supported: Vec<String>,
}

impl fmt::Debug for ProtectedResourceMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProtectedResourceMetadata")
            .field(
                "resource",
                &self.resource.as_ref().map(|_| "<resource URL>"),
            )
            .field("authorization_servers", &self.authorization_servers.len())
            .field("scopes_supported", &self.scopes_supported)
            .finish()
    }
}

/// RFC 8414 or `OpenID` Connect authorization-server metadata fields used here.
#[derive(Clone, Serialize, Deserialize)]
pub struct AuthorizationServerMetadata {
    /// Issuer identifier.
    pub issuer: String,
    /// Authorization endpoint.
    pub authorization_endpoint: String,
    /// Token endpoint.
    pub token_endpoint: String,
    /// Optional dynamic registration endpoint.
    pub registration_endpoint: Option<String>,
    /// Optional token revocation endpoint.
    pub revocation_endpoint: Option<String>,
    /// PKCE methods supported by the server.
    #[serde(default)]
    pub code_challenge_methods_supported: Vec<String>,
    /// Whether authorization responses must include RFC 9207 `iss`.
    #[serde(default)]
    pub authorization_response_iss_parameter_supported: bool,
    /// Authentication methods accepted at the token endpoint.
    #[serde(default)]
    pub token_endpoint_auth_methods_supported: Vec<String>,
    /// Scopes advertised by the authorization server.
    #[serde(default)]
    pub scopes_supported: Vec<String>,
}

impl fmt::Debug for AuthorizationServerMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthorizationServerMetadata")
            .field("issuer", &"<issuer URL>")
            .field("authorization_endpoint", &"<endpoint URL>")
            .field("token_endpoint", &"<endpoint URL>")
            .field(
                "registration_endpoint",
                &self
                    .registration_endpoint
                    .as_ref()
                    .map(|_| "<endpoint URL>"),
            )
            .field(
                "revocation_endpoint",
                &self.revocation_endpoint.as_ref().map(|_| "<endpoint URL>"),
            )
            .field(
                "code_challenge_methods_supported",
                &self.code_challenge_methods_supported,
            )
            .field(
                "authorization_response_iss_parameter_supported",
                &self.authorization_response_iss_parameter_supported,
            )
            .field(
                "token_endpoint_auth_methods_supported",
                &self.token_endpoint_auth_methods_supported,
            )
            .field("scopes_supported", &self.scopes_supported)
            .finish()
    }
}

/// What a [`Discovery`] holds, minus its address policy, for storing between
/// daemon runs. Endpoint URLs are not secrets; every request made with a
/// restored discovery still resolves and checks its destination.
#[derive(Clone, Serialize, Deserialize)]
pub struct DiscoverySnapshot {
    resource: String,
    protected_resource_metadata: ProtectedResourceMetadata,
    authorization_server: AuthorizationServerMetadata,
    scopes_supported: Vec<String>,
}

impl fmt::Debug for DiscoverySnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DiscoverySnapshot").finish_non_exhaustive()
    }
}

/// Validated endpoints and metadata for one protected resource.
#[derive(Clone)]
pub struct Discovery {
    resource: String,
    protected_resource_metadata: ProtectedResourceMetadata,
    authorization_server: AuthorizationServerMetadata,
    scopes_supported: Vec<String>,
    address_policy: AddressPolicy,
}

impl std::fmt::Debug for Discovery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Discovery")
            .field("resource", &"<validated resource URL>")
            .field("issuer", &"<validated issuer URL>")
            .field("authorization_endpoint", &"<validated endpoint>")
            .field("token_endpoint", &"<validated endpoint>")
            .field(
                "registration_endpoint",
                &self
                    .authorization_server
                    .registration_endpoint
                    .as_ref()
                    .map(|_| "<validated endpoint>"),
            )
            .field(
                "revocation_endpoint",
                &self
                    .authorization_server
                    .revocation_endpoint
                    .as_ref()
                    .map(|_| "<validated endpoint>"),
            )
            .field(
                "authorization_iss_parameter_supported",
                &self
                    .authorization_server
                    .authorization_response_iss_parameter_supported,
            )
            .field(
                "token_endpoint_auth_methods_supported",
                &self
                    .authorization_server
                    .token_endpoint_auth_methods_supported,
            )
            .field("scopes_supported", &self.scopes_supported)
            .field("address_policy", &self.address_policy)
            .field("protected_resource_metadata", &"<validated metadata>")
            .finish()
    }
}

impl Discovery {
    /// The storable part of this discovery (no address policy).
    #[must_use]
    pub fn snapshot(&self) -> DiscoverySnapshot {
        DiscoverySnapshot {
            resource: self.resource.clone(),
            protected_resource_metadata: self.protected_resource_metadata.clone(),
            authorization_server: self.authorization_server.clone(),
            scopes_supported: self.scopes_supported.clone(),
        }
    }

    /// Restores a stored discovery without network. The address policy is
    /// derived again from the resource URL (never stored), the PKCE and issuer
    /// invariants are re-checked, and every later request still resolves and
    /// checks its destination under that policy.
    ///
    /// # Errors
    ///
    /// [`OAuthError::InvalidMetadata`] or [`OAuthError::PkceS256Required`] when
    /// the snapshot no longer holds the invariants [`discover`] enforced.
    pub fn from_snapshot(snapshot: DiscoverySnapshot) -> Result<Self, OAuthError> {
        let resource = snapshot.resource;
        let canonical = ParsedUrl::parse(&resource)?.canonical();
        // The bound resource is the advertised string verbatim. A record from
        // before that rule holds its canonical form instead.
        let bound = snapshot
            .protected_resource_metadata
            .resource
            .as_deref()
            .is_some_and(|advertised| {
                advertised == resource
                    || (canonical == resource
                        && ParsedUrl::parse(advertised)
                            .is_ok_and(|url| url.canonical() == resource))
            });
        if !bound
            || !snapshot
                .protected_resource_metadata
                .authorization_servers
                .contains(&snapshot.authorization_server.issuer)
        {
            return Err(OAuthError::InvalidMetadata);
        }
        if !snapshot
            .authorization_server
            .code_challenge_methods_supported
            .iter()
            .any(|method| method == "S256")
        {
            return Err(OAuthError::PkceS256Required);
        }
        Ok(Self {
            address_policy: AddressPolicy::for_resource(&resource)?,
            resource,
            protected_resource_metadata: snapshot.protected_resource_metadata,
            authorization_server: snapshot.authorization_server,
            scopes_supported: snapshot.scopes_supported,
        })
    }

    /// The resource identifier the protected-resource metadata advertised,
    /// verbatim (equal to the server URL, or covering it), sent as the RFC
    /// 8707 `resource` parameter.
    pub fn resource(&self) -> &str {
        &self.resource
    }

    /// Validated authorization-server issuer.
    pub fn issuer(&self) -> &str {
        &self.authorization_server.issuer
    }

    /// Validated authorization endpoint.
    pub fn authorization_endpoint(&self) -> &str {
        &self.authorization_server.authorization_endpoint
    }

    /// Validated token endpoint.
    pub fn token_endpoint(&self) -> &str {
        &self.authorization_server.token_endpoint
    }

    /// Validated registration endpoint, if advertised.
    pub fn registration_endpoint(&self) -> Option<&str> {
        self.authorization_server.registration_endpoint.as_deref()
    }

    /// Validated revocation endpoint, if advertised.
    pub fn revocation_endpoint(&self) -> Option<&str> {
        self.authorization_server.revocation_endpoint.as_deref()
    }

    /// Whether the server advertises the RFC 9207 issuer parameter.
    pub fn authorization_iss_parameter_supported(&self) -> bool {
        self.authorization_server
            .authorization_response_iss_parameter_supported
    }

    /// Token endpoint client-authentication methods advertised by the server.
    pub fn token_endpoint_auth_methods_supported(&self) -> &[String] {
        &self
            .authorization_server
            .token_endpoint_auth_methods_supported
    }

    /// Union of resource and authorization-server supported scopes.
    pub fn scopes_supported(&self) -> &[String] {
        &self.scopes_supported
    }

    /// The address policy used to validate and pin discovered destinations.
    pub fn address_policy(&self) -> &AddressPolicy {
        &self.address_policy
    }

    /// The validated protected-resource metadata document.
    pub fn protected_resource_metadata(&self) -> &ProtectedResourceMetadata {
        &self.protected_resource_metadata
    }

    /// Rejects a missing or mismatching RFC 9207 issuer value when required.
    pub fn validate_callback_issuer(&self, callback_iss: Option<&str>) -> Result<(), OAuthError> {
        match (callback_iss, self.authorization_iss_parameter_supported()) {
            (Some(issuer), _) if issuer == self.issuer() => Ok(()),
            (Some(_), _) | (None, true) => Err(OAuthError::IssuerMismatch),
            (None, false) => Ok(()),
        }
    }
}

/// RFC 7591 dynamic client metadata sent to the registration endpoint.
#[derive(Clone, Debug, Serialize)]
pub struct ClientMetadata {
    /// Human-readable client name.
    pub client_name: String,
    /// Registered loopback redirects.
    pub redirect_uris: Vec<String>,
    /// OAuth grants requested for the client.
    pub grant_types: Vec<String>,
    /// OAuth response types requested for the client.
    pub response_types: Vec<String>,
    /// Token endpoint authentication method requested for the client.
    pub token_endpoint_auth_method: String,
}

impl ClientMetadata {
    /// Creates the standard Fleet public-client registration requested by D5.
    pub fn fleet(redirect_uri: impl Into<String>) -> Self {
        Self {
            client_name: "Fleet".to_owned(),
            redirect_uris: vec![redirect_uri.into()],
            grant_types: vec!["authorization_code".to_owned(), "refresh_token".to_owned()],
            response_types: vec!["code".to_owned()],
            token_endpoint_auth_method: "none".to_owned(),
        }
    }
}

/// OAuth client identity returned by registration or supplied by configuration.
#[derive(Clone, Debug)]
pub struct ClientRegistration {
    /// OAuth client identifier.
    pub client_id: String,
    /// Optional client secret, redacted when formatted.
    pub client_secret: Option<Secret>,
    /// Token endpoint authentication method selected for this client.
    pub token_endpoint_auth_method: String,
}

/// Token response and registration facts needed by the daemon token store.
///
/// A code exchange never inherits a refresh token from an earlier token set.
/// The caller decides whether an older refresh grant remains appropriate.
#[derive(Clone, Debug)]
pub struct TokenSet {
    /// Access token.
    pub access: Secret,
    /// Token type; defaults to `Bearer` when omitted by the provider.
    pub token_type: String,
    /// Refresh token returned by the exchange, if any.
    pub refresh: Option<Secret>,
    /// Absolute access-token expiry, if `expires_in` was returned.
    pub expires_at: Option<SystemTime>,
    /// Time the token response was received.
    pub issued_at: SystemTime,
    /// Scopes returned by the token endpoint.
    pub scopes: Vec<String>,
    /// Client registration that owns this token set.
    pub registration: ClientRegistration,
}

/// Discovers protected-resource and authorization-server metadata.
///
/// Loopback `http` is allowed only when `resource_url` itself names that
/// loopback origin. All other URLs must be HTTPS and resolve only to public
/// addresses. Connections to fetched endpoints use the checked address.
pub async fn discover(
    resource_url: &str,
    www_authenticate: Option<&str>,
) -> Result<Discovery, OAuthError> {
    let policy = AddressPolicy::for_resource(resource_url)?;
    discover_with_policy(resource_url, www_authenticate, &policy).await
}

/// Discovers metadata with an explicit address policy, useful for tests and
/// callers that have already selected a configured loopback origin.
///
/// The protected-resource metadata's `resource` must equal the server URL or
/// cover it (see `match_resource`): Slack's hosted server publishes
/// `https://mcp.slack.com` for `https://mcp.slack.com/mcp`. A covering
/// resource must come from its own RFC 9728 well-known URL. The
/// advertised identifier, verbatim, is what [`Discovery::resource`] answers and
/// what the RFC 8707 `resource` parameter sends, as the MCP TypeScript SDK and
/// Canopy do.
///
/// # Errors
///
/// [`OAuthError::Discovery`] naming the step that failed, wrapping a
/// value-free reason such as [`OAuthError::ResourceMismatch`].
pub async fn discover_with_policy(
    resource_url: &str,
    www_authenticate: Option<&str>,
    address_policy: &AddressPolicy,
) -> Result<Discovery, OAuthError> {
    let address_policy = address_policy.clone();
    let server_url = async {
        let server_url = ParsedUrl::parse(resource_url)?;
        address_policy
            .resolve_and_check(&server_url.canonical())
            .await?;
        Ok(server_url)
    }
    .await
    .map_err(OAuthError::at(DiscoveryStep::ServerUrl))?;

    let (resource, protected_resource_metadata, issuer) =
        protected_resource(&server_url, www_authenticate, &address_policy)
            .await
            .map_err(OAuthError::at(DiscoveryStep::ProtectedResourceMetadata))?;
    let authorization_server = authorization_server(&issuer, &address_policy)
        .await
        .map_err(OAuthError::at(DiscoveryStep::AuthorizationServerMetadata))?;

    for endpoint in [
        Some(authorization_server.authorization_endpoint.as_str()),
        Some(authorization_server.token_endpoint.as_str()),
        authorization_server.registration_endpoint.as_deref(),
        authorization_server.revocation_endpoint.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        address_policy
            .resolve_and_check(endpoint)
            .await
            .map_err(OAuthError::at(DiscoveryStep::Endpoints))?;
    }

    let mut scopes = Vec::new();
    let mut seen = HashSet::new();
    for scope in protected_resource_metadata
        .scopes_supported
        .iter()
        .chain(authorization_server.scopes_supported.iter())
    {
        if seen.insert(scope.clone()) {
            scopes.push(scope.clone());
        }
    }
    Ok(Discovery {
        resource,
        protected_resource_metadata,
        authorization_server,
        scopes_supported: scopes,
        address_policy,
    })
}

/// Fetches RFC 9728 metadata (the challenge URL first, else the well-known
/// locations) and answers the bound resource identifier (verbatim), the
/// document with its scopes validated, and the first authorization-server
/// issuer.
///
/// A resource wider than the server URL is accepted only from its own
/// RFC 9728 well-known URL. On a shared host, a tenant at `/tenant/mcp` can
/// publish metadata under its own path, but only the host's operator serves
/// `/.well-known/oauth-protected-resource`, so a tenant cannot widen the
/// token audience to the whole origin.
async fn protected_resource(
    server_url: &ParsedUrl,
    www_authenticate: Option<&str>,
    address_policy: &AddressPolicy,
) -> Result<(String, ProtectedResourceMetadata, String), OAuthError> {
    let (metadata_url, mut metadata): (String, ProtectedResourceMetadata) =
        if let Some(url) = resource_metadata_challenge(www_authenticate)? {
            let metadata = get_json(&url, address_policy).await?;
            (url, metadata)
        } else {
            let candidates = protected_resource_metadata_candidates(server_url);
            fetch_first_metadata(&candidates, address_policy).await?
        };
    let published = metadata
        .resource
        .clone()
        .ok_or(OAuthError::InvalidMetadata)?;
    let advertised = ParsedUrl::parse(&published)?;
    if match_resource(&advertised, server_url)? == ResourceMatch::Covering
        && !same_url(
            &ParsedUrl::parse(&metadata_url)?,
            &ParsedUrl::parse(&protected_resource_metadata_url(&advertised))?,
        )
    {
        return Err(OAuthError::ResourceMetadataLocation);
    }
    metadata.scopes_supported = validate_scopes(std::mem::take(&mut metadata.scopes_supported))?;
    let issuer = metadata
        .authorization_servers
        .first()
        .ok_or(OAuthError::InvalidMetadata)?
        .clone();
    if ParsedUrl::parse(&issuer)?.path_and_query.contains('?') {
        return Err(OAuthError::InvalidMetadata);
    }
    Ok((published, metadata, issuer))
}

/// Fetches RFC 8414 or `OpenID` metadata for `issuer` and checks the issuer
/// and PKCE S256 support.
async fn authorization_server(
    issuer: &str,
    address_policy: &AddressPolicy,
) -> Result<AuthorizationServerMetadata, OAuthError> {
    let candidates = authorization_server_metadata_candidates(&ParsedUrl::parse(issuer)?);
    let (_, metadata) =
        fetch_first_metadata::<AuthorizationServerMetadata>(&candidates, address_policy).await?;
    if metadata.issuer != issuer {
        return Err(OAuthError::IssuerMismatch);
    }
    if !metadata
        .code_challenge_methods_supported
        .iter()
        .any(|method| method == "S256")
    {
        return Err(OAuthError::PkceS256Required);
    }
    Ok(metadata)
}

/// How an advertised RFC 9728 `resource` relates to the server URL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResourceMatch {
    /// The same URL.
    Exact,
    /// A wider resource that covers the server URL.
    Covering,
}

/// Checks an advertised RFC 9728 `resource` against the server URL.
///
/// The advertised path must have no query, no empty segment (`//`) and no dot
/// segment (plain or `%2e`-encoded), even when the URL equals the server URL.
/// It covers the server URL when it has the same scheme, host (ASCII
/// case-insensitive) and port, and the server path equals the advertised
/// path (less one trailing `/`) or continues it after a `/`. So `/` covers
/// `/mcp` and `/mcp` covers `/mcp/v1`, but `/mcp` never covers `/mcpx`,
/// `/mcp//` covers nothing, and a sibling path never covers another.
///
/// fleet then sends the advertised string verbatim, because exact-match
/// authorization servers refuse an indicator with a `/` added to a pathless
/// origin (the MCP TypeScript SDK sends the metadata string as published for
/// this reason, its issue #1968, and so does Canopy).
fn match_resource(
    advertised: &ParsedUrl,
    server_url: &ParsedUrl,
) -> Result<ResourceMatch, OAuthError> {
    let path = &advertised.path_and_query;
    let dot_segment = path.split('/').any(|segment| {
        let decoded = segment.to_ascii_lowercase().replace("%2e", ".");
        decoded == "." || decoded == ".."
    });
    if path.contains('?') || path.contains("//") || dot_segment {
        return Err(OAuthError::ResourceMismatch);
    }
    if advertised.canonical() == server_url.canonical() {
        return Ok(ResourceMatch::Exact);
    }
    let prefix = path.strip_suffix('/').unwrap_or(path);
    let server_path = server_url.path_and_query.split('?').next().unwrap_or("/");
    let covered = same_origin(advertised, server_url)
        && (prefix.is_empty()
            || server_path
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('/')));
    if covered {
        Ok(ResourceMatch::Covering)
    } else {
        Err(OAuthError::ResourceMismatch)
    }
}

fn same_origin(left: &ParsedUrl, right: &ParsedUrl) -> bool {
    left.scheme == right.scheme
        && left.host.eq_ignore_ascii_case(&right.host)
        && left.port == right.port
}

fn same_url(left: &ParsedUrl, right: &ParsedUrl) -> bool {
    same_origin(left, right) && left.path_and_query == right.path_and_query
}

/// The RFC 9728 section 3.1 well-known URL of `resource`: the well-known path
/// goes between the host and the path, and a lone `/` path is dropped.
fn protected_resource_metadata_url(resource: &ParsedUrl) -> String {
    let path = resource.path_and_query.as_str();
    let suffix = if path == "/" { "" } else { path };
    format!(
        "{}/.well-known/oauth-protected-resource{suffix}",
        resource.origin()
    )
}

/// Most scopes fleet accepts from metadata or a challenge.
const MAX_SCOPES: usize = 64;
/// Most bytes of the space-joined scope list fleet accepts.
const MAX_SCOPE_BYTES: usize = 2048;

/// Checks advertised scopes and removes repeats, keeping the first order.
///
/// Each scope must be an RFC 6749 section 3.3 `scope-token` (one or more of
/// `%x21 / %x23-5B / %x5D-7E`), and the result must hold at most
/// [`MAX_SCOPES`] scopes and [`MAX_SCOPE_BYTES`] bytes when joined.
fn validate_scopes(scopes: impl IntoIterator<Item = String>) -> Result<Vec<String>, OAuthError> {
    let mut valid: Vec<String> = Vec::new();
    let mut joined_bytes = 0usize;
    for scope in scopes {
        let token = !scope.is_empty()
            && scope
                .bytes()
                .all(|byte| matches!(byte, 0x21 | 0x23..=0x5B | 0x5D..=0x7E));
        if !token {
            return Err(OAuthError::InvalidScope);
        }
        if valid.contains(&scope) {
            continue;
        }
        joined_bytes += scope.len() + usize::from(!valid.is_empty());
        valid.push(scope);
        if valid.len() > MAX_SCOPES || joined_bytes > MAX_SCOPE_BYTES {
            return Err(OAuthError::InvalidScope);
        }
    }
    Ok(valid)
}

/// The scopes in the `scope` parameter of a `WWW-Authenticate` challenge,
/// checked as advertised scopes are. Empty when there is no challenge or no
/// `scope` parameter.
///
/// # Errors
///
/// [`OAuthError::InvalidScope`] for an empty or invalid `scope` value, and
/// [`OAuthError::InvalidMetadata`] for a header that cannot be parsed.
pub fn challenge_scopes(www_authenticate: Option<&str>) -> Result<Vec<String>, OAuthError> {
    let Some(header) = www_authenticate else {
        return Ok(Vec::new());
    };
    match challenge_parameter(header, "scope")? {
        None => Ok(Vec::new()),
        Some(value) => validate_scopes(value.split(' ').map(str::to_owned)),
    }
}

/// The scopes a sign-in asks for, in the MCP authorization spec's order:
/// configured scopes, else the challenge's `scope`, else the protected
/// resource's `scopes_supported`, else none (the request omits `scope`).
/// The authorization server's scopes are never a fallback.
#[must_use]
pub fn select_scopes<'a>(
    configured: &'a [String],
    challenge: &'a [String],
    resource: &'a [String],
) -> &'a [String] {
    [configured, challenge, resource]
        .into_iter()
        .find(|scopes| !scopes.is_empty())
        .unwrap_or_default()
}

/// Builds the authorization URL with PKCE S256, state and the RFC 8707 resource.
pub fn authorize_url(
    discovery: &Discovery,
    client_id: &str,
    redirect_uri: &str,
    pkce: &Pkce,
    state: &State,
    scope: Option<&str>,
) -> Result<String, OAuthError> {
    if client_id.is_empty() || !valid_loopback_redirect(redirect_uri) {
        return Err(OAuthError::InvalidMetadata);
    }
    let mut endpoint = ParsedUrl::parse(discovery.authorization_endpoint())?;
    let mut parameters = vec![
        ("response_type", "code".to_owned()),
        ("client_id", client_id.to_owned()),
        ("redirect_uri", redirect_uri.to_owned()),
        ("code_challenge", pkce.challenge()),
        ("code_challenge_method", "S256".to_owned()),
        ("state", state.as_str().to_owned()),
        ("resource", discovery.resource.clone()),
    ];
    if let Some(scope) = scope.filter(|value| !value.trim().is_empty()) {
        parameters.push(("scope", scope.to_owned()));
    }
    let encoded = parameters
        .iter()
        .map(|(key, value)| format!("{}={}", form_encode(key), form_encode(value)))
        .collect::<Vec<_>>()
        .join("&");
    let separator = if endpoint.path_and_query.contains('?') {
        '&'
    } else {
        '?'
    };
    endpoint.path_and_query.push(separator);
    endpoint.path_and_query.push_str(&encoded);
    Ok(endpoint.canonical())
}

/// Registers a public Fleet client at an RFC 7591 endpoint.
pub async fn register(
    registration_endpoint: &str,
    metadata: ClientMetadata,
    address_policy: &AddressPolicy,
) -> Result<ClientRegistration, OAuthError> {
    let body = serde_json::to_vec(&metadata).map_err(|_| OAuthError::InvalidResponse)?;
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    let response = request(
        Method::POST,
        registration_endpoint,
        Bytes::from(body),
        headers,
        address_policy,
    )
    .await?;
    require_success(response.status)?;
    check_json_content_type(&response)?;
    let registration: RegistrationWire = parse_json(&response.body)?;
    let client_id = registration
        .client_id
        .filter(|client_id| !client_id.is_empty())
        .ok_or(OAuthError::InvalidResponse)?;
    Ok(ClientRegistration {
        client_id,
        client_secret: registration.client_secret.map(Secret::new),
        token_endpoint_auth_method: registration
            .token_endpoint_auth_method
            .unwrap_or(metadata.token_endpoint_auth_method),
    })
}

/// Sends one MCP `initialize` POST to `resource_url` (checked and pinned
/// under `address_policy`) and answers the `WWW-Authenticate` value of a 401 or
/// 403, which names the protected-resource metadata. `None` when the server
/// answers otherwise, sends no challenge, or keeps a stream open past the
/// request timeout: discovery then falls back to the well-known locations.
///
/// # Errors
///
/// [`OAuthError::Discovery`] without bodies or URLs: at
/// [`DiscoveryStep::ServerUrl`] when the URL fails to parse, resolve or meet
/// `address_policy`, and at [`DiscoveryStep::InitializeProbe`] when the
/// request fails.
pub async fn probe_initialize(
    resource_url: &str,
    address_policy: &AddressPolicy,
) -> Result<Option<String>, OAuthError> {
    address_policy
        .resolve_and_check(resource_url)
        .await
        .map_err(OAuthError::at(DiscoveryStep::ServerUrl))?;
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 0,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "fleet", "version": env!("CARGO_PKG_VERSION")},
        },
    });
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert(
        http::header::ACCEPT,
        HeaderValue::from_static("application/json, text/event-stream"),
    );
    let response = match request(
        Method::POST,
        resource_url,
        Bytes::from(body.to_string()),
        headers,
        address_policy,
    )
    .await
    {
        Ok(response) => response,
        Err(OAuthError::Timeout) => return Ok(None),
        Err(error) => return Err(OAuthError::at(DiscoveryStep::InitializeProbe)(error)),
    };
    if !matches!(response.status, 401 | 403) {
        return Ok(None);
    }
    // Several fields mean the same as one comma-joined field (RFC 9110), so a
    // `Bearer resource_metadata=` challenge after a `Basic` one still counts.
    let values: Vec<&str> = response
        .headers
        .get_all(http::header::WWW_AUTHENTICATE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .collect();
    Ok((!values.is_empty()).then(|| values.join(", ")))
}

/// Exchanges an authorization code for tokens.
pub async fn exchange_code(
    discovery: &Discovery,
    registration: &ClientRegistration,
    redirect_uri: &str,
    code: &Secret,
    pkce: &Pkce,
) -> Result<TokenSet, OAuthError> {
    let mut fields = vec![
        ("grant_type", "authorization_code".to_owned()),
        ("code", code.expose().to_owned()),
        ("redirect_uri", redirect_uri.to_owned()),
        ("code_verifier", pkce.verifier().expose().to_owned()),
        ("resource", discovery.resource.clone()),
    ];
    token_request(discovery, registration, &mut fields, None).await
}

/// Refreshes a token and keeps the old refresh token when the provider omits a
/// replacement. A replacement refresh token is stored as returned.
pub async fn refresh(
    discovery: &Discovery,
    registration: &ClientRegistration,
    refresh_token: &Secret,
) -> Result<TokenSet, OAuthError> {
    let mut fields = vec![
        ("grant_type", "refresh_token".to_owned()),
        ("refresh_token", refresh_token.expose().to_owned()),
        ("resource", discovery.resource.clone()),
    ];
    token_request(discovery, registration, &mut fields, Some(refresh_token)).await
}

/// Revokes a token when the server advertises an RFC 7009 endpoint.
///
/// The caller should treat this as best effort during sign-out. Network and
/// protocol errors are returned without response bodies or credential values.
pub async fn revoke(
    discovery: &Discovery,
    registration: &ClientRegistration,
    token: &Secret,
    token_type_hint: Option<&str>,
) -> Result<(), OAuthError> {
    let Some(endpoint) = discovery.revocation_endpoint() else {
        return Ok(());
    };
    let mut fields = vec![("token", token.expose().to_owned())];
    if let Some(hint) = token_type_hint {
        fields.push(("token_type_hint", hint.to_owned()));
    }
    let mut headers = HeaderMap::new();
    apply_client_auth(&mut fields, &mut headers, registration)?;
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/x-www-form-urlencoded"),
    );
    let response = request(
        Method::POST,
        endpoint,
        form_body(&fields),
        headers,
        discovery.address_policy(),
    )
    .await?;
    if matches!(response.status, 200 | 204) {
        Ok(())
    } else {
        Err(OAuthError::HttpStatus {
            status: response.status,
        })
    }
}

async fn token_request(
    discovery: &Discovery,
    registration: &ClientRegistration,
    fields: &mut Vec<(&'static str, String)>,
    previous_refresh: Option<&Secret>,
) -> Result<TokenSet, OAuthError> {
    let mut headers = HeaderMap::new();
    apply_client_auth(fields, &mut headers, registration)?;
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/x-www-form-urlencoded"),
    );
    let response = request(
        Method::POST,
        discovery.token_endpoint(),
        form_body(fields),
        headers,
        discovery.address_policy(),
    )
    .await?;
    check_json_content_type(&response)?;
    let wire: TokenWire = match parse_json(&response.body) {
        Ok(value) => value,
        Err(_) if !(200..300).contains(&response.status) => {
            return Err(TokenError::Transient.into());
        }
        Err(error) => return Err(error),
    };
    if let Some(error) = wire.error.as_deref() {
        if !matches!(response.status, 400 | 401) {
            return Err(TokenError::Transient.into());
        }
        return match TerminalError::from_code(error) {
            Some(terminal) => Err(TokenError::Terminal(terminal).into()),
            None => Err(TokenError::Transient.into()),
        };
    }
    if !(200..300).contains(&response.status) {
        return Err(TokenError::Transient.into());
    }
    let Some(access) = wire.access_token.filter(|value| !value.is_empty()) else {
        return Err(TokenError::Transient.into());
    };
    // It must fit an `Authorization: Bearer` header, or the grant is unusable.
    if !access.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(OAuthError::InvalidResponse);
    }
    let issued_at = SystemTime::now();
    let expires_at = wire
        .expires_in
        .map(|seconds| {
            issued_at
                .checked_add(std::time::Duration::from_secs(seconds))
                .ok_or(OAuthError::InvalidResponse)
        })
        .transpose()?;
    let refresh = wire
        .refresh_token
        .filter(|value| !value.is_empty())
        .map(Secret::new)
        .or_else(|| previous_refresh.cloned());
    let scopes = wire
        .scope
        .map(|scope| scope.split_ascii_whitespace().map(str::to_owned).collect())
        .unwrap_or_default();
    Ok(TokenSet {
        access: Secret::new(access),
        token_type: wire.token_type.unwrap_or_else(|| "Bearer".to_owned()),
        refresh,
        expires_at,
        issued_at,
        scopes,
        registration: registration.clone(),
    })
}

fn apply_client_auth(
    fields: &mut Vec<(&'static str, String)>,
    headers: &mut HeaderMap,
    registration: &ClientRegistration,
) -> Result<(), OAuthError> {
    match registration.token_endpoint_auth_method.as_str() {
        "none" => fields.push(("client_id", registration.client_id.clone())),
        "client_secret_basic" => {
            let secret = registration
                .client_secret
                .as_ref()
                .ok_or(TokenError::Transient)?;
            let credentials = format!(
                "{}:{}",
                form_encode(&registration.client_id),
                form_encode(secret.expose())
            );
            let encoded = data_encoding::BASE64.encode(credentials.as_bytes());
            let mut value = HeaderValue::from_str(&format!("Basic {encoded}"))
                .map_err(|_| OAuthError::InvalidResponse)?;
            value.set_sensitive(true);
            headers.insert(AUTHORIZATION, value);
        }
        "client_secret_post" => {
            let secret = registration
                .client_secret
                .as_ref()
                .ok_or(TokenError::Transient)?;
            fields.push(("client_id", registration.client_id.clone()));
            fields.push(("client_secret", secret.expose().to_owned()));
        }
        _ => return Err(TokenError::Transient.into()),
    }
    Ok(())
}

fn form_body(fields: &[(&str, String)]) -> Bytes {
    Bytes::from(
        fields
            .iter()
            .map(|(key, value)| format!("{}={}", form_encode(key), form_encode(value)))
            .collect::<Vec<_>>()
            .join("&"),
    )
}

fn form_encode(input: &str) -> String {
    let mut encoded = String::with_capacity(input.len());
    for byte in input.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'*' | b'-' | b'.' | b'_' => {
                encoded.push(char::from(byte));
            }
            b' ' => encoded.push('+'),
            _ => {
                encoded.push('%');
                encoded.push(char::from(hex_digit(byte >> 4)));
                encoded.push(char::from(hex_digit(byte & 0x0f)));
            }
        }
    }
    encoded
}

const fn hex_digit(value: u8) -> u8 {
    match value {
        0..=9 => b'0' + value,
        _ => b'A' + (value - 10),
    }
}

fn require_success(status: u16) -> Result<(), OAuthError> {
    if (200..300).contains(&status) {
        Ok(())
    } else {
        Err(OAuthError::HttpStatus { status })
    }
}

fn check_json_content_type(response: &HttpResponse) -> Result<(), OAuthError> {
    let Some(content_type) = response.headers.get(CONTENT_TYPE) else {
        return Ok(());
    };
    let content_type = content_type
        .to_str()
        .map_err(|_| OAuthError::ContentType)?
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    if content_type == "application/json"
        || content_type == "text/json"
        || content_type.ends_with("+json")
    {
        Ok(())
    } else {
        Err(OAuthError::ContentType)
    }
}

fn parse_json<T: DeserializeOwned>(body: &[u8]) -> Result<T, OAuthError> {
    serde_json::from_slice(body).map_err(|_| OAuthError::InvalidResponse)
}

fn resource_metadata_challenge(header: Option<&str>) -> Result<Option<String>, OAuthError> {
    let Some(header) = header else {
        return Ok(None);
    };
    match challenge_parameter(header, "resource_metadata")? {
        Some(value) if value.is_empty() => Err(OAuthError::InvalidMetadata),
        other => Ok(other),
    }
}

/// The first value of the auth-param `wanted` (ASCII case-insensitive) in a
/// `WWW-Authenticate` header, unquoted.
fn challenge_parameter(header: &str, wanted: &str) -> Result<Option<String>, OAuthError> {
    if !header.is_ascii() {
        return Err(OAuthError::InvalidMetadata);
    }
    let bytes = header.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        while index < bytes.len() && (bytes[index].is_ascii_whitespace() || bytes[index] == b',') {
            index += 1;
        }
        let start = index;
        while index < bytes.len()
            && !bytes[index].is_ascii_whitespace()
            && !matches!(bytes[index], b'=' | b',')
        {
            index += 1;
        }
        let name = &header[start..index];
        while index < bytes.len() && bytes[index].is_ascii_whitespace() {
            index += 1;
        }
        if index >= bytes.len() || bytes[index] != b'=' {
            if name.eq_ignore_ascii_case("bearer") || name.eq_ignore_ascii_case("basic") {
                continue;
            }
            while index < bytes.len() && bytes[index] != b',' {
                index += 1;
            }
            continue;
        }
        index += 1;
        while index < bytes.len() && bytes[index].is_ascii_whitespace() {
            index += 1;
        }
        let value = if index < bytes.len() && bytes[index] == b'"' {
            index += 1;
            let mut output = String::new();
            let mut closed = false;
            while index < bytes.len() {
                match bytes[index] {
                    b'\\' if index + 1 < bytes.len() => {
                        index += 1;
                        output.push(char::from(bytes[index]));
                        index += 1;
                    }
                    b'"' => {
                        index += 1;
                        closed = true;
                        break;
                    }
                    byte => {
                        output.push(char::from(byte));
                        index += 1;
                    }
                }
            }
            if !closed {
                return Err(OAuthError::InvalidMetadata);
            }
            output
        } else {
            let start = index;
            while index < bytes.len() && bytes[index] != b',' {
                index += 1;
            }
            header[start..index].trim().to_owned()
        };
        if name.eq_ignore_ascii_case(wanted) {
            return Ok(Some(value));
        }
        while index < bytes.len() && bytes[index] != b',' {
            index += 1;
        }
    }
    Ok(None)
}

fn protected_resource_metadata_candidates(resource: &ParsedUrl) -> Vec<String> {
    let path = resource
        .path_and_query
        .split('?')
        .next()
        .unwrap_or("/")
        .trim_end_matches('/');
    let path_suffix = if path.is_empty() { "" } else { path };
    let base = resource.origin();
    let path_form = format!("{base}/.well-known/oauth-protected-resource{path_suffix}");
    let root_form = format!("{base}/.well-known/oauth-protected-resource");
    if path_form == root_form {
        vec![path_form]
    } else {
        vec![path_form, root_form]
    }
}

fn authorization_server_metadata_candidates(issuer: &ParsedUrl) -> Vec<String> {
    let base = issuer.origin();
    let path = issuer
        .path_and_query
        .split('?')
        .next()
        .unwrap_or("/")
        .trim_end_matches('/');
    let suffix = if path.is_empty() { "" } else { path };
    let rfc8414 = format!("{base}/.well-known/oauth-authorization-server{suffix}");
    let oidc_inserted = format!("{base}/.well-known/openid-configuration{suffix}");
    let oidc_appended = if suffix.is_empty() {
        oidc_inserted.clone()
    } else {
        format!("{base}{suffix}/.well-known/openid-configuration")
    };
    let mut candidates = vec![rfc8414, oidc_inserted];
    if !candidates.contains(&oidc_appended) {
        candidates.push(oidc_appended);
    }
    candidates
}

async fn fetch_first_metadata<T: DeserializeOwned>(
    candidates: &[String],
    policy: &AddressPolicy,
) -> Result<(String, T), OAuthError> {
    let mut last_not_found = None;
    for candidate in candidates {
        match get_json(candidate, policy).await {
            Ok(value) => return Ok((candidate.clone(), value)),
            Err(error @ OAuthError::HttpStatus { status: 404 }) => last_not_found = Some(error),
            Err(error) => return Err(error),
        }
    }
    Err(last_not_found.unwrap_or(OAuthError::InvalidMetadata))
}

async fn get_json<T: DeserializeOwned>(url: &str, policy: &AddressPolicy) -> Result<T, OAuthError> {
    let response = request(Method::GET, url, Bytes::new(), HeaderMap::new(), policy).await?;
    require_success(response.status)?;
    check_json_content_type(&response)?;
    parse_json(&response.body)
}

fn valid_loopback_redirect(redirect_uri: &str) -> bool {
    let Ok(parsed) = ParsedUrl::parse(redirect_uri) else {
        return false;
    };
    parsed.scheme == "http"
        && crate::address::is_loopback_host(&parsed.host)
        && !parsed.path_and_query.contains('?')
}

#[derive(Deserialize)]
struct RegistrationWire {
    client_id: Option<String>,
    client_secret: Option<String>,
    token_endpoint_auth_method: Option<String>,
}

#[derive(Deserialize)]
struct TokenWire {
    access_token: Option<String>,
    token_type: Option<String>,
    #[serde(default, deserialize_with = "deserialize_expiry")]
    expires_in: Option<u64>,
    refresh_token: Option<String>,
    scope: Option<String>,
    error: Option<String>,
}

fn deserialize_expiry<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    // An absent field uses the default; explicit null and malformed values
    // must not silently become an unbounded grant.
    u64::deserialize(deserializer).map(Some)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;

    use http::{Request, Response};
    use http_body_util::{BodyExt as _, Full};
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use serde_json::{Value, json};
    use sha2::{Digest as _, Sha256};
    use tokio::net::TcpListener;
    use tokio::sync::Mutex;
    use tokio::task::JoinHandle;

    use super::*;

    type BoxResponse = Pin<Box<dyn Future<Output = Response<Full<Bytes>>> + Send>>;
    type Handler = Arc<dyn Fn(Request<Incoming>) -> BoxResponse + Send + Sync>;
    type Routes = Arc<Mutex<HashMap<String, StubResponse>>>;
    type TokenHandler = Arc<dyn Fn(&HashMap<String, String>) -> StubResponse + Send + Sync>;

    #[derive(Clone)]
    struct StubResponse {
        status: u16,
        content_type: Option<String>,
        body: Bytes,
    }

    impl StubResponse {
        fn json(status: u16, value: &Value) -> Self {
            Self {
                status,
                content_type: Some("application/json; charset=utf-8".to_owned()),
                body: Bytes::from(serde_json::to_vec(&value).expect("JSON value serializes")),
            }
        }

        fn plain(status: u16, value: &str) -> Self {
            Self {
                status,
                content_type: Some("text/plain".to_owned()),
                body: Bytes::from(value.to_owned()),
            }
        }

        fn response(self) -> Response<Full<Bytes>> {
            let mut builder = Response::builder().status(self.status);
            if let Some(content_type) = self.content_type {
                builder = builder.header("content-type", content_type);
            }
            builder
                .body(Full::new(self.body))
                .expect("stub response is valid")
        }
    }

    async fn start_stub(handler: Handler) -> (String, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback OAuth stub");
        let address = listener.local_addr().expect("bound address");
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let handler = handler.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |request| {
                        let handler = handler.clone();
                        async move { Ok::<_, std::convert::Infallible>(handler(request).await) }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        (format!("http://{address}"), task)
    }

    async fn start_static_stub() -> (String, Routes, JoinHandle<()>) {
        let routes: Routes = Arc::new(Mutex::new(HashMap::new()));
        let handler_routes = routes.clone();
        let handler: Handler = Arc::new(move |request| {
            let routes = handler_routes.clone();
            Box::pin(async move {
                let path = request.uri().path().to_owned();
                let response = routes
                    .lock()
                    .await
                    .get(&path)
                    .cloned()
                    .unwrap_or_else(|| StubResponse::plain(404, "not found"));
                response.response()
            })
        });
        let (origin, task) = start_stub(handler).await;
        (origin, routes, task)
    }

    async fn add_metadata(
        routes: &Routes,
        origin: &str,
        protected_resource_path: &str,
        authorization_server_path: &str,
        issuer: &str,
        challenge_methods: &[&str],
        with_revocation: bool,
    ) {
        let resource = format!("{origin}/mcp");
        routes.lock().await.insert(
            protected_resource_path.to_owned(),
            StubResponse::json(
                200,
                &json!({
                    "resource": resource,
                    "authorization_servers": [origin],
                    "scopes_supported": ["mcp", "tools"]
                }),
            ),
        );
        let mut server = json!({
            "issuer": issuer,
            "authorization_endpoint": format!("{origin}/authorize"),
            "token_endpoint": format!("{origin}/token"),
            "registration_endpoint": format!("{origin}/register"),
            "code_challenge_methods_supported": challenge_methods,
            "authorization_response_iss_parameter_supported": true,
            "token_endpoint_auth_methods_supported": ["none", "client_secret_basic", "client_secret_post"],
            "scopes_supported": ["profile", "mcp"]
        });
        if with_revocation {
            server["revocation_endpoint"] = json!(format!("{origin}/revoke"));
        }
        routes.lock().await.insert(
            authorization_server_path.to_owned(),
            StubResponse::json(200, &server),
        );
    }

    async fn discovered_stub(
        token_handler: TokenHandler,
        with_revocation: bool,
    ) -> (
        Discovery,
        Arc<Mutex<Vec<(String, HashMap<String, String>)>>>,
        JoinHandle<()>,
    ) {
        let routes: Routes = Arc::new(Mutex::new(HashMap::new()));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let handler_routes = routes.clone();
        let handler_requests = requests.clone();
        let handler: Handler = Arc::new(move |request| {
            let routes = handler_routes.clone();
            let requests = handler_requests.clone();
            let token_handler = token_handler.clone();
            Box::pin(async move {
                let path = request.uri().path().to_owned();
                let body = request
                    .into_body()
                    .collect()
                    .await
                    .map(http_body_util::Collected::to_bytes)
                    .unwrap_or_default();
                if path == "/token" || path == "/revoke" {
                    let form = parse_form(&body);
                    requests.lock().await.push((path.clone(), form.clone()));
                    if path == "/token" {
                        return token_handler(&form).response();
                    }
                    return Response::builder()
                        .status(200)
                        .body(Full::new(Bytes::new()))
                        .expect("empty revocation response is valid");
                }
                let response = routes
                    .lock()
                    .await
                    .get(&path)
                    .cloned()
                    .unwrap_or_else(|| StubResponse::plain(404, "not found"));
                response.response()
            })
        });
        let (origin, task) = start_stub(handler).await;
        let routes = routes.clone();
        add_metadata(
            &routes,
            &origin,
            "/.well-known/oauth-protected-resource/mcp",
            "/.well-known/oauth-authorization-server",
            &origin,
            &["S256"],
            with_revocation,
        )
        .await;
        let discovery = discover(&format!("{origin}/mcp"), None)
            .await
            .expect("discover local OAuth stub");
        (discovery, requests, task)
    }

    fn decode_component(value: &str) -> Option<String> {
        let bytes = value.as_bytes();
        let mut output = Vec::with_capacity(bytes.len());
        let mut index = 0;
        while index < bytes.len() {
            match bytes[index] {
                b'+' => {
                    output.push(b' ');
                    index += 1;
                }
                b'%' if index + 2 < bytes.len() => {
                    let high = test_hex(bytes[index + 1])?;
                    let low = test_hex(bytes[index + 2])?;
                    output.push((high << 4) | low);
                    index += 3;
                }
                b'%' => return None,
                byte => {
                    output.push(byte);
                    index += 1;
                }
            }
        }
        String::from_utf8(output).ok()
    }

    fn test_hex(value: u8) -> Option<u8> {
        match value {
            b'0'..=b'9' => Some(value - b'0'),
            b'a'..=b'f' => Some(value - b'a' + 10),
            b'A'..=b'F' => Some(value - b'A' + 10),
            _ => None,
        }
    }

    fn parse_form(bytes: &[u8]) -> HashMap<String, String> {
        std::str::from_utf8(bytes)
            .unwrap_or_default()
            .split('&')
            .filter_map(|pair| {
                let (key, value) = pair.split_once('=')?;
                Some((decode_component(key)?, decode_component(value)?))
            })
            .collect()
    }

    fn query_params(url: &str) -> HashMap<String, String> {
        let uri = url.parse::<http::Uri>().expect("URL parses");
        uri.query()
            .unwrap_or_default()
            .split('&')
            .filter_map(|pair| {
                let (key, value) = pair.split_once('=')?;
                Some((decode_component(key)?, decode_component(value)?))
            })
            .collect()
    }

    fn public_client() -> ClientRegistration {
        ClientRegistration {
            client_id: "fleet-test-client".to_owned(),
            client_secret: None,
            token_endpoint_auth_method: "none".to_owned(),
        }
    }

    #[tokio::test]
    async fn a_discovery_snapshot_restores_without_network_and_is_rechecked() {
        let (origin, routes, server) = start_static_stub().await;
        add_metadata(
            &routes,
            &origin,
            "/.well-known/oauth-protected-resource/mcp",
            "/.well-known/oauth-authorization-server",
            &origin,
            &["S256"],
            true,
        )
        .await;
        let discovery = discover(&format!("{origin}/mcp"), None).await.unwrap();
        let json = serde_json::to_string(&discovery.snapshot()).unwrap();
        server.abort();

        let restored = Discovery::from_snapshot(serde_json::from_str(&json).unwrap()).unwrap();
        assert_eq!(restored.token_endpoint(), discovery.token_endpoint());
        assert_eq!(restored.issuer(), discovery.issuer());
        assert_eq!(restored.address_policy(), discovery.address_policy());

        // A stored snapshot that lost S256 is refused.
        let mut tampered: Value = serde_json::from_str(&json).unwrap();
        tampered["authorization_server"]["code_challenge_methods_supported"] =
            serde_json::json!(["plain"]);
        assert!(matches!(
            Discovery::from_snapshot(serde_json::from_value(tampered).unwrap()),
            Err(OAuthError::PkceS256Required)
        ));
    }

    #[tokio::test]
    async fn snapshot_restore_rejects_missing_or_mismatched_resource() {
        let handler: TokenHandler =
            Arc::new(|_| StubResponse::json(200, &json!({"access_token": "unused"})));
        let (discovery, _, server) = discovered_stub(handler, false).await;
        for resource in [None, Some("https://another-resource.test/mcp".into())] {
            let mut snapshot = discovery.snapshot();
            snapshot.protected_resource_metadata.resource = resource;
            assert!(matches!(
                Discovery::from_snapshot(snapshot),
                Err(OAuthError::InvalidMetadata)
            ));
        }
        server.abort();
    }

    #[tokio::test]
    async fn the_initialize_probe_reads_the_challenge_of_a_401() {
        let handler: Handler = Arc::new(|request| {
            Box::pin(async move {
                let challenge =
                    request.method() == http::Method::POST && request.uri().path() == "/mcp";
                let accept = request
                    .headers()
                    .get(http::header::ACCEPT)
                    .unwrap()
                    .to_str()
                    .unwrap();
                let expected = if challenge {
                    "application/json, text/event-stream"
                } else {
                    "application/json"
                };
                if accept != expected {
                    return Response::builder()
                        .status(406)
                        .body(Full::new(Bytes::new()))
                        .unwrap();
                }
                let mut builder = Response::builder().status(if challenge { 401 } else { 200 });
                if challenge {
                    // Two fields: the Bearer metadata only in the second.
                    builder = builder
                        .header("www-authenticate", "Basic realm=\"mcp\"")
                        .header(
                            "www-authenticate",
                            "Bearer resource_metadata=\"http://127.0.0.1/prm\"",
                        );
                }
                builder.body(Full::new(Bytes::new())).unwrap()
            })
        });
        let (origin, server) = start_stub(handler).await;
        let policy = AddressPolicy::for_resource(&format!("{origin}/mcp")).unwrap();
        let challenge = probe_initialize(&format!("{origin}/mcp"), &policy)
            .await
            .unwrap();
        let challenge = challenge.unwrap();
        assert_eq!(
            resource_metadata_challenge(Some(&challenge)).unwrap(),
            Some("http://127.0.0.1/prm".to_owned())
        );
        assert_eq!(
            crate::http::request(
                http::Method::GET,
                &format!("{origin}/open"),
                Bytes::new(),
                http::HeaderMap::new(),
                &policy
            )
            .await
            .unwrap()
            .status,
            200
        );
        server.abort();
    }

    #[tokio::test]
    async fn discovery_uses_www_authenticate_resource_metadata() {
        let (origin, routes, server) = start_static_stub().await;
        add_metadata(
            &routes,
            &origin,
            "/prm",
            "/.well-known/oauth-authorization-server",
            &origin,
            &["S256"],
            true,
        )
        .await;
        let challenge = format!("Bearer resource_metadata=\"{origin}/prm\"");
        let discovery = discover(&format!("{origin}/mcp"), Some(&challenge))
            .await
            .expect("challenge metadata is discovered");
        assert_eq!(discovery.resource(), format!("{origin}/mcp"));
        assert_eq!(discovery.issuer(), origin);
        assert_eq!(
            discovery.authorization_endpoint(),
            format!("{origin}/authorize")
        );
        assert_eq!(discovery.token_endpoint(), format!("{origin}/token"));
        assert_eq!(
            discovery.registration_endpoint(),
            Some(format!("{origin}/register").as_str())
        );
        assert_eq!(
            discovery.revocation_endpoint(),
            Some(format!("{origin}/revoke").as_str())
        );
        assert!(discovery.authorization_iss_parameter_supported());
        assert_eq!(discovery.scopes_supported(), &["mcp", "tools", "profile"]);
        assert!(discovery.validate_callback_issuer(Some(&origin)).is_ok());
        assert!(discovery.validate_callback_issuer(None).is_err());
        assert!(
            discovery
                .validate_callback_issuer(Some("https://wrong-issuer.test"))
                .is_err()
        );
        server.abort();
    }

    #[tokio::test]
    async fn discovery_uses_well_known_and_oidc_fallback() {
        let (origin, routes, server) = start_static_stub().await;
        add_metadata(
            &routes,
            &origin,
            "/.well-known/oauth-protected-resource/mcp",
            "/.well-known/openid-configuration",
            &origin,
            &["S256"],
            false,
        )
        .await;
        let discovery = discover(&format!("{origin}/mcp"), None)
            .await
            .expect("well-known PRM and OIDC AS fallback are discovered");
        assert_eq!(discovery.issuer(), origin);
        assert_eq!(
            discovery.registration_endpoint(),
            Some(format!("{origin}/register").as_str())
        );
        assert_eq!(discovery.revocation_endpoint(), None);
        server.abort();
    }

    #[tokio::test]
    async fn discovery_refuses_issuer_mismatch() {
        let (origin, routes, server) = start_static_stub().await;
        add_metadata(
            &routes,
            &origin,
            "/.well-known/oauth-protected-resource/mcp",
            "/.well-known/oauth-authorization-server",
            &format!("{origin}/different"),
            &["S256"],
            false,
        )
        .await;
        let error = discover(&format!("{origin}/mcp"), None)
            .await
            .expect_err("mismatching issuer is refused");
        assert!(matches!(error.root(), OAuthError::IssuerMismatch));
        assert!(
            error
                .to_string()
                .starts_with("authorization server metadata: ")
        );
        server.abort();
    }

    #[tokio::test]
    async fn discovery_refuses_server_without_s256() {
        let (origin, routes, server) = start_static_stub().await;
        add_metadata(
            &routes,
            &origin,
            "/.well-known/oauth-protected-resource/mcp",
            "/.well-known/oauth-authorization-server",
            &origin,
            &["plain"],
            false,
        )
        .await;
        let error = discover(&format!("{origin}/mcp"), None)
            .await
            .expect_err("S256 must be advertised");
        assert!(matches!(error.root(), OAuthError::PkceS256Required));
        server.abort();
    }

    #[tokio::test]
    async fn dynamic_client_registration_sends_fleet_public_client_metadata() {
        let captured = Arc::new(Mutex::new(None::<Value>));
        let captured_handler = captured.clone();
        let handler: Handler = Arc::new(move |request| {
            let captured = captured_handler.clone();
            Box::pin(async move {
                let body = request
                    .into_body()
                    .collect()
                    .await
                    .map(http_body_util::Collected::to_bytes)
                    .unwrap_or_default();
                *captured.lock().await = serde_json::from_slice(&body).ok();
                StubResponse::json(
                    201,
                    &json!({
                        "client_id": "registered-client",
                        "client_secret": "registered-secret",
                        "token_endpoint_auth_method": "client_secret_post"
                    }),
                )
                .response()
            })
        });
        let (origin, server) = start_stub(handler).await;
        let resource = format!("{origin}/mcp");
        let policy = AddressPolicy::for_resource(&resource).expect("local resource policy");
        let redirect = "http://127.0.0.1:42123/oauth/callback";
        let registration = register(
            &format!("{origin}/register"),
            ClientMetadata::fleet(redirect),
            &policy,
        )
        .await
        .expect("registration succeeds");
        let metadata = captured.lock().await.clone().expect("metadata was sent");
        assert_eq!(metadata["client_name"], "Fleet");
        assert_eq!(metadata["redirect_uris"], json!([redirect]));
        assert_eq!(
            metadata["grant_types"],
            json!(["authorization_code", "refresh_token"])
        );
        assert_eq!(metadata["response_types"], json!(["code"]));
        assert_eq!(metadata["token_endpoint_auth_method"], "none");
        assert_eq!(registration.client_id, "registered-client");
        assert_eq!(
            registration.token_endpoint_auth_method,
            "client_secret_post"
        );
        assert!(!format!("{registration:?}").contains("registered-secret"));
        server.abort();
    }

    #[tokio::test]
    async fn code_exchange_recomputes_s256_and_sends_redirect_and_resource() {
        let token_handler: TokenHandler = Arc::new(|_| {
            StubResponse::json(
                200,
                &json!({
                    "access_token": "access-token-1",
                    "refresh_token": "refresh-token-1",
                    "expires_in": 3600,
                    "scope": "mcp read"
                }),
            )
        });
        let (discovery, requests, server) = discovered_stub(token_handler, false).await;
        let pkce = Pkce::generate();
        let state = State::generate();
        let redirect = "http://127.0.0.1:42123/oauth/callback";
        let authorization_url = authorize_url(
            &discovery,
            "fleet-test-client",
            redirect,
            &pkce,
            &state,
            Some("mcp read"),
        )
        .expect("authorization URL builds");
        let authorization = query_params(&authorization_url);
        assert_eq!(
            authorization.get("response_type").map(String::as_str),
            Some("code")
        );
        assert_eq!(
            authorization.get("redirect_uri").map(String::as_str),
            Some(redirect)
        );
        assert_eq!(
            authorization.get("state").map(String::as_str),
            Some(state.as_str())
        );
        assert_eq!(
            authorization.get("resource").map(String::as_str),
            Some(discovery.resource())
        );
        assert_eq!(
            authorization.get("scope").map(String::as_str),
            Some("mcp read")
        );
        assert_eq!(
            authorization
                .get("code_challenge_method")
                .map(String::as_str),
            Some("S256")
        );

        let registration = public_client();
        let code = Secret::new("authorization-code-secret");
        let tokens = exchange_code(&discovery, &registration, redirect, &code, &pkce)
            .await
            .expect("token exchange succeeds");
        assert_eq!(tokens.access.expose(), "access-token-1");
        assert_eq!(
            tokens.refresh.as_ref().map(Secret::expose),
            Some("refresh-token-1")
        );
        assert_eq!(tokens.token_type, "Bearer");
        assert!(tokens.expires_at.is_some());
        assert_eq!(tokens.scopes, ["mcp", "read"]);
        assert_eq!(tokens.registration.client_id, registration.client_id);

        let form = &requests.lock().await[0].1;
        let expected_challenge = data_encoding::BASE64URL_NOPAD
            .encode(&Sha256::digest(pkce.verifier().expose().as_bytes()));
        assert_eq!(
            authorization.get("code_challenge"),
            Some(&expected_challenge)
        );
        assert_eq!(
            form.get("code_verifier").map(String::as_str),
            Some(pkce.verifier().expose())
        );
        assert_eq!(form.get("redirect_uri").map(String::as_str), Some(redirect));
        assert_eq!(
            form.get("resource").map(String::as_str),
            Some(discovery.resource())
        );
        assert_eq!(form.get("code").map(String::as_str), Some(code.expose()));
        server.abort();
    }

    #[tokio::test]
    async fn an_access_token_that_cannot_be_a_header_is_refused() {
        let token_handler: TokenHandler =
            Arc::new(|_| StubResponse::json(200, &json!({"access_token": "bad\r\ntoken"})));
        let (discovery, _requests, server) = discovered_stub(token_handler, false).await;
        let result = refresh(&discovery, &public_client(), &Secret::new("refresh")).await;
        assert!(matches!(result, Err(OAuthError::InvalidResponse)));
        server.abort();
    }

    #[tokio::test]
    async fn refresh_accepts_rotated_refresh_token() {
        let token_handler: TokenHandler = Arc::new(|form| {
            if form.get("grant_type").map(String::as_str) == Some("refresh_token") {
                StubResponse::json(
                    200,
                    &json!({
                        "access_token": "access-token-2",
                        "refresh_token": "refresh-token-rotated",
                        "expires_in": 120
                    }),
                )
            } else {
                StubResponse::json(400, &json!({"error":"unsupported_grant_type"}))
            }
        });
        let (discovery, requests, server) = discovered_stub(token_handler, false).await;
        let old = Secret::new("refresh-token-old");
        let tokens = refresh(&discovery, &public_client(), &old)
            .await
            .expect("refresh succeeds");
        assert_eq!(tokens.access.expose(), "access-token-2");
        assert_eq!(
            tokens.refresh.as_ref().map(Secret::expose),
            Some("refresh-token-rotated")
        );
        assert_eq!(
            requests.lock().await[0]
                .1
                .get("refresh_token")
                .map(String::as_str),
            Some(old.expose())
        );
        server.abort();
    }

    #[tokio::test]
    async fn terminal_and_transient_token_failures_are_distinguished() {
        let token_handler: TokenHandler = Arc::new(|form| {
            let code = form.get("code").map(String::as_str).unwrap_or_default();
            let error = match code {
                "invalid-grant-code" => "invalid_grant",
                "invalid-client-code" => "invalid_client",
                "unauthorized-client-code" => "unauthorized_client",
                _ => "temporarily_unavailable",
            };
            let status = if error == "temporarily_unavailable" {
                503
            } else {
                400
            };
            StubResponse::json(
                status,
                &json!({"error":error, "error_description":"private body"}),
            )
        });
        let (discovery, _, server) = discovered_stub(token_handler, false).await;
        let pkce = Pkce::generate();
        let registration = public_client();
        let redirect = "http://127.0.0.1:42123/cb";
        for (code, expected) in [
            ("invalid-grant-code", TerminalError::InvalidGrant),
            ("invalid-client-code", TerminalError::InvalidClient),
            (
                "unauthorized-client-code",
                TerminalError::UnauthorizedClient,
            ),
        ] {
            let terminal = exchange_code(
                &discovery,
                &registration,
                redirect,
                &Secret::new(code),
                &pkce,
            )
            .await
            .expect_err("known terminal errors require sign-in");
            assert!(matches!(
                terminal,
                OAuthError::Token(TokenError::Terminal(found)) if found == expected
            ));
            assert!(!format!("{terminal:?} {terminal}").contains("private body"));
        }
        let transient = exchange_code(
            &discovery,
            &registration,
            redirect,
            &Secret::new("transient-code"),
            &pkce,
        )
        .await
        .expect_err("unavailable server is transient");
        assert!(matches!(
            transient,
            OAuthError::Token(TokenError::Transient)
        ));
        assert!(!format!("{transient:?} {transient}").contains("private body"));
        server.abort();
    }

    #[tokio::test]
    async fn server_errors_with_terminal_codes_remain_transient_for_exchange_and_refresh() {
        for status in [503, 500, 200, 302, 429] {
            for error in ["invalid_grant", "invalid_client", "unauthorized_client"] {
                let handler: TokenHandler =
                    Arc::new(move |_| StubResponse::json(status, &json!({"error": error})));
                let (discovery, _, server) = discovered_stub(handler, false).await;
                let exchange = exchange_code(
                    &discovery,
                    &public_client(),
                    "http://127.0.0.1:42123/cb",
                    &Secret::new("code"),
                    &Pkce::generate(),
                )
                .await;
                let refresh = refresh(&discovery, &public_client(), &Secret::new("refresh")).await;
                for result in [exchange, refresh] {
                    assert!(
                        matches!(result, Err(OAuthError::Token(TokenError::Transient))),
                        "HTTP {status} with {error} must remain transient: {result:?}"
                    );
                }
                server.abort();
            }
        }
    }

    #[tokio::test]
    async fn invalid_expiry_is_rejected_for_exchange_and_refresh_but_absence_is_allowed() {
        for expiry in [
            json!(u64::MAX),
            json!(-1),
            json!(1.5),
            json!("3600"),
            Value::Null,
        ] {
            let handler: TokenHandler = Arc::new(move |_| {
                StubResponse::json(
                    200,
                    &json!({"access_token": "access", "expires_in": expiry}),
                )
            });
            let (discovery, _, server) = discovered_stub(handler, false).await;
            let exchange = exchange_code(
                &discovery,
                &public_client(),
                "http://127.0.0.1:42123/cb",
                &Secret::new("code"),
                &Pkce::generate(),
            )
            .await;
            let refreshed = refresh(&discovery, &public_client(), &Secret::new("refresh")).await;
            for result in [exchange, refreshed] {
                assert!(
                    matches!(result, Err(OAuthError::InvalidResponse)),
                    "invalid expiry was accepted: {result:?}"
                );
            }
            server.abort();
        }
        let handler: TokenHandler =
            Arc::new(|_| StubResponse::json(200, &json!({"access_token": "access"})));
        let (discovery, _, server) = discovered_stub(handler, false).await;
        assert!(
            refresh(&discovery, &public_client(), &Secret::new("refresh"))
                .await
                .unwrap()
                .expires_at
                .is_none()
        );
        server.abort();
    }

    const SLACK_PRM: &str = "/.well-known/oauth-protected-resource";

    /// Serves Slack's discovery shape on a loopback stub: the PRM at
    /// `prm_path` names `resource` (Slack: the bare origin, at the root
    /// well-known URL) and `scopes`, and the authorization server has no
    /// registration endpoint and only `client_secret_post`.
    async fn slack_shaped_stub(
        resource: &str,
        prm_path: &str,
        scopes: Value,
    ) -> (String, JoinHandle<()>) {
        let (origin, routes, server) = start_static_stub().await;
        let port = origin
            .rsplit_once(':')
            .map_or("", |(_, port)| port)
            .to_owned();
        let resource = resource
            .replace("{origin}", &origin)
            .replace("{port}", &port);
        routes.lock().await.insert(
            prm_path.to_owned(),
            StubResponse::json(
                200,
                &json!({
                    "resource": resource,
                    "authorization_servers": [origin],
                    "scopes_supported": scopes
                }),
            ),
        );
        routes.lock().await.insert(
            "/.well-known/oauth-authorization-server".into(),
            StubResponse::json(
                200,
                &json!({
                    "issuer": origin,
                    "authorization_endpoint": format!("{origin}/authorize"),
                    "token_endpoint": format!("{origin}/token"),
                    "response_types_supported": ["code"],
                    "token_endpoint_auth_methods_supported": ["client_secret_post"],
                    "code_challenge_methods_supported": ["S256"],
                    "scopes_supported": ["chat:write"]
                }),
            ),
        );
        (origin, server)
    }

    fn prm_challenge(origin: &str, prm_path: &str) -> String {
        format!("Bearer resource_metadata=\"{origin}{prm_path}\"")
    }

    fn slack_scopes() -> Value {
        json!(["chat:write", "search:read.public"])
    }

    #[tokio::test]
    async fn discovery_accepts_an_origin_resource_that_covers_the_server_path() {
        let (origin, server) = slack_shaped_stub("{origin}", SLACK_PRM, slack_scopes()).await;
        let discovery = discover(
            &format!("{origin}/mcp"),
            Some(&prm_challenge(&origin, SLACK_PRM)),
        )
        .await
        .expect("an origin resource covers /mcp");
        // RFC 8707 binds the token to the advertised identifier, verbatim (no
        // `/` added to the pathless origin), as the MCP TypeScript SDK and
        // Canopy do.
        assert_eq!(discovery.resource(), origin);
        assert_eq!(discovery.registration_endpoint(), None);
        assert_eq!(
            discovery.protected_resource_metadata().scopes_supported,
            ["chat:write", "search:read.public"]
        );
        let authorize = authorize_url(
            &discovery,
            "pre-registered-client",
            "http://localhost:3113/callback",
            &Pkce::generate(),
            &State::generate(),
            Some("chat:write"),
        )
        .expect("authorization URL");
        let query = authorize.split_once('?').expect("query").1;
        let parameter = |key: &str| {
            query.split('&').find_map(|pair| {
                let (name, value) = pair.split_once('=')?;
                (name == key).then(|| decode_component(value)).flatten()
            })
        };
        assert_eq!(parameter("resource"), Some(origin.clone()));
        assert_eq!(
            parameter("client_id").as_deref(),
            Some("pre-registered-client")
        );
        assert_eq!(
            parameter("redirect_uri").as_deref(),
            Some("http://localhost:3113/callback")
        );
        let restored = Discovery::from_snapshot(discovery.snapshot()).expect("snapshot restores");
        assert_eq!(restored.resource(), discovery.resource());
        // A record stored before the verbatim rule holds the canonical form.
        let mut earlier = discovery.snapshot();
        earlier.resource = format!("{origin}/");
        assert_eq!(
            Discovery::from_snapshot(earlier)
                .expect("earlier record restores")
                .resource(),
            format!("{origin}/")
        );
        // A stored resource the metadata does not name is refused.
        let mut tampered = discovery.snapshot();
        tampered.resource = format!("{origin}/other");
        assert!(matches!(
            Discovery::from_snapshot(tampered),
            Err(OAuthError::InvalidMetadata)
        ));
        server.abort();

        // A whole-segment path prefix covers too, from its own well-known
        // URL, through the challenge or through the well-known fallback.
        for (advertised, prm_path, server_path, challenge) in [
            (
                "{origin}/mcp",
                "/.well-known/oauth-protected-resource/mcp",
                "/mcp/v1",
                true,
            ),
            (
                "{origin}/mcp/",
                "/.well-known/oauth-protected-resource/mcp/",
                "/mcp",
                true,
            ),
            ("{origin}", SLACK_PRM, "/mcp", false),
        ] {
            let (origin, server) = slack_shaped_stub(advertised, prm_path, slack_scopes()).await;
            let header = challenge.then(|| prm_challenge(&origin, prm_path));
            let discovery = discover(&format!("{origin}{server_path}"), header.as_deref())
                .await
                .unwrap_or_else(|error| panic!("{advertised} covers {server_path}: {error}"));
            assert_eq!(
                discovery.resource(),
                advertised.replace("{origin}", &origin)
            );
            server.abort();
        }
    }

    #[tokio::test]
    async fn discovery_refuses_a_resource_that_does_not_cover_the_server_url() {
        let cases = [
            ("another host", "http://localhost:{port}/", "/mcp"),
            ("https against http", "https://127.0.0.1:{port}/", "/mcp"),
            ("another port", "http://127.0.0.1:1/", "/mcp"),
            ("a sibling path", "{origin}/other", "/mcp"),
            ("a partial segment", "{origin}/mcp", "/mcpx"),
            ("a narrower path", "{origin}/mcp/v1", "/mcp"),
            ("a query", "{origin}/?tenant=a", "/mcp"),
            ("a dot segment", "{origin}/mcp/%2E%2E", "/mcp/%2E%2E/admin"),
            ("an empty segment", "{origin}/mcp//", "/mcp/private"),
            ("an inner empty segment", "{origin}/mcp//v1", "/mcp//v1/x"),
        ];
        for (label, advertised, server_path) in cases {
            let (origin, server) = slack_shaped_stub(advertised, SLACK_PRM, slack_scopes()).await;
            let error = discover(
                &format!("{origin}{server_path}"),
                Some(&prm_challenge(&origin, SLACK_PRM)),
            )
            .await
            .expect_err(label);
            assert!(
                matches!(error.root(), OAuthError::ResourceMismatch),
                "{label}: {error:?}"
            );
            assert_eq!(
                error.to_string(),
                "protected resource metadata: the advertised resource does not cover the server URL",
                "{label}"
            );
            server.abort();
        }

        // A shared-host tenant cannot widen the audience: metadata for the
        // whole origin is refused unless it comes from the origin's own
        // well-known URL.
        for prm_path in [
            "/tenant/prm",
            "/.well-known/oauth-protected-resource/tenant/mcp",
        ] {
            let (origin, server) = slack_shaped_stub("{origin}", prm_path, slack_scopes()).await;
            let error = discover(
                &format!("{origin}/tenant/mcp"),
                Some(&prm_challenge(&origin, prm_path)),
            )
            .await
            .expect_err(prm_path);
            assert!(
                matches!(error.root(), OAuthError::ResourceMetadataLocation),
                "{prm_path}: {error:?}"
            );
            server.abort();
        }
        // The exact resource may come from any metadata URL, as before.
        let (origin, server) =
            slack_shaped_stub("{origin}/tenant/mcp", "/tenant/prm", slack_scopes()).await;
        discover(
            &format!("{origin}/tenant/mcp"),
            Some(&prm_challenge(&origin, "/tenant/prm")),
        )
        .await
        .expect("exact resource from a tenant path");
        server.abort();

        // A missing `resource` stays refused (RFC 9728 makes it required).
        let (origin, routes, server) = start_static_stub().await;
        routes.lock().await.insert(
            "/prm".into(),
            StubResponse::json(200, &json!({"authorization_servers": [origin]})),
        );
        let challenge = format!("Bearer resource_metadata=\"{origin}/prm\"");
        let error = discover(&format!("{origin}/mcp"), Some(&challenge))
            .await
            .expect_err("missing resource");
        assert!(
            matches!(error.root(), OAuthError::InvalidMetadata),
            "{error:?}"
        );
        server.abort();
    }

    #[tokio::test]
    async fn discovery_refuses_invalid_advertised_scopes_and_dedupes_valid_ones() {
        let too_many: Vec<String> = (0..65).map(|index| format!("s{index}")).collect();
        for (label, scopes) in [
            ("an empty scope", json!(["chat:write", ""])),
            ("a space", json!(["chat write"])),
            ("a quote", json!(["chat\"write"])),
            ("a backslash", json!(["chat\\write"])),
            ("a non-ASCII scope", json!(["chat:\u{e9}crire"])),
            ("a control character", json!(["chat\twrite"])),
            ("65 scopes", json!(too_many)),
            ("over 2 KiB", json!(["a".repeat(2049)])),
        ] {
            let (origin, server) = slack_shaped_stub("{origin}", SLACK_PRM, scopes).await;
            let error = discover(
                &format!("{origin}/mcp"),
                Some(&prm_challenge(&origin, SLACK_PRM)),
            )
            .await
            .expect_err(label);
            assert!(
                matches!(error.root(), OAuthError::InvalidScope),
                "{label}: {error:?}"
            );
            assert_eq!(
                error.to_string(),
                "protected resource metadata: advertised OAuth scopes are invalid"
            );
            server.abort();
        }
        let (origin, server) =
            slack_shaped_stub("{origin}", SLACK_PRM, json!(["b", "a", "b", "a"])).await;
        let discovery = discover(
            &format!("{origin}/mcp"),
            Some(&prm_challenge(&origin, SLACK_PRM)),
        )
        .await
        .expect("repeated scopes are removed");
        assert_eq!(
            discovery.protected_resource_metadata().scopes_supported,
            ["b", "a"]
        );
        server.abort();
    }

    fn url(value: &str) -> ParsedUrl {
        ParsedUrl::parse(value).expect("test URL parses")
    }

    #[test]
    fn match_resource_accepts_only_an_exact_or_whole_segment_covering_resource() {
        use ResourceMatch::{Covering, Exact};
        let cases = [
            (
                "https://mcp.slack.com",
                "https://mcp.slack.com/mcp",
                Some(Covering),
            ),
            (
                "https://mcp.slack.com/",
                "https://mcp.slack.com/mcp",
                Some(Covering),
            ),
            (
                "https://MCP.Slack.com:443",
                "https://mcp.slack.com/mcp",
                Some(Covering),
            ),
            ("https://h.test/mcp", "https://h.test/mcp", Some(Exact)),
            (
                "https://h.test/mcp",
                "https://h.test/mcp/v1",
                Some(Covering),
            ),
            ("https://h.test/mcp/", "https://h.test/mcp", Some(Covering)),
            ("https://h.test/mcp", "https://h.test/mcpx", None),
            ("https://h.test/other", "https://h.test/mcp", None),
            ("https://h.test/mcp/v1", "https://h.test/mcp", None),
            ("http://h.test/", "https://h.test/mcp", None),
            ("https://h.test/", "http://h.test/mcp", None),
            ("https://h.test:8443/", "https://h.test/mcp", None),
            ("https://other.h.test/", "https://h.test/mcp", None),
            ("https://h.test/?a=1", "https://h.test/mcp", None),
            ("https://h.test/mcp//", "https://h.test/mcp/private", None),
            ("https://h.test/mcp//v1", "https://h.test/mcp//v1/x", None),
            (
                "https://h.test/mcp/%2e%2E",
                "https://h.test/mcp/%2e%2E/admin",
                None,
            ),
            ("https://h.test/mcp/.", "https://h.test/mcp/./x", None),
            // Path checks run before the exact-match shortcut.
            ("https://h.test/mcp?x=1", "https://h.test/mcp?x=1", None),
            ("https://h.test/a/../mcp", "https://h.test/a/../mcp", None),
            ("https://h.test/a//mcp", "https://h.test/a//mcp", None),
            // IPv6 hosts compare as written (ASCII case-insensitive): an
            // alternate spelling of the same address is refused.
            ("https://[::1]/", "https://[::1]/mcp", Some(Covering)),
            ("https://[::1]:443/", "https://[::1]/mcp", Some(Covering)),
            ("https://[::A]/", "https://[::a]/mcp", Some(Covering)),
            ("https://[0:0:0:0:0:0:0:1]/", "https://[::1]/mcp", None),
            (
                "https://[::ffff:127.0.0.1]/",
                "https://[::ffff:7f00:1]/mcp",
                None,
            ),
            ("https://[::1]:8443/", "https://[::1]/mcp", None),
            // An encoded `/` (`%2F`) is not a segment boundary.
            ("https://h.test/mcp", "https://h.test/mcp%2Fv1", None),
            ("https://h.test/mcp%2F", "https://h.test/mcp%2Fv1", None),
            ("https://h.test/mcp%2Fv1", "https://h.test/mcp/v1", None),
            ("https://h.test/mcp/v1", "https://h.test/mcp%2Fv1", None),
        ];
        for (advertised, server, expected) in cases {
            // The advertised side is untrusted metadata, so it goes through
            // the same fallible parse as discovery.
            let actual = ParsedUrl::parse(advertised)
                .and_then(|advertised| match_resource(&advertised, &url(server)));
            match expected {
                Some(expected) => {
                    assert_eq!(actual.ok(), Some(expected), "{advertised} for {server}");
                }
                None => assert!(
                    matches!(actual, Err(OAuthError::ResourceMismatch)),
                    "{advertised} for {server}: {actual:?}"
                ),
            }
        }
    }

    #[test]
    fn match_resource_input_with_userinfo_or_a_fragment_is_refused_by_the_parser() {
        for advertised in [
            "https://user@h.test/",
            "https://user:not-a-secret@h.test/",
            "https://h.test@other.test/",
            "https://h.test/#fragment",
            "https://h.test/mcp#",
            "https://h.test/mcp?x=1#y",
            "https://[::1/",
        ] {
            let actual = ParsedUrl::parse(advertised)
                .and_then(|advertised| match_resource(&advertised, &url("https://h.test/mcp")));
            assert!(
                matches!(actual, Err(OAuthError::InvalidMetadata)),
                "{advertised}: {actual:?}"
            );
        }
    }

    #[test]
    fn protected_resource_metadata_url_follows_rfc_9728() {
        for (resource, expected) in [
            (
                "https://mcp.slack.com",
                "https://mcp.slack.com/.well-known/oauth-protected-resource",
            ),
            (
                "https://h.test/",
                "https://h.test/.well-known/oauth-protected-resource",
            ),
            (
                "https://h.test/mcp",
                "https://h.test/.well-known/oauth-protected-resource/mcp",
            ),
            (
                "https://h.test:8443/mcp/",
                "https://h.test:8443/.well-known/oauth-protected-resource/mcp/",
            ),
        ] {
            assert_eq!(protected_resource_metadata_url(&url(resource)), expected);
        }
    }

    #[test]
    fn scope_limits_are_inclusive() {
        let sixty_four: Vec<String> = (0..64).map(|index| format!("s{index}")).collect();
        assert_eq!(validate_scopes(sixty_four.clone()).unwrap(), sixty_four);
        // 1023 + 1 (space) + 1024 = 2048 bytes joined.
        let at_limit = vec!["a".repeat(1023), "b".repeat(1024)];
        assert_eq!(validate_scopes(at_limit.clone()).unwrap(), at_limit);
        assert!(matches!(
            validate_scopes(vec!["a".repeat(1024), "b".repeat(1024)]),
            Err(OAuthError::InvalidScope)
        ));
        // Repeats count once toward the limits.
        let repeated = std::iter::repeat_n("s".to_owned(), 1000);
        assert_eq!(validate_scopes(repeated).unwrap(), ["s"]);
    }

    #[test]
    fn challenge_scopes_reads_and_checks_the_scope_parameter() {
        let header =
            "Bearer resource_metadata=\"https://h.test/prm\", scope=\"files:read chat:write\"";
        assert_eq!(
            challenge_scopes(Some(header)).unwrap(),
            ["files:read", "chat:write"]
        );
        assert_eq!(
            challenge_scopes(Some("Bearer scope=mcp.read")).unwrap(),
            ["mcp.read"]
        );
        let none: Vec<String> = Vec::new();
        assert_eq!(challenge_scopes(None).unwrap(), none);
        assert_eq!(
            challenge_scopes(Some("Bearer resource_metadata=\"https://h.test/prm\"")).unwrap(),
            none
        );
        for bad in [
            "Bearer scope=\"\"",
            "Bearer scope=\"a  b\"",
            "Bearer scope=\"a\\\"b\"",
        ] {
            assert!(
                matches!(challenge_scopes(Some(bad)), Err(OAuthError::InvalidScope)),
                "{bad}"
            );
        }
    }

    #[test]
    fn select_scopes_prefers_configured_then_challenge_then_resource() {
        let configured = vec!["configured".to_owned()];
        let challenge = vec!["challenge".to_owned()];
        let resource = vec!["resource".to_owned()];
        let none: Vec<String> = Vec::new();
        for (configured, challenge, resource, expected) in [
            (&configured, &challenge, &resource, "configured"),
            (&none, &challenge, &resource, "challenge"),
            (&none, &none, &resource, "resource"),
            (&none, &none, &none, ""),
        ] {
            assert_eq!(
                select_scopes(configured, challenge, resource).join(" "),
                expected
            );
        }
    }

    #[tokio::test]
    async fn revoke_posts_token_and_hint_to_the_discovered_endpoint() {
        let token_handler: TokenHandler =
            Arc::new(|_| StubResponse::json(200, &json!({"access_token":"unused"})));
        let (discovery, requests, server) = discovered_stub(token_handler, true).await;
        let token = Secret::new("revoke-this-token");
        revoke(&discovery, &public_client(), &token, Some("access_token"))
            .await
            .expect("revocation succeeds");
        let requests = requests.lock().await;
        let (path, form) = requests.last().expect("revocation request captured");
        assert_eq!(path, "/revoke");
        assert_eq!(form.get("token").map(String::as_str), Some(token.expose()));
        assert_eq!(
            form.get("token_type_hint").map(String::as_str),
            Some("access_token")
        );
        assert_eq!(
            form.get("client_id").map(String::as_str),
            Some("fleet-test-client")
        );
        server.abort();
    }

    #[test]
    fn token_endpoint_auth_methods_apply_none_basic_and_post() {
        let secret = Secret::new("secret: value");
        let mut none_fields = vec![("grant_type", "authorization_code".to_owned())];
        let mut none_headers = HeaderMap::new();
        apply_client_auth(
            &mut none_fields,
            &mut none_headers,
            &ClientRegistration {
                client_id: "client id".to_owned(),
                client_secret: None,
                token_endpoint_auth_method: "none".to_owned(),
            },
        )
        .expect("public client auth succeeds");
        assert_eq!(
            none_fields
                .last()
                .map(|(key, value)| (*key, value.as_str())),
            Some(("client_id", "client id"))
        );
        assert!(!none_headers.contains_key(AUTHORIZATION));

        let mut basic_fields = vec![("grant_type", "authorization_code".to_owned())];
        let mut basic_headers = HeaderMap::new();
        apply_client_auth(
            &mut basic_fields,
            &mut basic_headers,
            &ClientRegistration {
                client_id: "client id".to_owned(),
                client_secret: Some(secret.clone()),
                token_endpoint_auth_method: "client_secret_basic".to_owned(),
            },
        )
        .expect("basic client auth succeeds");
        let expected_basic = data_encoding::BASE64.encode(b"client+id:secret%3A+value");
        let basic = basic_headers
            .get(AUTHORIZATION)
            .expect("basic auth header")
            .to_str()
            .expect("ASCII header");
        assert_eq!(basic, format!("Basic {expected_basic}"));
        assert!(basic_headers[AUTHORIZATION].is_sensitive());
        assert!(basic_fields.iter().all(|(key, _)| *key != "client_secret"));

        let mut post_fields = vec![("grant_type", "authorization_code".to_owned())];
        let mut post_headers = HeaderMap::new();
        apply_client_auth(
            &mut post_fields,
            &mut post_headers,
            &ClientRegistration {
                client_id: "client id".to_owned(),
                client_secret: Some(secret.clone()),
                token_endpoint_auth_method: "client_secret_post".to_owned(),
            },
        )
        .expect("post client auth succeeds");
        assert_eq!(
            post_fields
                .iter()
                .find(|(key, _)| *key == "client_id")
                .map(|(_, value)| value.as_str()),
            Some("client id")
        );
        assert_eq!(
            post_fields
                .iter()
                .find(|(key, _)| *key == "client_secret")
                .map(|(_, value)| value.as_str()),
            Some(secret.expose())
        );
        assert!(!post_headers.contains_key(AUTHORIZATION));
    }

    #[test]
    fn token_and_error_debug_output_redacts_credentials() {
        let secret_value = "oauth-secret-sentinel-4471";
        let secret = Secret::new(secret_value);
        let pkce = Pkce::generate();
        let state = State::generate();
        let registration = ClientRegistration {
            client_id: "client-id".to_owned(),
            client_secret: Some(secret.clone()),
            token_endpoint_auth_method: "client_secret_post".to_owned(),
        };
        let tokens = TokenSet {
            access: secret.clone(),
            token_type: "Bearer".to_owned(),
            refresh: Some(secret.clone()),
            expires_at: None,
            issued_at: SystemTime::UNIX_EPOCH,
            scopes: vec!["mcp".to_owned()],
            registration: registration.clone(),
        };
        let params = super::super::callback::CallbackParams {
            code: Some(secret.clone()),
            state: secret_value.to_owned(),
            iss: None,
            error: None,
            error_description: Some(secret_value.to_owned()),
        };
        let callback = super::super::callback::Callback {
            code: secret.clone(),
            iss: None,
            responder: crate::callback::Responder::inert(),
        };
        let denied = crate::callback::CallbackError::Denied {
            error: "access_denied".to_owned(),
            responder: crate::callback::Responder::inert(),
        };
        let state_mismatch = crate::callback::CallbackError::StateMismatch {
            responder: crate::callback::Responder::inert(),
        };
        let values = [
            format!("{secret:?}"),
            format!("{secret}"),
            format!("{pkce:?}"),
            format!("{state:?}"),
            format!("{registration:?}"),
            format!("{tokens:?}"),
            format!("{params:?}"),
            format!("{callback:?}"),
            format!("{denied:?} {denied}"),
            format!("{state_mismatch:?} {state_mismatch}"),
            format!("{:?}", OAuthError::Token(TokenError::Transient)),
            format!(
                "{:?}",
                OAuthError::Token(TokenError::Terminal(TerminalError::InvalidClient))
            ),
        ];
        for formatted in values {
            assert!(
                !formatted.contains(secret_value),
                "credential leaked in formatted value: {formatted}"
            );
        }
    }
}
