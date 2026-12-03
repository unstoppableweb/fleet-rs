//! Canopy cloud's HTTP protocol, as fleet uses it (ARCHITECTURE §10b).
//!
//! It holds the validated web [`Origin`], the desktop-auth consent URL, and a
//! typed [`Client`] for the code exchange and the key revoke. It keeps none
//! of fleet's state and reuses `fleet-oauth` for PKCE, the loopback callback
//! and its pinned HTTPS helper. Errors never carry a server body, key, or web
//! link.

use std::fmt;
use std::net::IpAddr;
use std::time::Duration;

use bytes::Bytes;
use data_encoding::HEXLOWER;
use fleet_core::canopy::{
    CanopyEntitlements, CanopyOrgPolicies, CanopyOrganization, CanopyPlan, CanopyRole, CanopyTeam,
    CanopyTelemetry, CanopyTelemetryScopes, CanopyTelemetrySyncPolicy, CanopyTrial,
    CanopyUsageDataPolicy, CanopyUser, CanopyWebLink,
};
use fleet_oauth::{AddressPolicy, OAuthError, Pkce, Secret, State};
use http::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, USER_AGENT};
use http::{HeaderMap, HeaderValue, Method, Uri};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use url::Url;

/// The loopback callback path Canopy's redirect rule accepts.
pub const CALLBACK_PATH: &str = "/desktop-connect";
const AUTH_LINK_MINT_PATH: &str = "/api/v1/desktop-app/auth-link";
const AUTH_LINK_CONSUME_PATH: &str = "/api/v1/desktop-app/auth-link/consume";

/// Whether `path` is a safe same-origin Canopy web destination.
///
/// The input must begin with `/`; Canopy then trims it and refuses
/// protocol-relative `//` and `/\\` paths. Fleet also rejects literal
/// backslashes and control characters, then checks the destination with
/// WHATWG URL resolution so ambiguous inputs cannot change the origin.
#[must_use]
pub fn validate_web_path(path: &str) -> bool {
    if !path.starts_with('/') || path.bytes().any(|byte| byte.is_ascii_control()) {
        return false;
    }
    let path = path.trim();
    if path.starts_with("//") || path.starts_with("/\\") || path.contains('\\') {
        return false;
    }

    let Ok(base) = Url::parse("https://fleet.invalid/") else {
        return false;
    };
    let Ok(destination) = base.join(path) else {
        return false;
    };
    destination.scheme() == base.scheme()
        && destination.host_str() == base.host_str()
        && destination.port_or_known_default() == base.port_or_known_default()
}

/// A validated Canopy web origin: `https`, or `http` on a loopback host,
/// with no userinfo, path, query or fragment. A scheme's default port and a
/// trailing `/` are removed when the origin is normalized.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Origin {
    url: String,
    key: String,
}

impl Origin {
    /// Canopy's production origin (decision O1).
    pub const PRODUCTION: &'static str = fleet_core::canopy::PRODUCTION_ORIGIN;

    /// Parses and validates an origin.
    ///
    /// # Errors
    /// [`CanopyError::Origin`] when it is not `https`, or `http` on a loopback
    /// host, or carries userinfo, a path, a query or a fragment.
    pub fn parse(raw: &str) -> Result<Self, CanopyError> {
        if raw.contains('#') {
            return Err(CanopyError::Origin);
        }
        let uri = raw.parse::<Uri>().map_err(|_| CanopyError::Origin)?;
        let scheme = uri
            .scheme_str()
            .map(str::to_ascii_lowercase)
            .ok_or(CanopyError::Origin)?;
        if !matches!(scheme.as_str(), "http" | "https") {
            return Err(CanopyError::Origin);
        }
        let authority = uri.authority().ok_or(CanopyError::Origin)?;
        if authority.as_str().contains('@') {
            return Err(CanopyError::Origin);
        }
        let host = uri.host().ok_or(CanopyError::Origin)?;
        if host.is_empty() {
            return Err(CanopyError::Origin);
        }
        if authority.port().is_some() && uri.port_u16().is_none() {
            return Err(CanopyError::Origin);
        }
        if uri.path_and_query().is_some_and(|path_and_query| {
            path_and_query.path() != "/" || path_and_query.query().is_some()
        }) {
            return Err(CanopyError::Origin);
        }
        if scheme == "http" && !is_loopback_host(host) {
            return Err(CanopyError::Origin);
        }

        let default_port = if scheme == "https" { 443 } else { 80 };
        let normalized_host = host.to_ascii_lowercase();
        let port_suffix = uri
            .port_u16()
            .filter(|port| *port != default_port)
            .map_or_else(String::new, |port| format!(":{port}"));
        let url = format!("{scheme}://{normalized_host}{port_suffix}");
        let key = match uri.port_u16().filter(|port| *port != default_port) {
            Some(port) => format!("{normalized_host}:{port}"),
            None => normalized_host,
        };
        let key = if scheme == "http" {
            format!("http:{key}")
        } else {
            key
        };
        Ok(Self { url, key })
    }

    /// The production origin, the default of `[canopy] origin`.
    #[must_use]
    pub fn production() -> Self {
        Self {
            url: Self::PRODUCTION.to_owned(),
            key: "app.unstoppable.ai".to_owned(),
        }
    }

    /// The normalized origin, without a trailing `/` or scheme's default port.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.url
    }

    /// The key fleet stores this origin's rows under. HTTPS uses the host plus
    /// any non-default port (`app.unstoppable.ai`, `127.0.0.1:3000`); HTTP
    /// loopback origins add an `http:` prefix (`http:localhost`,
    /// `http:127.0.0.1:3000`).
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// The address policy requests to this origin use: public addresses for
    /// a public origin, the origin itself for a loopback one.
    ///
    /// # Errors
    /// [`CanopyError::Origin`] if `fleet-oauth` refuses the origin.
    pub fn address_policy(&self) -> Result<AddressPolicy, CanopyError> {
        AddressPolicy::for_resource(&self.url).map_err(|_| CanopyError::Origin)
    }
}

impl fmt::Display for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.url)
    }
}

impl fmt::Debug for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Origin").field(&self.url).finish()
    }
}

/// How fleet names itself to Canopy on the consent page and the key.
#[derive(Debug, Clone, Copy)]
pub struct ClientInfo<'a> {
    /// `client_name`: "Fleet".
    pub name: &'a str,
    /// `client_device_id`: fleet's install id (`kv` `canopy.device_id`).
    pub device_id: &'a str,
    /// `client_version`: the build.
    pub version: &'a str,
    /// `client_hostname`: this machine's host name.
    pub hostname: &'a str,
}

/// Canopy's consent page for one attempt:
/// `<origin>/desktop-auth?state&code_challenge&code_challenge_method=S256&redirect_uri&client_name&client_device_id&client_version&client_hostname`.
#[must_use]
pub fn authorize_url(
    origin: &Origin,
    pkce: &Pkce,
    state: &State,
    redirect_uri: &str,
    client: &ClientInfo<'_>,
) -> String {
    let challenge = pkce.challenge();
    let parameters = [
        ("state", state.as_str()),
        ("code_challenge", challenge.as_str()),
        ("code_challenge_method", "S256"),
        ("redirect_uri", redirect_uri),
        ("client_name", client.name),
        ("client_device_id", client.device_id),
        ("client_version", client.version),
        ("client_hostname", client.hostname),
    ];
    let query = parameters
        .iter()
        .map(|(name, value)| format!("{}={}", form_encode(name), form_encode(value)))
        .collect::<Vec<_>>()
        .join("&");
    format!("{}/desktop-auth?{query}", origin.as_str())
}

/// The exchange's `correlationId`: the first 16 hex characters of
/// `sha256(state)`.
#[must_use]
pub fn correlation_id(state: &State) -> String {
    correlation_id_for(state.as_str())
}

/// What a successful code exchange answers. The key is redacted in `Debug`.
#[derive(Debug, Clone)]
pub struct TokenResponse {
    /// The `csk_` key.
    pub token: Secret,
    /// The server's id of the key (`userApiKey.id`).
    pub key_id: String,
    /// The signed-in person.
    pub account: CanopyUser,
    /// The account's organizations.
    pub organizations: Vec<CanopyOrganization>,
    /// The personal organization's id.
    pub personal_organization: Option<String>,
    /// The account's teams.
    pub teams: Vec<CanopyTeam>,
    /// Server capability names.
    pub capabilities: Vec<String>,
    /// The organizations' telemetry and usage-data policies.
    pub telemetry: CanopyTelemetry,
}

/// One connection attempt's relay credential. Debug omits every credential-bearing field.
pub struct RelayToken {
    /// The opaque bearer, moved into the caller's zeroizing container.
    pub token: String,
    /// The relay websocket endpoint.
    pub relay_url: String,
    /// Canopy's RFC3339 expiry timestamp.
    pub expires_at: String,
}

impl fmt::Debug for RelayToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RelayToken").finish_non_exhaustive()
    }
}

/// The account fields returned by Canopy without a token or key id.
#[derive(Debug, Clone)]
pub struct AccountProbe {
    /// The signed-in person.
    pub account: CanopyUser,
    /// The account's organizations.
    pub organizations: Vec<CanopyOrganization>,
    /// The personal organization's id.
    pub personal_organization: Option<String>,
    /// The account's teams.
    pub teams: Vec<CanopyTeam>,
    /// Server capability names.
    pub capabilities: Vec<String>,
    /// The organizations' telemetry and usage-data policies.
    pub telemetry: CanopyTelemetry,
}

/// A typed client for one origin. Every request goes through
/// `fleet-oauth`'s helper: DNS pinned, 15 s timeout, 256 KiB cap, no
/// redirects. Only GET requests retry.
#[derive(Debug, Clone)]
pub struct Client {
    origin: Origin,
    user_agent: String,
}

const GET_RETRY_DELAYS: [Duration; 2] = [Duration::from_millis(400), Duration::from_millis(1_500)];
const MAX_RETRY_AFTER: Duration = Duration::from_secs(5);

impl Client {
    /// A client for `origin`.
    #[must_use]
    pub fn new(origin: Origin) -> Self {
        Self::with_version_and_build(
            origin,
            env!("CARGO_PKG_VERSION"),
            fleet_core::build_id::UNKNOWN,
        )
    }

    /// A client for `origin` with the caller's fleet version and build id.
    #[must_use]
    pub fn with_version_and_build(origin: Origin, version: &str, build: &str) -> Self {
        Self {
            origin,
            user_agent: format!("fleet/{version} ({build})"),
        }
    }

    /// The origin this client calls.
    #[must_use]
    pub fn origin(&self) -> &Origin {
        &self.origin
    }

    /// `POST /api/v1/desktop-app/desktop-auth/token`: exchanges a code for
    /// the key and the account snapshot.
    ///
    /// # Errors
    /// See [`ExchangeError`]. A missing `token`, `userApiKey.id` or
    /// `account.id`, or other unreadable account facts, is
    /// [`CanopyError::InvalidResponse`]; when the answer still carried a key, it is in
    /// [`ExchangeError::issued_key`] for the caller to revoke.
    #[expect(
        clippy::result_large_err,
        reason = "cold failure path; the refused answer's key must reach the caller to be revoked"
    )]
    pub async fn exchange_code(
        &self,
        code: &str,
        pkce: &Pkce,
        redirect_uri: &str,
        client: &ClientInfo<'_>,
        correlation_id: &str,
    ) -> Result<TokenResponse, ExchangeError> {
        let body = serde_json::to_vec(&ExchangeRequest {
            grant_type: "authorization_code",
            code,
            code_verifier: pkce.verifier().expose(),
            redirect_uri,
            client_name: client.name,
            client_device_id: client.device_id,
            client_version: client.version,
            client_hostname: client.hostname,
            correlation_id,
        })
        .map_err(|_| CanopyError::InvalidResponse)?;
        let response = self
            .request(
                Method::POST,
                "/api/v1/desktop-app/desktop-auth/token",
                Bytes::from(body),
                None,
            )
            .await?;
        if !(200..300).contains(&response.status) {
            return Err(
                status_error(response.status, &response.headers, &response.body, None).into(),
            );
        }
        decode_token_response(&response.body)
    }

    /// `GET /api/v1/desktop-app/account`: reads the current account snapshot.
    ///
    /// # Errors
    /// See [`CanopyError`]. A missing or empty `account.id` is
    /// [`CanopyError::InvalidResponse`].
    pub async fn account(&self, key: &Secret) -> Result<AccountProbe, CanopyError> {
        let response = self
            .request(
                Method::GET,
                "/api/v1/desktop-app/account",
                Bytes::new(),
                Some(key),
            )
            .await?;
        if !(200..300).contains(&response.status) {
            return Err(status_error(
                response.status,
                &response.headers,
                &response.body,
                Some(key),
            ));
        }
        decode_account_probe(&response.body)
    }

    /// `POST /api/v1/desktop-app/auth-link`: mints a single-use Canopy web
    /// consume URL for a same-origin path.
    ///
    /// The URL is returned only to the caller. It is not logged or included in
    /// an error. The write is never retried.
    ///
    /// # Errors
    /// [`CanopyError::InvalidResponse`] when `redirect_path` is unsafe or the
    /// answer is not a trusted consume URL; otherwise see [`CanopyError`].
    pub async fn auth_link(
        &self,
        key: &Secret,
        redirect_path: &str,
    ) -> Result<CanopyWebLink, CanopyError> {
        if !validate_web_path(redirect_path) {
            return Err(CanopyError::InvalidResponse);
        }
        let redirect_path = redirect_path.trim();

        let body = serde_json::to_vec(&AuthLinkRequest { redirect_path })
            .map_err(|_| CanopyError::InvalidResponse)?;
        let response = self
            .request(
                Method::POST,
                AUTH_LINK_MINT_PATH,
                Bytes::from(body),
                Some(key),
            )
            .await?;
        if !(200..300).contains(&response.status) {
            return Err(status_error(
                response.status,
                &response.headers,
                &response.body,
                Some(key),
            ));
        }

        let answer = serde_json::from_slice::<AuthLinkResponse>(&response.body)
            .map_err(|_| CanopyError::InvalidResponse)?;
        if !is_trusted_consume_url(&self.origin, &answer.url) {
            return Err(CanopyError::InvalidResponse);
        }
        Ok(CanopyWebLink { url: answer.url })
    }

    /// `GET /api/v1/entitlements`: reads the current account's capabilities,
    /// plan and trial.
    ///
    /// # Errors
    /// See [`CanopyError`].
    pub async fn entitlements(&self, key: &Secret) -> Result<CanopyEntitlements, CanopyError> {
        let response = self
            .request(Method::GET, "/api/v1/entitlements", Bytes::new(), Some(key))
            .await?;
        if !(200..300).contains(&response.status) {
            return Err(status_error(
                response.status,
                &response.headers,
                &response.body,
                Some(key),
            ));
        }
        decode_entitlements(&response.body)
    }

    /// `DELETE /api/v1/desktop-app/desktop-auth/current-key` with the key as
    /// the bearer: revokes that key.
    ///
    /// # Errors
    /// See [`CanopyError`].
    pub async fn revoke_current_key(&self, key: &Secret) -> Result<(), CanopyError> {
        let response = self
            .request(
                Method::DELETE,
                "/api/v1/desktop-app/desktop-auth/current-key",
                Bytes::new(),
                Some(key),
            )
            .await?;
        if (200..300).contains(&response.status) {
            Ok(())
        } else {
            Err(status_error(
                response.status,
                &response.headers,
                &response.body,
                Some(key),
            ))
        }
    }

    /// Mints one fresh relay credential, without retrying the POST.
    ///
    /// # Errors
    /// A 401 is always `Unauthorized`; other errors carry sanitized codes only.
    pub async fn mint_relay_token(
        &self,
        key: &Secret,
        device_id: &str,
    ) -> Result<RelayToken, CanopyError> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Reply {
            token: String,
            relay_url: String,
            expires_at: String,
        }
        let body = serde_json::to_vec(&serde_json::json!({"deviceId": device_id}))
            .map_err(|_| CanopyError::InvalidResponse)?;
        let response = self
            .request(
                Method::POST,
                "/api/v1/device-relay/token",
                Bytes::from(body),
                Some(key),
            )
            .await?;
        if response.status == 401 {
            return Err(CanopyError::Unauthorized);
        }
        if !(200..300).contains(&response.status) {
            return Err(status_error(
                response.status,
                &response.headers,
                &response.body,
                Some(key),
            ));
        }
        let reply: Reply =
            serde_json::from_slice(&response.body).map_err(|_| CanopyError::InvalidResponse)?;
        if reply.token.is_empty() || reply.relay_url.is_empty() || reply.expires_at.is_empty() {
            return Err(CanopyError::InvalidResponse);
        }
        Ok(RelayToken {
            token: reply.token,
            relay_url: reply.relay_url,
            expires_at: reply.expires_at,
        })
    }

    /// `POST /api/v1/product-activity/turns`: reports the one-way hash of a
    /// person-started turn. This write is sent once; retries belong to the
    /// caller's bounded sender task.
    ///
    /// # Errors
    /// See [`CanopyError`]. The request contains only `turnKey`; no turn
    /// content or organization identifier is sent.
    pub async fn post_turn_signal(&self, key: &Secret, turn_key: &str) -> Result<(), CanopyError> {
        if turn_key.len() != 64
            || !turn_key
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(CanopyError::InvalidResponse);
        }
        let body = serde_json::to_vec(&TurnSignalRequest { turn_key })
            .map_err(|_| CanopyError::InvalidResponse)?;
        let response = self
            .request(
                Method::POST,
                "/api/v1/product-activity/turns",
                Bytes::from(body),
                Some(key),
            )
            .await?;
        if (200..300).contains(&response.status) {
            Ok(())
        } else {
            Err(status_error(
                response.status,
                &response.headers,
                &response.body,
                Some(key),
            ))
        }
    }

    /// `POST /api/v1/desktop-app/telemetry/ingest`: uploads one prepared
    /// ingest request body (metadata only; the caller builds it). Sent once;
    /// retries belong to the caller's outbox. No client-surface headers.
    ///
    /// # Errors
    /// See [`CanopyError`]. A refusal carries only the sanitized server
    /// `code`, never the body.
    pub async fn post_telemetry_ingest(
        &self,
        key: &Secret,
        body: Bytes,
    ) -> Result<(), CanopyError> {
        let response = self
            .request(
                Method::POST,
                "/api/v1/desktop-app/telemetry/ingest",
                body,
                Some(key),
            )
            .await?;
        if (200..300).contains(&response.status) {
            Ok(())
        } else {
            Err(status_error(
                response.status,
                &response.headers,
                &response.body,
                Some(key),
            ))
        }
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        body: Bytes,
        key: Option<&Secret>,
    ) -> Result<fleet_oauth::http::HttpResponse, CanopyError> {
        let policy = self.origin.address_policy()?;
        let url = format!("{}{path}", self.origin.as_str());
        let attempts = if method == Method::GET {
            GET_RETRY_DELAYS.len() + 1
        } else {
            1
        };

        for attempt in 0..attempts {
            let mut headers = HeaderMap::new();
            headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
            let user_agent =
                HeaderValue::from_str(&self.user_agent).map_err(|_| CanopyError::Network {
                    kind: NetworkKind::Other,
                })?;
            headers.insert(USER_AGENT, user_agent);
            if method == Method::POST {
                headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            }
            if let Some(key) = key {
                let mut authorization = HeaderValue::from_str(&format!("Bearer {}", key.expose()))
                    .map_err(|_| CanopyError::Network {
                        kind: NetworkKind::Other,
                    })?;
                authorization.set_sensitive(true);
                headers.insert(AUTHORIZATION, authorization);
            }

            match fleet_oauth::http::request(method.clone(), &url, body.clone(), headers, &policy)
                .await
            {
                Ok(response) if attempt + 1 < attempts && should_retry_status(response.status) => {
                    let delay = retry_delay(attempt, retry_after_seconds(&response.headers));
                    tokio::time::sleep(delay).await;
                }
                Ok(response) => return Ok(response),
                Err(error) if attempt + 1 < attempts && is_network_error(&error) => {
                    tokio::time::sleep(retry_delay(attempt, None)).await;
                }
                Err(error) => return Err(map_http_error(&error)),
            }
        }

        Err(CanopyError::Network {
            kind: NetworkKind::Other,
        })
    }
}

fn is_trusted_consume_url(origin: &Origin, value: &str) -> bool {
    if value.contains('\\') || value.bytes().any(|byte| byte.is_ascii_control()) {
        return false;
    }

    // Check the raw authority too: WHATWG parsing represents `https://@host`
    // with an empty username, which otherwise looks like no credentials.
    let Some((scheme, after_scheme)) = value.split_once(':') else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("https") && !scheme.eq_ignore_ascii_case("http") {
        return false;
    }
    let Some(authority_and_path) = after_scheme.strip_prefix("//") else {
        return false;
    };
    let authority = authority_and_path
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_default();
    if authority.is_empty() || authority.contains('@') {
        return false;
    }

    let Ok(candidate) = Url::parse(value) else {
        return false;
    };
    let Ok(expected) = Url::parse(origin.as_str()) else {
        return false;
    };
    let Some(candidate_host) = candidate.host_str() else {
        return false;
    };
    let Some(expected_host) = expected.host_str() else {
        return false;
    };
    let secure_scheme = candidate.scheme() == "https"
        || (candidate.scheme() == "http" && is_loopback_host(candidate_host));

    // Canopy's desktop validator leaves the query opaque. Consume reads only
    // the first `code`; query fields cannot replace this origin or pathname.
    // Return the original URL so duplicate ordering and encoding stay intact.
    secure_scheme
        && candidate.scheme() == expected.scheme()
        && candidate_host == expected_host
        && candidate.port_or_known_default() == expected.port_or_known_default()
        && candidate.username().is_empty()
        && candidate.password().is_none()
        && candidate.fragment().is_none()
        && candidate.path() == AUTH_LINK_CONSUME_PATH
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AuthLinkRequest<'a> {
    redirect_path: &'a str,
}

#[derive(Deserialize)]
struct AuthLinkResponse {
    url: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ExchangeRequest<'a> {
    grant_type: &'static str,
    code: &'a str,
    code_verifier: &'a str,
    redirect_uri: &'a str,
    client_name: &'a str,
    client_device_id: &'a str,
    client_version: &'a str,
    client_hostname: &'a str,
    correlation_id: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TurnSignalRequest<'a> {
    turn_key: &'a str,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TokenResponseDto {
    token: String,
    user_api_key: UserApiKeyDto,
    #[serde(flatten)]
    account: AccountProbeDto,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AccountProbeDto {
    account: AccountDto,
    #[serde(default)]
    organizations: Vec<OrganizationDto>,
    #[serde(default)]
    personal_organization_id: Option<String>,
    #[serde(default)]
    teams: Vec<TeamDto>,
    #[serde(default)]
    capabilities: Vec<String>,
    #[serde(default)]
    enforced_settings: Option<Value>,
    #[serde(default)]
    telemetry_enforcement_unavailable: bool,
}

#[derive(Deserialize)]
struct UserApiKeyDto {
    id: String,
}

#[derive(Deserialize)]
struct AccountDto {
    id: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    email: String,
    #[serde(default)]
    role: String,
}

#[derive(Deserialize)]
struct OrganizationDto {
    id: String,
    #[serde(default)]
    name: String,
}

#[derive(Deserialize)]
struct TeamDto {
    id: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    organization: Option<TeamOrganizationDto>,
}

#[derive(Deserialize)]
struct TeamOrganizationDto {
    id: String,
}

impl TryFrom<TokenResponseDto> for TokenResponse {
    type Error = CanopyError;

    fn try_from(dto: TokenResponseDto) -> Result<Self, Self::Error> {
        if dto.token.is_empty() || dto.user_api_key.id.is_empty() {
            return Err(CanopyError::InvalidResponse);
        }
        let account = AccountProbe::try_from(dto.account)?;

        Ok(Self {
            token: Secret::new(dto.token),
            key_id: dto.user_api_key.id,
            account: account.account,
            organizations: account.organizations,
            personal_organization: account.personal_organization,
            teams: account.teams,
            capabilities: account.capabilities,
            telemetry: account.telemetry,
        })
    }
}

impl TryFrom<AccountProbeDto> for AccountProbe {
    type Error = CanopyError;

    fn try_from(dto: AccountProbeDto) -> Result<Self, Self::Error> {
        if dto.account.id.is_empty() {
            return Err(CanopyError::InvalidResponse);
        }
        let account = CanopyUser {
            id: dto.account.id,
            name: dto.account.name,
            email: dto.account.email,
            role: match dto.account.role.as_str() {
                "VIEWER" => CanopyRole::Viewer,
                "DEVELOPER" => CanopyRole::Developer,
                "ADMIN" => CanopyRole::Admin,
                _ => CanopyRole::Unknown,
            },
        };
        let organizations = dto
            .organizations
            .into_iter()
            .map(|organization| CanopyOrganization {
                id: organization.id,
                name: organization.name,
            })
            .collect();
        let teams = dto
            .teams
            .into_iter()
            .map(|team| CanopyTeam {
                id: team.id,
                name: team.name,
                organization: team.organization.map(|organization| organization.id),
            })
            .collect();
        let telemetry = CanopyTelemetry {
            organizations: parse_enforced_settings(dto.enforced_settings),
            turn_signal: None,
            ingest: None,
            enforcement_unavailable: dto.telemetry_enforcement_unavailable,
        };

        Ok(Self {
            account,
            organizations,
            personal_organization: dto.personal_organization_id,
            teams,
            capabilities: dto.capabilities,
            telemetry,
        })
    }
}

// The key is taken out before the rest is validated, so an answer with a
// usable key and unreadable account facts still hands the key back to revoke.
#[expect(
    clippy::result_large_err,
    reason = "cold failure path; the refused answer's key must reach the caller to be revoked"
)]
fn decode_token_response(body: &[u8]) -> Result<TokenResponse, ExchangeError> {
    let value = serde_json::from_slice::<Value>(body).map_err(|_| CanopyError::InvalidResponse)?;
    let issued_key = value
        .get("token")
        .and_then(Value::as_str)
        .filter(|token| !token.is_empty())
        .map(Secret::new);
    let issued_key_id = value
        .pointer("/userApiKey/id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_owned);
    serde_json::from_value::<TokenResponseDto>(value)
        .map_err(|_| CanopyError::InvalidResponse)
        .and_then(TokenResponse::try_from)
        .map_err(|error| ExchangeError {
            error,
            issued_key,
            issued_key_id,
        })
}

fn decode_account_probe(body: &[u8]) -> Result<AccountProbe, CanopyError> {
    let response = serde_json::from_slice::<AccountProbeDto>(body)
        .map_err(|_| CanopyError::InvalidResponse)?;
    AccountProbe::try_from(response)
}

fn decode_entitlements(body: &[u8]) -> Result<CanopyEntitlements, CanopyError> {
    let value = serde_json::from_slice::<Value>(body).map_err(|_| CanopyError::InvalidResponse)?;
    let Some(object) = value.as_object() else {
        return Err(CanopyError::InvalidResponse);
    };
    let capabilities = object
        .get("capabilities")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str);
    let mut data_sync_control = false;
    let mut remote_control = false;
    for capability in capabilities {
        match capability {
            "data_sync_control" => data_sync_control = true,
            "remote_control" => remote_control = true,
            _ => {}
        }
    }
    let plan = object.get("plan").and_then(parse_plan);
    let trial = object.get("trial").and_then(parse_trial);

    Ok(CanopyEntitlements {
        data_sync_control,
        remote_control,
        plan,
        trial,
    })
}

fn parse_plan(value: &Value) -> Option<CanopyPlan> {
    let object = value.as_object()?;
    Some(CanopyPlan {
        key: object.get("key")?.as_str()?.to_owned(),
        display_name: object.get("displayName")?.as_str()?.to_owned(),
    })
}

fn parse_trial(value: &Value) -> Option<CanopyTrial> {
    let object = value.as_object()?;
    Some(CanopyTrial {
        active: object.get("active")?.as_bool()?,
        ends_at: object.get("endsAt")?.as_str()?.to_owned(),
    })
}

fn parse_enforced_settings(settings: Option<Value>) -> Vec<CanopyOrgPolicies> {
    match settings {
        Some(Value::Array(entries)) => entries.iter().map(parse_organization_policies).collect(),
        _ => vec![CanopyOrgPolicies {
            organization: String::new(),
            organization_name: String::new(),
            usage_data: None,
            telemetry_sync: None,
            other_kinds: Vec::new(),
            unreadable: true,
        }],
    }
}

fn parse_organization_policies(entry: &Value) -> CanopyOrgPolicies {
    let Some(entry) = entry.as_object() else {
        return unreadable_organization(String::new(), String::new());
    };
    let mut unreadable = false;
    let organization = entry
        .get("organizationId")
        .and_then(Value::as_str)
        .map_or_else(
            || {
                unreadable = true;
                String::new()
            },
            str::to_owned,
        );
    let organization_name = entry
        .get("organizationName")
        .and_then(Value::as_str)
        .map_or_else(
            || {
                unreadable = true;
                String::new()
            },
            str::to_owned,
        );
    let Some(policies) = entry.get("policies").and_then(Value::as_array) else {
        return unreadable_organization(organization, organization_name);
    };

    let mut result = CanopyOrgPolicies {
        organization,
        organization_name,
        usage_data: None,
        telemetry_sync: None,
        other_kinds: Vec::new(),
        unreadable,
    };
    // A second policy of a kind fleet acts on would otherwise replace the first: fail closed.
    for policy in policies {
        match parse_enforced_policy(policy) {
            Some(EnforcedPolicy::UsageData(policy)) => {
                result.unreadable |= result.usage_data.replace(policy).is_some();
            }
            Some(EnforcedPolicy::TelemetrySync(policy)) => {
                result.unreadable |= result.telemetry_sync.replace(policy).is_some();
            }
            Some(EnforcedPolicy::Other(kind)) => result.other_kinds.push(kind),
            None => result.unreadable = true,
        }
    }
    result
}

fn unreadable_organization(organization: String, organization_name: String) -> CanopyOrgPolicies {
    CanopyOrgPolicies {
        organization,
        organization_name,
        usage_data: None,
        telemetry_sync: None,
        other_kinds: Vec::new(),
        unreadable: true,
    }
}

enum EnforcedPolicy {
    UsageData(CanopyUsageDataPolicy),
    TelemetrySync(CanopyTelemetrySyncPolicy),
    Other(String),
}

fn parse_enforced_policy(policy: &Value) -> Option<EnforcedPolicy> {
    let policy = policy.as_object()?;
    let kind = policy.get("kind")?.as_str()?;
    match kind {
        "usage-data" => {
            let prohibited = policy.get("prohibited")?.as_object()?;
            let active_use_signal = match prohibited.get("activeUseSignal") {
                None => false,
                Some(Value::Bool(value)) => *value,
                Some(_) => return None,
            };
            Some(EnforcedPolicy::UsageData(CanopyUsageDataPolicy {
                active_use_signal,
            }))
        }
        "telemetry-sync" => {
            let scopes = parse_telemetry_scopes(policy.get("scopes")?)?;
            let prohibited_scopes = match policy.get("prohibitedScopes") {
                Some(scopes) => Some(parse_telemetry_scopes(scopes)?),
                None => None,
            };
            Some(EnforcedPolicy::TelemetrySync(CanopyTelemetrySyncPolicy {
                scopes,
                prohibited_scopes,
            }))
        }
        other => Some(EnforcedPolicy::Other(other.to_owned())),
    }
}

fn parse_telemetry_scopes(scopes: &Value) -> Option<CanopyTelemetryScopes> {
    let scopes = scopes.as_object()?;
    let summaries = match scopes.get("summaries") {
        Some(value) => Some(value.as_bool()?),
        None => None,
    };
    Some(CanopyTelemetryScopes {
        transcripts: scopes.get("transcripts")?.as_bool()?,
        plans: scopes.get("plans")?.as_bool()?,
        metadata: scopes.get("metadata")?.as_bool()?,
        summaries,
    })
}

fn status_error(
    status: u16,
    headers: &HeaderMap,
    body: &[u8],
    bearer: Option<&Secret>,
) -> CanopyError {
    let value = serde_json::from_slice::<Value>(body).ok();
    if status == 401 && value.as_ref().is_some_and(is_canopy_rejection) {
        return CanopyError::Unauthorized;
    }

    let (code, reason) = value.as_ref().map_or((None, None), |value| {
        let code = value
            .get("error")
            .and_then(Value::as_object)
            .and_then(|error| error.get("code"))
            .and_then(Value::as_str)
            .or_else(|| value.get("code").and_then(Value::as_str));
        let reason = value
            .get("error")
            .and_then(Value::as_object)
            .and_then(|error| error.get("reason"))
            .and_then(Value::as_str)
            .or_else(|| value.get("reason").and_then(Value::as_str))
            .or_else(|| {
                value
                    .get("error")
                    .and_then(Value::as_object)
                    .and_then(|error| error.get("message"))
                    .and_then(Value::as_str)
            })
            .or_else(|| value.get("error").and_then(Value::as_str));
        (
            sanitize_code_or_reason(code, bearer),
            sanitize_code_or_reason(reason, bearer),
        )
    });
    let request_id = headers
        .get("x-request-id")
        .or_else(|| headers.get("request-id"))
        .and_then(|value| value.to_str().ok())
        .and_then(|value| sanitize_request_id(value, bearer));
    let retry_after = retry_after_seconds(headers);

    CanopyError::Http {
        status,
        code,
        reason,
        request_id,
        retry_after,
    }
}

fn is_canopy_rejection(value: &Value) -> bool {
    let Some(error) = value.get("error") else {
        return false;
    };
    error.as_str().is_some_and(|message| !message.is_empty())
        || error
            .get("message")
            .and_then(Value::as_str)
            .is_some_and(|message| !message.is_empty())
}

fn sanitize_code_or_reason(value: Option<&str>, bearer: Option<&Secret>) -> Option<String> {
    let value = value?;
    let valid = !value.is_empty()
        && value.len() <= 64
        && value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'.' | b'-')
        });
    let reflects_bearer = bearer.is_some_and(|key| value.contains(key.expose()));
    (valid && !reflects_bearer).then(|| value.to_owned())
}

fn sanitize_request_id(value: &str, bearer: Option<&Secret>) -> Option<String> {
    let valid = !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-');
    let reflects_bearer = bearer.is_some_and(|key| value.contains(key.expose()));
    (valid && !reflects_bearer).then(|| value.to_owned())
}

fn retry_after_seconds(headers: &HeaderMap) -> Option<u64> {
    headers
        .get("retry-after")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse().ok())
}

fn retry_delay(retry_index: usize, retry_after: Option<u64>) -> Duration {
    let backoff = GET_RETRY_DELAYS[retry_index];
    let retry_after = retry_after
        .map(|seconds| Duration::from_secs(seconds.min(MAX_RETRY_AFTER.as_secs())))
        .unwrap_or_default();
    backoff.max(retry_after)
}

fn should_retry_status(status: u16) -> bool {
    status == 429 || (500..=599).contains(&status)
}

fn is_network_error(error: &OAuthError) -> bool {
    matches!(
        error,
        OAuthError::Dns | OAuthError::Timeout | OAuthError::Network
    )
}

fn map_http_error(error: &OAuthError) -> CanopyError {
    match error {
        OAuthError::Dns => CanopyError::Network {
            kind: NetworkKind::Dns,
        },
        OAuthError::Timeout => CanopyError::Network {
            kind: NetworkKind::Timeout,
        },
        OAuthError::Network => CanopyError::Network {
            kind: NetworkKind::Other,
        },
        OAuthError::HttpStatus { status } => CanopyError::Http {
            status: *status,
            code: None,
            reason: None,
            request_id: None,
            retry_after: None,
        },
        OAuthError::ContentType | OAuthError::InvalidResponse | OAuthError::ResponseTooLarge => {
            CanopyError::InvalidResponse
        }
        OAuthError::InvalidMetadata
        | OAuthError::AddressPolicy
        | OAuthError::ResourceMismatch
        | OAuthError::ResourceMetadataLocation => CanopyError::Origin,
        OAuthError::InvalidScope => CanopyError::InvalidResponse,
        OAuthError::Discovery { cause, .. } => map_http_error(cause),
        OAuthError::IssuerMismatch | OAuthError::PkceS256Required | OAuthError::Token(_) => {
            CanopyError::Network {
                kind: NetworkKind::Other,
            }
        }
    }
}

fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .trim_matches(['[', ']'])
            .parse::<IpAddr>()
            .is_ok_and(|address| address.is_loopback())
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

fn correlation_id_for(state: &str) -> String {
    HEXLOWER.encode(&Sha256::digest(state.as_bytes())[..8])
}

/// A network failure class from the shared OAuth HTTP helper.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetworkKind {
    /// The hostname did not resolve to an allowed address.
    Dns,
    /// The request exceeded its 15 second timeout.
    Timeout,
    /// Another transport failure, including refused connections and TLS errors.
    Other,
}

/// A failed Canopy call. Value-free: no body, no bearer and no URL query.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CanopyError {
    /// The origin is not one fleet accepts.
    #[error("invalid Canopy origin")]
    Origin,
    /// A 401 with Canopy's JSON error body: the key was rejected.
    #[error("Canopy rejected the key")]
    Unauthorized,
    /// An unsuccessful status with sanitized diagnostic fields.
    #[error("Canopy answered HTTP {status}")]
    Http {
        /// HTTP status code.
        status: u16,
        /// A short sanitized server error code.
        code: Option<String>,
        /// A short sanitized server reason.
        reason: Option<String>,
        /// A short sanitized request id response header.
        request_id: Option<String>,
        /// `Retry-After`, in seconds, when the response provided it.
        retry_after: Option<u64>,
    },
    /// The request did not complete.
    #[error("could not reach Canopy")]
    Network {
        /// Classified transport failure.
        kind: NetworkKind,
    },
    /// The answer could not be read.
    #[error("Canopy sent an answer fleet could not read")]
    InvalidResponse,
}

/// A failed code exchange. Value-free in `Debug` and `Display`.
#[derive(Debug)]
pub struct ExchangeError {
    /// What went wrong.
    pub error: CanopyError,
    /// A key Canopy issued in an answer fleet refused. The caller revokes it.
    pub issued_key: Option<Secret>,
    /// That key's public id, when the answer carried one.
    pub issued_key_id: Option<String>,
}

impl From<CanopyError> for ExchangeError {
    fn from(error: CanopyError) -> Self {
        Self {
            error,
            issued_key: None,
            issued_key_id: None,
        }
    }
}

impl CanopyError {
    /// A short value-free category for answers and logs (`rejected`,
    /// `status_503`, `network`, `timeout`, `decode`, `origin`).
    #[must_use]
    pub fn category(&self) -> String {
        match self {
            Self::Origin => "origin".to_owned(),
            Self::Unauthorized => "rejected".to_owned(),
            Self::Http { status, .. } => format!("status_{status}"),
            Self::Network {
                kind: NetworkKind::Timeout,
            } => "timeout".to_owned(),
            Self::Network {
                kind: NetworkKind::Dns | NetworkKind::Other,
            } => "network".to_owned(),
            Self::InvalidResponse => "decode".to_owned(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fmt::Write as _;

    use fleet_core::canopy::{CanopyRole, CanopyTelemetryScopes};
    use fleet_oauth::{
        AddressPolicy, CallbackBind, CallbackHost, Pkce, Secret, State, parse_callback_url,
    };
    use serde_json::{Value, json};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;

    use super::*;

    const TOKEN_RESPONSE: &str = include_str!("../tests/fixtures/token-response.json");

    #[test]
    fn origin_accepts_secure_and_loopback_origins_and_trims_root_slash() {
        let accepted = [
            ("https://app.unstoppable.ai", "app.unstoppable.ai"),
            ("https://127.0.0.1", "127.0.0.1"),
            ("http://127.0.0.1", "http:127.0.0.1"),
            ("http://localhost/", "http:localhost"),
            ("http://[::1]:3000/", "http:[::1]:3000"),
        ];
        for (input, expected_key) in accepted {
            let origin = Origin::parse(input).unwrap();
            assert_eq!(origin.key(), expected_key, "input: {input}");
            assert!(!origin.as_str().ends_with('/'), "input: {input}");
        }
        assert_eq!(
            Origin::parse("https://app.unstoppable.ai/")
                .unwrap()
                .as_str(),
            "https://app.unstoppable.ai"
        );
    }

    #[test]
    fn origin_refuses_unsafe_or_non_origin_urls() {
        let refused = [
            "http://192.168.1.2",
            "https://user:password@example.com",
            "https://example.com/path",
            "https://example.com?query=1",
            "https://example.com#fragment",
            "ftp://example.com",
            "file:///tmp/example",
        ];
        for input in refused {
            assert!(
                matches!(Origin::parse(input), Err(CanopyError::Origin)),
                "input: {input}"
            );
        }
    }

    #[test]
    fn origin_key_normalizes_host_and_omits_default_ports() {
        assert_eq!(Origin::production().key(), "app.unstoppable.ai");
        assert_eq!(
            Origin::parse("https://APP.Unstoppable.AI").unwrap().key(),
            "app.unstoppable.ai"
        );
        assert_eq!(
            Origin::parse("https://app.unstoppable.ai:443")
                .unwrap()
                .key(),
            "app.unstoppable.ai"
        );
        assert_eq!(
            Origin::parse("http://127.0.0.1:80").unwrap().key(),
            "http:127.0.0.1"
        );
        assert_eq!(
            Origin::parse("http://127.0.0.1:3000").unwrap().key(),
            "http:127.0.0.1:3000"
        );
        assert_eq!(
            Origin::parse("https://127.0.0.1:3000").unwrap().key(),
            "127.0.0.1:3000"
        );
        assert_ne!(
            Origin::parse("http://127.0.0.1:3000").unwrap().key(),
            Origin::parse("https://127.0.0.1:3000").unwrap().key()
        );
    }

    #[test]
    fn origin_default_ports_are_canonicalized() {
        let https_with_port = Origin::parse("https://app.unstoppable.ai:443").unwrap();
        let https_without_port = Origin::parse("https://app.unstoppable.ai").unwrap();
        assert_eq!(https_with_port, https_without_port);
        assert_eq!(https_with_port.as_str(), https_without_port.as_str());
        assert_eq!(https_with_port.as_str(), "https://app.unstoppable.ai");
        assert_eq!(https_with_port.to_string(), "https://app.unstoppable.ai");
        assert_eq!(https_with_port.key(), https_without_port.key());

        let http_with_port = Origin::parse("http://127.0.0.1:80").unwrap();
        let http_without_port = Origin::parse("http://127.0.0.1").unwrap();
        assert_eq!(http_with_port, http_without_port);
        assert_eq!(http_with_port.as_str(), "http://127.0.0.1");
        assert_eq!(http_with_port.to_string(), "http://127.0.0.1");

        assert_eq!(
            Origin::parse("https://127.0.0.1:3000").unwrap().as_str(),
            "https://127.0.0.1:3000"
        );
    }

    #[test]
    fn web_path_validation_rejects_external_or_ambiguous_destinations() {
        for path in ["/", "/settings", "/settings?tab=privacy", "/settings  "] {
            assert!(validate_web_path(path), "accepted path: {path:?}");
        }

        for path in [
            "",
            "settings",
            " /settings",
            "//evil.example",
            "/\\evil.example",
            "/settings\\..\\evil",
            "/settings\n//evil.example",
            "/settings\n",
        ] {
            assert!(!validate_web_path(path), "refused path: {path:?}");
        }
    }

    #[test]
    fn consume_url_validation_matches_normalized_origin_and_exact_path() {
        let cases = [
            (
                "default port and host case normalize",
                "https://app.example",
                "https://APP.EXAMPLE:443/api/v1/desktop-app/auth-link/consume?code=once",
                true,
            ),
            (
                "another host",
                "https://app.example",
                "https://other.example/api/v1/desktop-app/auth-link/consume?code=once",
                false,
            ),
            (
                "query cannot replace the consume pathname",
                "https://app.example",
                "https://app.example/settings?next=/api/v1/desktop-app/auth-link/consume&code=once",
                false,
            ),
            (
                "wrong port",
                "https://app.example",
                "https://app.example:444/api/v1/desktop-app/auth-link/consume?code=once",
                false,
            ),
            (
                "unicode IDN normalizes to its configured punycode host",
                "https://xn--bcher-kva.example",
                "https://bücher.example/api/v1/desktop-app/auth-link/consume?code=once",
                true,
            ),
            (
                "unicode lookalike host is not the configured host",
                "https://app.example",
                "https://аpp.example/api/v1/desktop-app/auth-link/consume?code=once",
                false,
            ),
            (
                "userinfo authority points elsewhere",
                "https://app.example",
                "https://app.example@evil.example/api/v1/desktop-app/auth-link/consume?code=once",
                false,
            ),
            (
                "empty userinfo is still userinfo",
                "https://app.example",
                "https://@app.example/api/v1/desktop-app/auth-link/consume?code=once",
                false,
            ),
            (
                "backslashes are ambiguous",
                "https://app.example",
                r"https:\\app.example\api\v1\desktop-app\auth-link\consume?code=once",
                false,
            ),
            (
                "encoded route segment is not the exact consume pathname",
                "https://app.example",
                "https://app.example/api/v1/desktop-app/auth-link/%63onsume?code=once",
                false,
            ),
            (
                "query contract permits arbitrary values including at-signs",
                "https://app.example",
                "https://app.example/api/v1/desktop-app/auth-link/consume?code=once@example&code=ignored&redirectPath=//evil.example&next=https://evil.example",
                true,
            ),
            (
                "fragment refused",
                "https://app.example",
                "https://app.example/api/v1/desktop-app/auth-link/consume?code=once#fragment",
                false,
            ),
            (
                "plain HTTP is refused for secure origin",
                "https://app.example",
                "http://app.example/api/v1/desktop-app/auth-link/consume?code=once",
                false,
            ),
            (
                "loopback HTTP origin is allowed",
                "http://127.0.0.1:3000",
                "http://127.0.0.1:3000/api/v1/desktop-app/auth-link/consume?code=once",
                true,
            ),
            (
                "loopback HTTP wrong port is refused",
                "http://127.0.0.1:3000",
                "http://127.0.0.1:3001/api/v1/desktop-app/auth-link/consume?code=once",
                false,
            ),
        ];

        for (label, configured_origin, value, expected) in cases {
            let origin = Origin::parse(configured_origin).unwrap();
            assert_eq!(
                is_trusted_consume_url(&origin, value),
                expected,
                "case: {label}"
            );
        }
    }

    #[tokio::test]
    async fn auth_link_mints_single_use_url_with_the_verified_request_shape() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let origin = Origin::parse(&format!("http://{address}")).unwrap();
        let consume_url = format!(
            "{}{AUTH_LINK_CONSUME_PATH}?code=synthetic-single-use-code",
            origin.as_str()
        );
        let response_body = json!({ "url": &consume_url, "futureField": true }).to_string();
        let response =
            canned_response(200, Some("application/json"), response_body.as_bytes(), &[]);
        let (sender, receiver) = oneshot::channel();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let captured = read_captured_request(&mut stream).await;
            let _ = sender.send(captured);
            stream.write_all(&response).await.unwrap();
        });
        let client = Client::new(origin);
        let key = Secret::new("csk_test_auth_link_only_in_header");

        let link = client
            .auth_link(&key, "/settings?tab=privacy ")
            .await
            .unwrap();
        let captured = receiver.await.unwrap();
        task.await.unwrap();

        assert_eq!(link.url, consume_url);
        assert!(!format!("{link:?}").contains("synthetic-single-use-code"));
        assert_eq!(
            captured.request_line,
            "POST /api/v1/desktop-app/auth-link HTTP/1.1"
        );
        assert_eq!(captured.headers["content-type"], "application/json");
        assert_eq!(
            captured.headers["authorization"],
            "Bearer csk_test_auth_link_only_in_header"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&captured.body).unwrap(),
            json!({ "redirectPath": "/settings?tab=privacy" })
        );
    }

    #[test]
    fn origin_address_policy_uses_loopback_exception_only_for_loopback_origins() {
        assert!(matches!(
            Origin::parse("http://127.0.0.1:3000")
                .unwrap()
                .address_policy()
                .unwrap(),
            AddressPolicy::AllowLoopbackOrigin(_)
        ));
        assert!(matches!(
            Origin::parse("http://localhost")
                .unwrap()
                .address_policy()
                .unwrap(),
            AddressPolicy::AllowLoopbackOrigin(_)
        ));
        assert!(matches!(
            Origin::parse("https://127.0.0.1")
                .unwrap()
                .address_policy()
                .unwrap(),
            AddressPolicy::AllowLoopbackOrigin(_)
        ));
        assert_eq!(
            Origin::production().address_policy().unwrap(),
            AddressPolicy::Public
        );
    }

    #[test]
    fn authorize_url_has_encoded_parameters_and_exact_redirect_uri() {
        let origin = Origin::production();
        let pkce = Pkce::generate();
        let state = State::generate();
        let redirect_uri = "http://127.0.0.1:43123/desktop-connect?next=a+b&path=%2F";
        let client = ClientInfo {
            name: "Fleet + Web",
            device_id: "device id/alpha",
            version: "1.2.3+abc",
            hostname: "host name&lab",
        };

        let url = authorize_url(&origin, &pkce, &state, redirect_uri, &client);
        assert_eq!(
            url,
            format!(
                "https://app.unstoppable.ai/desktop-auth?state={}&code_challenge={}&code_challenge_method=S256&redirect_uri=http%3A%2F%2F127.0.0.1%3A43123%2Fdesktop-connect%3Fnext%3Da%2Bb%26path%3D%252F&client_name=Fleet+%2B+Web&client_device_id=device+id%2Falpha&client_version=1.2.3%2Babc&client_hostname=host+name%26lab",
                state.as_str(),
                pkce.challenge(),
            )
        );
    }

    #[test]
    fn correlation_id_matches_sha256_known_answer() {
        assert_eq!(correlation_id_for("state-value"), "a6b030ed072d78a2");
    }

    #[tokio::test]
    async fn pasted_canopy_callback_requires_bound_host_and_callback_path() {
        let callback = fleet_oauth::CallbackServer::bind(CallbackBind {
            port: None,
            host: CallbackHost::Loopback127,
            path: CALLBACK_PATH.to_owned(),
        })
        .await
        .unwrap();
        let redirect_uri = callback.redirect_uri().to_owned();
        let callback_url = format!("{redirect_uri}?code=code123&state=state123");
        let parsed = parse_callback_url(&callback_url, &redirect_uri).unwrap();
        assert_eq!(parsed.code.unwrap().expose(), "code123");
        assert_eq!(parsed.state, "state123");

        let wrong_path = format!(
            "http://127.0.0.1:{}/wrong?code=code123&state=state123",
            callback_port(&redirect_uri)
        );
        let wrong_host = format!(
            "http://localhost:{}/desktop-connect?code=code123&state=state123",
            callback_port(&redirect_uri)
        );
        assert!(parse_callback_url(&wrong_path, &redirect_uri).is_err());
        assert!(parse_callback_url(&wrong_host, &redirect_uri).is_err());
    }

    #[test]
    fn token_fixture_maps_account_organizations_teams_and_policies() {
        let value: Value = serde_json::from_str(TOKEN_RESPONSE).unwrap();
        let token = value["token"].as_str().unwrap();
        assert_eq!(
            token,
            "csk_test_0000000000000000000000000000000000000000000"
        );
        assert_eq!(value["account"]["email"], "user@example.com");
        assert_eq!(value["account"]["name"], "Example User");
        assert_eq!(value["organizations"][0]["name"], "Example Org");
        assert_eq!(value["account"]["id"], "acct_1");
        assert_eq!(value["organizations"][0]["id"], "org_1");
        assert_eq!(value["teams"][0]["id"], "team_1");
        assert_eq!(value["userApiKey"]["id"], "key_1");
    }

    #[test]
    fn non_array_enforced_settings_create_synthetic_unreadable_entry() {
        let telemetry = parse_enforced_settings(Some(json!({ "unexpected": true })));
        assert_eq!(telemetry.len(), 1);
        assert_eq!(telemetry[0].organization, "");
        assert!(telemetry[0].unreadable);
        assert!(telemetry[0].usage_data.is_none());
    }

    #[test]
    fn active_use_signal_is_strict_and_malformed_values_fail_closed() {
        let cases = [
            (None, false, false, false),
            (Some(json!(true)), true, false, true),
            (Some(json!(false)), false, false, false),
            (Some(json!("true")), false, true, true),
            (Some(json!(1)), false, true, true),
            (Some(Value::Null), false, true, true),
            (Some(json!({ "nested": true })), false, true, true),
        ];
        for (active_signal, expected_active, unreadable, prohibited) in cases {
            let organizations = parse_enforced_settings(Some(usage_data_settings(active_signal)));
            let organization = &organizations[0];
            assert_eq!(organization.unreadable, unreadable);
            assert_eq!(
                organization
                    .usage_data
                    .map(|policy| policy.active_use_signal),
                (!unreadable).then_some(expected_active)
            );
            let telemetry = CanopyTelemetry {
                organizations,
                turn_signal: None,
                ingest: None,
                enforcement_unavailable: false,
            };
            assert_eq!(telemetry.turn_signal_prohibited(), prohibited);
        }

        // A later duplicate policy must not lift an earlier prohibition.
        let mut settings = usage_data_settings(Some(json!(true)));
        let mut allowing = settings[0]["policies"][0].clone();
        allowing["prohibited"]["activeUseSignal"] = json!(false);
        settings[0]["policies"]
            .as_array_mut()
            .unwrap()
            .push(allowing);
        let organizations = parse_enforced_settings(Some(settings));
        assert!(organizations[0].unreadable);
        assert!(
            CanopyTelemetry {
                organizations,
                turn_signal: None,
                ingest: None,
                enforcement_unavailable: false,
            }
            .turn_signal_prohibited()
        );
    }

    fn usage_data_settings(active_signal: Option<Value>) -> Value {
        let mut prohibited = json!({
            "productAnalytics": "unexpected",
            "errorReports": 1,
            "sessionReplay": null,
            "featureFlagIdentity": { "unknown": true }
        });
        if let Some(active_signal) = active_signal {
            prohibited["activeUseSignal"] = active_signal;
        }
        json!([{
            "organizationId": "org_1",
            "organizationName": "Example Org",
            "policies": [{ "kind": "usage-data", "prohibited": prohibited }]
        }])
    }

    #[tokio::test]
    async fn exchange_decodes_token_fixture_and_fails_closed_on_bad_policy() {
        let (client, _request, task) =
            stub_client(200, TOKEN_RESPONSE, Some("application/json")).await;
        let pkce = Pkce::generate();
        let client_info = test_client_info();
        let token = client
            .exchange_code(
                "synthetic-code",
                &pkce,
                "http://127.0.0.1:43123/desktop-connect",
                &client_info,
                "0123456789abcdef",
            )
            .await
            .unwrap();
        task.await.unwrap();

        assert_eq!(
            token.token.expose(),
            "csk_test_0000000000000000000000000000000000000000000"
        );
        assert_eq!(token.key_id, "key_1");
        assert_eq!(token.account.id, "acct_1");
        assert_eq!(token.account.name, "Example User");
        assert_eq!(token.account.email, "user@example.com");
        assert_eq!(token.account.role, CanopyRole::Developer);
        assert_eq!(token.organizations.len(), 1);
        assert_eq!(token.organizations[0].name, "Example Org");
        assert_eq!(token.personal_organization.as_deref(), Some("org_1"));
        assert_eq!(token.teams.len(), 1);
        assert_eq!(token.teams[0].organization.as_deref(), Some("org_1"));
        assert_eq!(token.capabilities, ["chat", "models"]);
        assert!(token.telemetry.enforcement_unavailable);
        assert_eq!(token.telemetry.organizations.len(), 1);
        let policy = &token.telemetry.organizations[0];
        assert_eq!(policy.organization, "org_1");
        assert_eq!(policy.organization_name, "Example Org");
        assert!(policy.unreadable);
        assert!(policy.usage_data.unwrap().active_use_signal);
        assert_eq!(
            policy.telemetry_sync.unwrap().scopes,
            CanopyTelemetryScopes {
                transcripts: true,
                plans: false,
                metadata: true,
                summaries: Some(false),
            }
        );
        assert!(
            policy
                .telemetry_sync
                .unwrap()
                .prohibited_scopes
                .unwrap()
                .plans
        );
        assert_eq!(policy.other_kinds, ["model-policy", "future-policy-kind"]);
        assert!(token.telemetry.turn_signal_prohibited());
        assert!(!format!("{token:?}").contains(token.token.expose()));
    }

    #[tokio::test]
    async fn exchange_rejects_missing_or_empty_required_fields() {
        let original: Value = serde_json::from_str(TOKEN_RESPONSE).unwrap();
        let cases = [
            ("missing token", "token", ""),
            ("empty token", "token", "empty"),
            ("missing key id", "key_id", ""),
            ("empty key id", "key_id", "empty"),
            ("missing account id", "account_id", ""),
            ("empty account id", "account_id", "empty"),
            ("malformed organizations", "organizations", ""),
            ("malformed teams", "teams", ""),
        ];
        for (label, field, mode) in cases {
            let mut value = original.clone();
            match field {
                "token" if mode.is_empty() => {
                    value.as_object_mut().unwrap().remove("token");
                }
                "token" => value["token"] = json!(""),
                "key_id" if mode.is_empty() => {
                    value["userApiKey"].as_object_mut().unwrap().remove("id");
                }
                "key_id" => value["userApiKey"]["id"] = json!(""),
                "account_id" if mode.is_empty() => {
                    value["account"].as_object_mut().unwrap().remove("id");
                }
                "account_id" => value["account"]["id"] = json!(""),
                "organizations" => value["organizations"] = json!([{ "name": "no id" }]),
                "teams" => value["teams"] = json!("not a list"),
                _ => unreachable!(),
            }
            let body = serde_json::to_string(&value).unwrap();
            let (client, _request, task) = stub_client(200, &body, Some("application/json")).await;
            let error = client
                .exchange_code(
                    "synthetic-code",
                    &Pkce::generate(),
                    "http://127.0.0.1:43123/desktop-connect",
                    &test_client_info(),
                    "0123456789abcdef",
                )
                .await
                .unwrap_err();
            assert_eq!(error.error, CanopyError::InvalidResponse, "case: {label}");
            // A usable key comes back for the caller to revoke.
            assert_eq!(
                error.issued_key.as_ref().map(Secret::expose),
                (field != "token").then_some(original["token"].as_str().unwrap()),
                "case: {label}"
            );
            assert!(!format!("{error:?}").contains(original["token"].as_str().unwrap()));
            task.await.unwrap();
        }
    }

    #[tokio::test]
    async fn exchange_uses_exact_json_fields_and_maps_unknown_roles() {
        let mut value: Value = serde_json::from_str(TOKEN_RESPONSE).unwrap();
        value["account"]["role"] = json!("FUTURE_ROLE");
        let object = value.as_object_mut().unwrap();
        object.remove("organizations");
        object.remove("teams");
        object.remove("capabilities");
        let body = serde_json::to_string(&value).unwrap();
        let (client, request, task) = stub_client(200, &body, Some("application/json")).await;
        let pkce = Pkce::generate();
        let client_info = test_client_info();
        let code = "code +/?&";
        let redirect_uri = "http://127.0.0.1:43123/desktop-connect?exact=1";
        let correlation = "0123456789abcdef";
        let response = client
            .exchange_code(code, &pkce, redirect_uri, &client_info, correlation)
            .await
            .unwrap();
        let captured = request.await.unwrap();
        task.await.unwrap();

        assert_eq!(response.account.role, CanopyRole::Unknown);
        assert_eq!(response.organizations, Vec::<CanopyOrganization>::new());
        assert_eq!(response.teams, Vec::<CanopyTeam>::new());
        assert_eq!(response.capabilities, Vec::<String>::new());
        assert_eq!(
            captured.request_line,
            "POST /api/v1/desktop-app/desktop-auth/token HTTP/1.1"
        );
        assert_eq!(captured.headers["content-type"], "application/json");
        assert_eq!(captured.headers["accept"], "application/json");
        let actual: Value = serde_json::from_slice(&captured.body).unwrap();
        assert_eq!(
            actual,
            json!({
                "grantType": "authorization_code",
                "code": code,
                "codeVerifier": pkce.verifier().expose(),
                "redirectUri": redirect_uri,
                "clientName": client_info.name,
                "clientDeviceId": client_info.device_id,
                "clientVersion": client_info.version,
                "clientHostname": client_info.hostname,
                "correlationId": correlation,
            })
        );
    }

    #[tokio::test]
    async fn http_errors_distinguish_rejection_status_and_decode_without_leaking_body() {
        let cases = [
            (
                401,
                r#"{"error":"synthetic rejection body"}"#,
                CanopyError::Unauthorized,
            ),
            (
                401,
                r#"{"error":{"message":"synthetic rejection body"}}"#,
                CanopyError::Unauthorized,
            ),
            (401, "<html>synthetic proxy page</html>", http_error(401)),
            (500, "synthetic server body", http_error(500)),
        ];
        for (status, body, expected) in cases {
            let content_type = if body.starts_with('{') {
                Some("application/json")
            } else {
                Some("text/html")
            };
            let (client, _request, task) = stub_client(status, body, content_type).await;
            let error = client
                .revoke_current_key(&Secret::new("csk_test_revoke_never_logged"))
                .await
                .unwrap_err();
            assert_eq!(error, expected);
            let formatted = format!("{error:?} {error}");
            assert!(!formatted.contains("synthetic"));
            assert!(!formatted.contains("csk_test_revoke_never_logged"));
            assert!(!error.category().contains("synthetic"));
            task.await.unwrap();
        }
    }

    #[tokio::test]
    async fn error_debug_display_and_category_redact_reflections() {
        let bearer = "csk_test_reflected_bearer_123456";
        let body = format!(
            r#"{{"error":"{bearer}","code":"{bearer}","reason":"arbitrary reflected text {bearer}"}}"#
        );
        let (client, _request, task) = stub_client_with_headers(
            500,
            &body,
            Some("application/json"),
            &[("x-request-id", bearer)],
        )
        .await;
        let error = client
            .revoke_current_key(&Secret::new(bearer))
            .await
            .unwrap_err();
        let debug = format!("{error:?}");
        let display = error.to_string();
        let category = error.category();
        for output in [&debug, &display, &category] {
            assert!(!output.contains(bearer), "{output}");
            assert!(!output.contains("arbitrary reflected text"), "{output}");
        }
        assert_eq!(
            error,
            CanopyError::Http {
                status: 500,
                code: None,
                reason: None,
                request_id: None,
                retry_after: None,
            }
        );
        task.await.unwrap();

        let (client, _request, task) = stub_client(
            500,
            r#"{"error":"arbitrary error text"}"#,
            Some("application/json"),
        )
        .await;
        let error = client
            .revoke_current_key(&Secret::new("csk_test_error_redaction"))
            .await
            .unwrap_err();
        let debug = format!("{error:?}");
        let display = error.to_string();
        let category = error.category();
        for output in [&debug, &display, &category] {
            assert!(!output.contains("arbitrary error text"), "{output}");
        }
        task.await.unwrap();

        let body = r#"{"error":"fallback text","code":"arbitrary code text","reason":"arbitrary reason text"}"#;
        let (client, _request, task) = stub_client_with_headers(
            500,
            body,
            Some("application/json"),
            &[("x-request-id", "arbitrary request id")],
        )
        .await;
        let error = client
            .revoke_current_key(&Secret::new("csk_test_field_redaction"))
            .await
            .unwrap_err();
        let debug = format!("{error:?}");
        let display = error.to_string();
        let category = error.category();
        for output in [&debug, &display, &category] {
            for value in [
                "fallback text",
                "arbitrary code text",
                "arbitrary reason text",
                "arbitrary request id",
            ] {
                assert!(!output.contains(value), "{output}");
            }
        }
        task.await.unwrap();
    }

    #[tokio::test]
    async fn post_and_delete_are_never_retried() {
        let (client, requests, task) = counting_stub_client(500).await;
        for invalid_path in [
            "settings",
            " /settings",
            "//evil.example",
            "/\\evil.example",
        ] {
            assert_eq!(
                client
                    .auth_link(&Secret::new("csk_test_invalid_path"), invalid_path)
                    .await
                    .unwrap_err(),
                CanopyError::InvalidResponse
            );
        }
        assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 0);

        let error = client
            .exchange_code(
                "single-use-code",
                &Pkce::generate(),
                "http://127.0.0.1:43123/desktop-connect",
                &test_client_info(),
                "0123456789abcdef",
            )
            .await
            .unwrap_err();
        assert_eq!(error.error.category(), "status_500");
        assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 1);

        let error = client
            .revoke_current_key(&Secret::new("csk_test_single_delete"))
            .await
            .unwrap_err();
        assert_eq!(error.category(), "status_500");

        let error = client
            .post_turn_signal(
                &Secret::new("csk_test_single_turn_signal"),
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            )
            .await
            .unwrap_err();
        assert_eq!(error.category(), "status_500");

        let error = client
            .auth_link(&Secret::new("csk_test_single_auth_link"), "/settings")
            .await
            .unwrap_err();
        assert_eq!(error.category(), "status_500");
        task.await.unwrap();
        assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn turn_signal_is_the_minimal_bearer_json_post() {
        let (client, request, task) = stub_client(202, "", Some("application/json")).await;
        let key = Secret::new("csk_test_turn_signal_only_in_header");
        let turn_key = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

        for invalid in ["a".repeat(63), "g".repeat(64), "A".repeat(64)] {
            assert!(matches!(
                client.post_turn_signal(&key, &invalid).await,
                Err(CanopyError::InvalidResponse)
            ));
        }

        client.post_turn_signal(&key, turn_key).await.unwrap();

        let captured = request.await.unwrap();
        task.await.unwrap();
        assert_eq!(
            captured.request_line,
            "POST /api/v1/product-activity/turns HTTP/1.1"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&captured.body).unwrap(),
            json!({ "turnKey": turn_key })
        );
        assert_eq!(
            captured.headers["authorization"],
            "Bearer csk_test_turn_signal_only_in_header"
        );
        assert_eq!(
            captured.headers["user-agent"],
            format!(
                "fleet/{} ({})",
                env!("CARGO_PKG_VERSION"),
                fleet_core::build_id::UNKNOWN
            )
        );
        assert!(!captured.headers.contains_key("organizationexternalid"));
        assert!(
            captured
                .headers
                .keys()
                .all(|name| !name.starts_with("x-canopy-"))
        );
    }

    #[tokio::test]
    async fn telemetry_ingest_posts_the_exact_body_with_only_the_bearer_auth() {
        let (client, request, task) = stub_client(202, "", Some("application/json")).await;
        let key = Secret::new("csk_test_ingest_bearer_only_in_header");
        let body = Bytes::from_static(br#"{"turns":[{"harness":"claude"}]}"#);

        client
            .post_telemetry_ingest(&key, body.clone())
            .await
            .unwrap();

        let captured = request.await.unwrap();
        task.await.unwrap();
        assert_eq!(
            captured.request_line,
            "POST /api/v1/desktop-app/telemetry/ingest HTTP/1.1"
        );
        assert_eq!(captured.body.as_slice(), body.as_ref());
        assert_eq!(
            captured.headers["authorization"],
            "Bearer csk_test_ingest_bearer_only_in_header"
        );
        assert!(!captured.headers.contains_key("x-canopy-client"));
    }

    #[tokio::test]
    async fn telemetry_ingest_is_not_retried_on_503() {
        let (client, requests, task) = counting_stub_client(503).await;
        let error = client
            .post_telemetry_ingest(
                &Secret::new("csk_test_ingest_single_attempt"),
                Bytes::from_static(br#"{"turns":[]}"#),
            )
            .await
            .unwrap_err();
        assert_eq!(error.category(), "status_503");
        task.await.unwrap();
        assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn telemetry_ingest_surfaces_safe_permanent_rejection_codes() {
        let (client, _request, task) = stub_client(
            422,
            r#"{"error":"private response text","code":"telemetry_permanent_write_error"}"#,
            Some("application/json"),
        )
        .await;
        let error = client
            .post_telemetry_ingest(
                &Secret::new("csk_test_ingest_permanent_error"),
                Bytes::from_static(br#"{"turns":[]}"#),
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            CanopyError::Http {
                status: 422,
                code: Some(code),
                ..
            } if code == "telemetry_permanent_write_error"
        ));
        task.await.unwrap();

        let bearer = "csk_test_ingest_reflected_bearer";
        let body = format!(r#"{{"code":"{bearer}"}}"#);
        let (client, _request, task) = stub_client(422, &body, Some("application/json")).await;
        let error = client
            .post_telemetry_ingest(&Secret::new(bearer), Bytes::from_static(br#"{"turns":[]}"#))
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            CanopyError::Http {
                status: 422,
                code: None,
                ..
            }
        ));
        assert!(!format!("{error:?} {error}").contains(bearer));
        task.await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires explicit opt-in Canopy test credentials"]
    async fn live_account_and_entitlements_are_read_only() {
        if std::env::var("FLEET_LIVE_TESTS").as_deref() != Ok("1") {
            return;
        }
        let (Ok(origin), Ok(key_ref)) = (
            std::env::var("FLEET_CANOPY_LIVE_ORIGIN"),
            std::env::var("FLEET_CANOPY_LIVE_KEY_REF"),
        ) else {
            return;
        };
        let Some(name) = key_ref.strip_prefix("env:") else {
            return;
        };
        let Ok(key) = std::env::var(name) else {
            return;
        };
        let client = Client::new(Origin::parse(&origin).unwrap());
        let key = Secret::new(key);
        // Read-only: both calls must succeed against the live origin.
        client.account(&key).await.unwrap();
        client.entitlements(&key).await.unwrap();
    }

    #[tokio::test]
    async fn revoke_sends_sensitive_bearer_and_accepts_any_success_status() {
        let (client, request, task) = stub_client(204, "", None).await;
        client
            .revoke_current_key(&Secret::new("csk_test_revoke_only_in_header"))
            .await
            .unwrap();
        let captured = request.await.unwrap();
        task.await.unwrap();

        assert_eq!(
            captured.request_line,
            "DELETE /api/v1/desktop-app/desktop-auth/current-key HTTP/1.1"
        );
        assert_eq!(
            captured.headers["authorization"],
            "Bearer csk_test_revoke_only_in_header"
        );
        assert_eq!(
            captured.headers["user-agent"],
            format!(
                "fleet/{} ({})",
                env!("CARGO_PKG_VERSION"),
                fleet_core::build_id::UNKNOWN
            )
        );
    }

    #[tokio::test]
    async fn unreadable_success_body_is_decode() {
        let (client, _request, task) = stub_client(200, "not json", Some("application/json")).await;
        assert!(matches!(
            client
                .exchange_code(
                    "synthetic-code",
                    &Pkce::generate(),
                    "http://127.0.0.1:43123/desktop-connect",
                    &test_client_info(),
                    "0123456789abcdef",
                )
                .await,
            Err(ExchangeError {
                error: CanopyError::InvalidResponse,
                issued_key: None,
                ..
            })
        ));
        task.await.unwrap();
    }

    fn test_client_info() -> ClientInfo<'static> {
        ClientInfo {
            name: "Fleet",
            device_id: "device_1",
            version: "1.0.0-test",
            hostname: "test-host",
        }
    }

    fn http_error(status: u16) -> CanopyError {
        CanopyError::Http {
            status,
            code: None,
            reason: None,
            request_id: None,
            retry_after: None,
        }
    }

    fn callback_port(redirect_uri: &str) -> u16 {
        redirect_uri
            .rsplit_once(':')
            .and_then(|(_, port_and_path)| port_and_path.split('/').next())
            .and_then(|port| port.parse().ok())
            .unwrap()
    }

    struct CapturedRequest {
        request_line: String,
        headers: HashMap<String, String>,
        body: Vec<u8>,
    }

    async fn stub_client(
        status: u16,
        body: &str,
        content_type: Option<&str>,
    ) -> (
        Client,
        oneshot::Receiver<CapturedRequest>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let origin = Origin::parse(&format!("http://{address}")).unwrap();
        let (sender, receiver) = oneshot::channel();
        let response_body = body.as_bytes().to_vec();
        let response = canned_response(status, content_type, &response_body, &[]);
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let captured = read_captured_request(&mut stream).await;
            let _ = sender.send(captured);
            stream.write_all(&response).await.unwrap();
        });
        (Client::new(origin), receiver, task)
    }

    async fn stub_client_with_headers(
        status: u16,
        body: &str,
        content_type: Option<&str>,
        headers: &[(&str, &str)],
    ) -> (
        Client,
        oneshot::Receiver<CapturedRequest>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let origin = Origin::parse(&format!("http://{address}")).unwrap();
        let (sender, receiver) = oneshot::channel();
        let response_body = body.as_bytes().to_vec();
        let response = canned_response(status, content_type, &response_body, headers);
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let captured = read_captured_request(&mut stream).await;
            let _ = sender.send(captured);
            stream.write_all(&response).await.unwrap();
        });
        (Client::new(origin), receiver, task)
    }

    async fn counting_stub_client(
        status: u16,
    ) -> (
        Client,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let origin = Origin::parse(&format!("http://{address}")).unwrap();
        let requests = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let task_requests = std::sync::Arc::clone(&requests);
        let task = tokio::spawn(async move {
            loop {
                let Ok(Ok((mut stream, _))) = tokio::time::timeout(
                    std::time::Duration::from_millis(2_100),
                    listener.accept(),
                )
                .await
                else {
                    return;
                };
                let _ = read_captured_request(&mut stream).await;
                task_requests.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let response = canned_response(status, Some("application/json"), b"{}", &[]);
                if stream.write_all(&response).await.is_err() {
                    return;
                }
            }
        });
        (Client::new(origin), requests, task)
    }

    fn canned_response(
        status: u16,
        content_type: Option<&str>,
        body: &[u8],
        headers: &[(&str, &str)],
    ) -> Vec<u8> {
        let status_text = match status {
            200 => "OK",
            201 => "Created",
            204 => "No Content",
            401 => "Unauthorized",
            500 => "Internal Server Error",
            _ => "Stub Response",
        };
        let mut response = format!(
            "HTTP/1.1 {status} {status_text}\r\nContent-Length: {}\r\nConnection: close\r\n",
            body.len()
        );
        if let Some(content_type) = content_type {
            let _ = write!(response, "Content-Type: {content_type}\r\n");
        }
        for (name, value) in headers {
            let _ = write!(response, "{name}: {value}\r\n");
        }
        response.push_str("\r\n");
        let mut bytes = response.into_bytes();
        bytes.extend_from_slice(body);
        bytes
    }

    async fn read_captured_request(stream: &mut TcpStream) -> CapturedRequest {
        let mut bytes = Vec::new();
        let (header_end, content_length) = loop {
            let mut chunk = [0_u8; 4096];
            let count = stream.read(&mut chunk).await.unwrap();
            assert_ne!(count, 0, "stub request ended before complete headers");
            bytes.extend_from_slice(&chunk[..count]);
            if let Some(end) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
                let headers = std::str::from_utf8(&bytes[..end]).unwrap();
                let content_length = headers
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                    .and_then(|(_, value)| value.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                if bytes.len() >= end + 4 + content_length {
                    break (end, content_length);
                }
            }
        };
        let headers_text = std::str::from_utf8(&bytes[..header_end]).unwrap();
        let mut lines = headers_text.lines();
        let request_line = lines.next().unwrap().to_owned();
        let headers = lines
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_owned()))
            .collect();
        CapturedRequest {
            request_line,
            headers,
            body: bytes[header_end + 4..header_end + 4 + content_length].to_vec(),
        }
    }
}
