//! Route registry types: [`RouteSpec`] (what the daemon registers),
//! [`RouteHandle`] (RAII ownership of a live route), and the internal per-route
//! state shared with the request path.

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

use fleet_core::SessionId;
use fleet_core::endpoint::EndpointApi;
use fleet_harness::endpoint::{ResolvedAuth, ResolvedEndpoint, Secret, affinity_headers};
use http::header::{HeaderName, HeaderValue};
use http::uri::{Authority, Scheme};
use http::{Method, Uri};
use memchr::memmem::Finder;
use parking_lot::Mutex;

use crate::credential::CredentialSource;
use crate::error::{GatewayError, Result};
use crate::path::PathPolicy;
use crate::retry::{
    CLAUDE_ALLOWED_QUERIES, CLAUDE_FORWARD_HEADERS, CODEX_FORWARD_HEADERS, RetryPolicy,
    header_names,
};
use crate::state::Shared;
use crate::stats::{AttributionStat, RouteStats, Stats};

/// Callback invoked when upstream answers 401/403: `(status, generation)` of
/// the credential that was rejected. Runs on the request path; keep it cheap
/// (send on a channel, flip a flag).
pub type CredentialRejectedFn = Arc<dyn Fn(u16, u64) + Send + Sync>;

/// The timing of the request that produced an upstream response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestTiming {
    /// For Gemini generation, route admission before buffering. Otherwise `sent_at`.
    pub admitted_at: Instant,
    /// Before the first upstream attempt, after any buffering.
    pub sent_at: Instant,
}

/// Callback invoked for **every** upstream response (retried attempts
/// included, as Canopy's `onUpstreamResponse`): `(status, request method,
/// path the harness asked for, upstream response headers, optional small
/// Gemini 429 body, request timing)`. Retries keep both original timestamps.
/// Runs on the request path; keep it cheap. Return a future only when an observation needs
/// bounded-channel backpressure; it is awaited before the response is returned
/// or retried.
pub type ResponseObserverFn = Arc<
    dyn Fn(
            u16,
            &Method,
            &str,
            &http::HeaderMap,
            Option<&[u8]>,
            RequestTiming,
        ) -> Option<futures::future::BoxFuture<'static, ()>>
        + Send
        + Sync,
>;

/// Request headers harnesses use to identify their own session; pooling
/// proxies key affinity on them, so a route that sets `X-Session-ID` usually
/// strips these to keep one consistent key.
pub const HARNESS_SESSION_HEADERS: [&str; 6] = [
    "x-claude-code-session-id",
    "x-claude-code-agent-id",
    "x-session-id",
    "x-parent-session-id",
    "session-id",
    "thread-id",
];

/// Everything the gateway needs to broker one session's model traffic.
pub struct RouteSpec {
    /// Owning session (logs, affinity header value).
    pub session: SessionId,
    /// Parent session for delegated children (`X-Parent-Session-ID`).
    pub parent: Option<SessionId>,
    /// Upstream base URL (`http` or `https`, optional path prefix, no query or
    /// userinfo). A harness request to `<route>/<rest>` goes to
    /// `<upstream_base>/<rest>`.
    pub upstream_base: String,
    /// Wire API (selects the default allow-list).
    pub api: EndpointApi,
    /// Real credential, re-resolved on every request.
    pub credential: Arc<dyn CredentialSource>,
    /// Headers set on every upstream request (override harness-sent values).
    pub static_headers: Vec<(HeaderName, HeaderValue)>,
    /// Add `X-Session-ID` / `X-Parent-Session-ID`.
    pub add_affinity_headers: bool,
    /// Harness request headers removed before forwarding.
    pub strip_request_headers: Vec<HeaderName>,
    /// Reachable upstream paths.
    pub allowed_paths: PathPolicy,
    /// Upstream response headers whose last value and count are recorded in
    /// the route stats (e.g. `X-CPA-TRACE-ID`).
    pub attribution_headers: Vec<HeaderName>,
    /// Called on upstream 401/403.
    pub on_credential_rejected: Option<CredentialRejectedFn>,
    /// Called for every upstream response.
    pub on_response: Option<ResponseObserverFn>,
    pub extra_secrets: Option<Vec<Secret>>,
    /// Query strings the route accepts (exact match of the whole query; a
    /// request without a query is always fine). `None` = any query.
    pub allowed_queries: Option<Vec<String>>,
    /// Allow-list of harness request headers forwarded upstream (in addition
    /// to `content-type` and `content-length`). `None` = every header that is
    /// not hop-by-hop or credential/session related.
    pub forward_headers: Option<Vec<HeaderName>>,
    /// Remove `cache_control` from the JSON request body (upstreams that
    /// cannot pass prompt caching).
    pub strip_cache_control: bool,
    /// Replay the request before the upstream starts answering. Needs the
    /// request body in memory (bounded by the policy). `None` = stream the
    /// request through, one attempt.
    pub retry: Option<RetryPolicy>,
    /// Whether this route uses the streamable-HTTP MCP profile.
    mcp_profile: bool,
    /// Message returned to the harness when an MCP route needs sign-in.
    pub mcp_auth_required_message: String,
}

impl RouteSpec {
    /// A spec with the API's default allow-list and affinity headers on.
    #[must_use]
    pub fn new(
        session: SessionId,
        api: EndpointApi,
        upstream_base: impl Into<String>,
        credential: Arc<dyn CredentialSource>,
    ) -> Self {
        Self {
            session,
            parent: None,
            upstream_base: upstream_base.into(),
            api,
            credential,
            static_headers: Vec::new(),
            add_affinity_headers: true,
            strip_request_headers: Vec::new(),
            allowed_paths: PathPolicy::for_api(api),
            attribution_headers: Vec::new(),
            on_credential_rejected: None,
            on_response: None,
            extra_secrets: None,
            allowed_queries: (api == EndpointApi::Gemini).then(|| vec!["alt=sse".to_owned()]),
            forward_headers: None,
            strip_cache_control: false,
            retry: None,
            mcp_profile: false,
            mcp_auth_required_message: String::new(),
        }
    }

    /// Configures this route for one exact streamable-HTTP MCP endpoint.
    ///
    /// Only the route root is reachable; request headers use the MCP
    /// allow-list, affinity headers are disabled, and auth failures use the
    /// fleet response shape. Set [`mcp_auth_required_message`](Self::mcp_auth_required_message)
    /// to the sign-in instructions for this server.
    #[must_use]
    pub fn mcp_profile(mut self) -> Self {
        self.mcp_profile = true;
        self.add_affinity_headers = false;
        self.allowed_paths = PathPolicy::only(["/"]);
        self.forward_headers = Some(header_names(&[
            "accept",
            "content-type",
            "mcp-session-id",
            "mcp-protocol-version",
            "last-event-id",
        ]));
        "sign in to this MCP server in fleet".clone_into(&mut self.mcp_auth_required_message);
        self
    }

    /// Canopy's brokered-route profile for the spec's API: an allow-list of
    /// forwarded request headers (Claude: `anthropic-*`, `user-agent`,
    /// `x-stainless-*`; Codex: only its responses-lite marker — the harness's
    /// own session headers stay behind), accepted queries (Claude:
    /// `beta=true`; Codex: none; Gemini: `alt=sse`), and the pre-response retry policy.
    #[must_use]
    pub fn broker_profile(mut self) -> Self {
        match self.api {
            EndpointApi::Anthropic => {
                self.forward_headers = Some(header_names(&CLAUDE_FORWARD_HEADERS));
                self.allowed_queries = Some(
                    CLAUDE_ALLOWED_QUERIES
                        .iter()
                        .map(|q| (*q).to_owned())
                        .collect(),
                );
            }
            EndpointApi::OpenAiResponses | EndpointApi::OpenAiChat => {
                self.forward_headers = Some(header_names(&CODEX_FORWARD_HEADERS));
                self.allowed_queries = Some(Vec::new());
            }
            EndpointApi::Gemini => {
                self.forward_headers = Some(header_names(&[
                    "accept",
                    "content-type",
                    "content-encoding",
                    "user-agent",
                    "x-goog-api-client",
                ]));
            }
            EndpointApi::Unknown => {}
        }
        self.retry = Some(RetryPolicy::default());
        self
    }

    /// Strips [`HARNESS_SESSION_HEADERS`] from forwarded requests.
    #[must_use]
    pub fn strip_harness_session_headers(mut self) -> Self {
        self.strip_request_headers.extend(
            HARNESS_SESSION_HEADERS
                .iter()
                .map(|h| HeaderName::from_static(h)),
        );
        self
    }
}

impl fmt::Debug for RouteSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names = |hs: &[(HeaderName, HeaderValue)]| -> Vec<String> {
            hs.iter().map(|(n, _)| n.to_string()).collect()
        };
        f.debug_struct("RouteSpec")
            .field("session", &self.session)
            .field("parent", &self.parent)
            .field(
                "upstream_base",
                &if self.extra_secrets.is_some() {
                    "<redacted>"
                } else {
                    &self.upstream_base
                },
            )
            .field("api", &self.api)
            .field("static_header_names", &names(&self.static_headers))
            .field("add_affinity_headers", &self.add_affinity_headers)
            .field("strip_request_headers", &self.strip_request_headers)
            .field("allowed_paths", &self.allowed_paths)
            .field("attribution_headers", &self.attribution_headers)
            .field("allowed_queries", &self.allowed_queries)
            .field("forward_headers", &self.forward_headers)
            .field("strip_cache_control", &self.strip_cache_control)
            .field("retry", &self.retry)
            .field("mcp_profile", &self.mcp_profile)
            .finish_non_exhaustive()
    }
}

/// A parsed, validated upstream base URL.
pub(crate) struct Upstream {
    pub(crate) scheme: Scheme,
    /// The configured authority (the request URI and the connection pool's
    /// key); the client's connector connects `localhost` to `127.0.0.1`
    /// without a lookup (`loopback::PinnedHttp`, plain http only).
    pub(crate) authority: Authority,
    /// A credential may go here: https, or plain http to a loopback address.
    pub(crate) credential_safe: bool,
    pub(crate) host_header: HeaderValue,
    /// Path prefix without trailing slash (`""` for none).
    pub(crate) base_path: String,
}

/// Whether `url` can be the upstream of an MCP route (the exact check route
/// registration runs), so a caller can refuse it before relying on a route.
/// Plain `http` to a non-loopback host is left to the gateway's own setting.
///
/// # Errors
///
/// [`GatewayError::InvalidUpstream`] naming what the route cannot carry.
pub fn validate_mcp_upstream(url: &str) -> Result<()> {
    Upstream::parse(url, true, true).map(|_| ())
}

impl Upstream {
    fn parse(base: &str, allow_insecure: bool, mcp_profile: bool) -> Result<Self> {
        let uri = Uri::from_str(base)
            .map_err(|_| GatewayError::InvalidUpstream("not a valid absolute URL"))?;
        let scheme = uri
            .scheme()
            .filter(|s| **s == Scheme::HTTP || **s == Scheme::HTTPS)
            .cloned()
            .ok_or(GatewayError::InvalidUpstream(
                "scheme must be http or https",
            ))?;
        let authority = uri
            .authority()
            .cloned()
            .ok_or(GatewayError::InvalidUpstream("missing host"))?;
        if authority.as_str().contains('@') {
            return Err(GatewayError::InvalidUpstream(
                "credentials in the URL are not allowed",
            ));
        }
        if uri.query().is_some() || base.contains('#') {
            return Err(GatewayError::InvalidUpstream(
                "query and fragment are not allowed",
            ));
        }
        crate::loopback::explicit_port(authority.as_str())
            .map_err(|_| GatewayError::InvalidUpstream("invalid port"))?;
        let host_header = HeaderValue::from_str(authority.as_str())
            .map_err(|_| GatewayError::InvalidUpstream("invalid host"))?;
        let base_path = if mcp_profile {
            uri.path().to_owned()
        } else {
            uri.path().trim_end_matches('/').to_owned()
        };
        crate::path::validate_rest(&base_path)
            .map_err(|_| GatewayError::InvalidUpstream("path prefix is not normalized"))?;
        let plain = scheme == Scheme::HTTP;
        let loopback = plain
            .then(|| crate::loopback::loopback_address(authority.host()))
            .flatten();
        if plain && loopback.is_none() && !allow_insecure {
            return Err(GatewayError::InsecureUpstream);
        }
        Ok(Self {
            scheme,
            authority,
            credential_safe: !plain || loopback.is_some(),
            host_header,
            base_path,
        })
    }
}

/// One attribution header's rolling state.
pub(crate) struct AttrSlot {
    pub(crate) name: HeaderName,
    count: AtomicU64,
    last: Mutex<Option<String>>,
}

impl AttrSlot {
    /// Values are upstream-controlled; cap what we retain.
    const MAX_LEN: usize = 256;

    pub(crate) fn record(&self, value: &HeaderValue) {
        self.count.fetch_add(1, Relaxed);
        let Ok(text) = value.to_str() else { return };
        let text = &text[..text.len().min(Self::MAX_LEN)];
        let mut last = self.last.lock();
        if last.as_deref() != Some(text) {
            *last = Some(text.to_owned());
        }
    }
}

/// Live route state, shared by the registry, the handle, and in-flight
/// requests.
pub(crate) struct RouteInner {
    pub(crate) session: SessionId,
    pub(crate) api: EndpointApi,
    pub(crate) upstream: Upstream,
    pub(crate) credential: Arc<dyn CredentialSource>,
    pub(crate) fixed_headers: Vec<(HeaderName, HeaderValue)>,
    /// The spec set static headers (they may hold a credential).
    pub(crate) static_headers: bool,
    pub(crate) strip: Vec<HeaderName>,
    pub(crate) policy: PathPolicy,
    pub(crate) attribution: Vec<AttrSlot>,
    pub(crate) on_rejected: Option<CredentialRejectedFn>,
    pub(crate) on_response: Option<ResponseObserverFn>,
    pub(crate) extra_secrets: Vec<Finder<'static>>,
    pub(crate) allowed_queries: Option<Vec<String>>,
    pub(crate) forward_only: Option<Vec<HeaderName>>,
    pub(crate) strip_cache_control: bool,
    pub(crate) retry: Option<RetryPolicy>,
    pub(crate) mcp_profile: bool,
    pub(crate) mcp_auth_required_message: String,
    pub(crate) stats: Arc<Stats>,
    pub(crate) credential_rejections: AtomicU64,
}

fn sensitive(value: &str, name: &str) -> Result<HeaderValue> {
    let mut v = HeaderValue::from_str(value).map_err(|_| GatewayError::InvalidHeader {
        name: name.to_owned(),
    })?;
    v.set_sensitive(true);
    Ok(v)
}

fn set_fixed(headers: &mut Vec<(HeaderName, HeaderValue)>, name: HeaderName, value: HeaderValue) {
    match headers.iter_mut().find(|(n, _)| *n == name) {
        Some(slot) => slot.1 = value,
        None => headers.push((name, value)),
    }
}

impl RouteInner {
    pub(crate) fn build(spec: RouteSpec, allow_insecure_upstream: bool) -> Result<Self> {
        let upstream = Upstream::parse(
            &spec.upstream_base,
            allow_insecure_upstream,
            spec.mcp_profile,
        )?;
        let static_headers = !spec.static_headers.is_empty();
        let mut fixed_headers = Vec::new();
        if spec.add_affinity_headers {
            for (name, value) in affinity_headers(spec.session, spec.parent) {
                let header = HeaderName::from_bytes(name.as_bytes()).map_err(|_| {
                    GatewayError::InvalidHeader {
                        name: name.to_owned(),
                    }
                })?;
                set_fixed(&mut fixed_headers, header, sensitive(&value, name)?);
            }
        }
        for (name, mut value) in spec.static_headers {
            value.set_sensitive(true);
            set_fixed(&mut fixed_headers, name, value);
        }
        let attribution = spec
            .attribution_headers
            .into_iter()
            .map(|name| AttrSlot {
                name,
                count: AtomicU64::new(0),
                last: Mutex::new(None),
            })
            .collect();
        Ok(Self {
            session: spec.session,
            api: spec.api,
            upstream,
            credential: spec.credential,
            fixed_headers,
            static_headers,
            strip: spec.strip_request_headers,
            policy: spec.allowed_paths,
            attribution,
            on_rejected: spec.on_credential_rejected,
            on_response: spec.on_response,
            extra_secrets: spec
                .extra_secrets
                .into_iter()
                .flatten()
                .filter(|value| !value.expose().is_empty())
                .map(|value| Finder::new(value.expose()).into_owned())
                .collect(),
            allowed_queries: spec.allowed_queries,
            forward_only: spec.forward_headers,
            strip_cache_control: spec.strip_cache_control,
            retry: spec.retry,
            mcp_profile: spec.mcp_profile,
            mcp_auth_required_message: spec.mcp_auth_required_message,
            stats: Arc::new(Stats::default()),
            credential_rejections: AtomicU64::new(0),
        })
    }

    fn snapshot(&self) -> RouteStats {
        RouteStats {
            totals: self.stats.snapshot(),
            credential_rejections: self.credential_rejections.load(Relaxed),
            attribution: self
                .attribution
                .iter()
                .map(|slot| AttributionStat {
                    header: slot.name.to_string(),
                    last_value: slot.last.lock().clone(),
                    count: slot.count.load(Relaxed),
                })
                .collect(),
        }
    }
}

/// Owns a live route: dropping it (or calling [`unregister`](Self::unregister))
/// removes the route. Requests already in flight finish normally; new
/// requests get 404.
pub struct RouteHandle {
    pub(crate) inner: Arc<RouteInner>,
    pub(crate) shared: Arc<Shared>,
    token: Box<str>,
    base_url: String,
}

impl RouteHandle {
    pub(crate) fn new(
        inner: Arc<RouteInner>,
        shared: Arc<Shared>,
        token: Box<str>,
        base_url: String,
    ) -> Self {
        Self {
            inner,
            shared,
            token,
            base_url,
        }
    }

    /// Base URL for the harness: `http://127.0.0.1:<port>/r/<token>`. Contains
    /// the route token; treat it like a credential.
    #[must_use]
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// The route token. The harness must present it both in the URL path and as
    /// its credential (`Authorization: Bearer` or `x-api-key`); the gateway
    /// verifies it and never forwards it.
    #[must_use]
    pub fn token(&self) -> &str {
        &self.token
    }

    /// The owning session.
    #[must_use]
    pub fn session(&self) -> SessionId {
        self.inner.session
    }

    /// Statistics for this route.
    #[must_use]
    pub fn stats(&self) -> RouteStats {
        self.inner.snapshot()
    }

    /// Removes the route now (same as dropping the handle).
    pub fn unregister(self) {
        drop(self);
    }

    /// Rewrites `base` so a harness talks to this route: base URL = the route
    /// URL, auth = the route token as a bearer (Claude Code's
    /// `ANTHROPIC_AUTH_TOKEN` and Codex's `env_key` both send it as
    /// `Authorization: Bearer`), headers emptied (the gateway adds them).
    /// Bearer is used for Anthropic too, matching Canopy: an
    /// `ANTHROPIC_API_KEY` would trigger Claude Code's custom-key approval
    /// prompt.
    #[must_use]
    pub fn resolved_endpoint(&self, base: &ResolvedEndpoint) -> ResolvedEndpoint {
        ResolvedEndpoint {
            name: base.name.clone(),
            api: base.api,
            base_url: self.base_url.clone(),
            auth: ResolvedAuth::Bearer(Secret::new(&*self.token)),
            headers: std::collections::BTreeMap::new(),
            compat: base.compat.clone(),
            model_override: base.model_override.clone(),
        }
    }
}

impl Drop for RouteHandle {
    fn drop(&mut self) {
        self.shared.routes.remove(&*self.token);
        tracing::debug!(session = %self.inner.session, "gateway.route.unregistered");
    }
}

impl fmt::Debug for RouteHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RouteHandle")
            .field("session", &self.inner.session)
            .field("token", &"<redacted>")
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `(connect authority, Host header, credential safe)` of an upstream.
    fn parsed(url: &str, allow_insecure: bool) -> Option<(String, String, bool)> {
        Upstream::parse(url, allow_insecure, false).ok().map(|u| {
            (
                u.authority.to_string(),
                u.host_header.to_str().unwrap_or_default().to_owned(),
                u.credential_safe,
            )
        })
    }

    #[test]
    fn plain_http_needs_a_loopback_host_and_keeps_its_uri() {
        let row = |a: &str, h: &str, safe| Some((a.to_owned(), h.to_owned(), safe));
        // The configured authority is the URI and the pool key; the connector
        // pins `localhost` for plain http (`loopback::PinnedHttp`).
        assert_eq!(
            parsed("http://localhost:8317", false),
            row("localhost:8317", "localhost:8317", true)
        );
        assert_eq!(
            parsed("http://LOCALHOST/p", false),
            row("LOCALHOST", "LOCALHOST", true)
        );
        assert_eq!(
            parsed("http://[::1]:9", false),
            row("[::1]:9", "[::1]:9", true)
        );
        assert_eq!(
            parsed("https://localhost:8443", false),
            row("localhost:8443", "localhost:8443", true),
            "TLS checks the name"
        );
        assert_eq!(parsed("http://[localhost]:9", false), None);
        assert_eq!(
            parsed("http://localhost:65536", false),
            None,
            "invalid port"
        );
        assert_eq!(
            parsed("http://localhost:65536[::1]", false),
            None,
            "a bracket out of place"
        );
        assert_eq!(
            parsed("https://api.example.com:99999", false),
            None,
            "invalid port"
        );
        assert_eq!(parsed("http://localhost.example:9", false), None);
        // The opt-in admits the host, never a credential to it.
        assert_eq!(
            parsed("http://upstream.example.invalid:9", true),
            row(
                "upstream.example.invalid:9",
                "upstream.example.invalid:9",
                false
            )
        );
    }
}
