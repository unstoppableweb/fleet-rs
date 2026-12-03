//! Streamable HTTP transport: loopback-only, bearer-authenticated.
//!
//! Every request passes [`guard`] before rmcp sees it:
//!
//! 1. `Host` must name a loopback host (defeats DNS rebinding: a page on
//!    `evil.example` rebinding to 127.0.0.1 still sends `Host: evil.example`);
//! 2. a present `Origin` must be a loopback `http(s)` origin (a browser tab
//!    on another site is refused outright);
//! 3. `Authorization: Bearer <token>` must match, compared in constant time.
//!
//! Refusals are `403` (host/origin) and `401` (token), with no MCP
//! processing and no detail about which part of the token was wrong.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::backend::Backend;
use crate::error::{Error, Result};
use crate::options::McpOptions;
use crate::server::FleetMcp;

/// Shortest accepted bearer token, in bytes.
pub const MIN_TOKEN_LEN: usize = 16;

/// Largest request body, in bytes: twice the longest prompt any
/// configuration accepts, so a tool call carrying the largest allowed prompt
/// (JSON-escaped, in its JSON-RPC envelope) gets through and an over-long
/// one meets the tool's own limit error, not a 413. Both HTTP transports (this
/// endpoint and the per-session route) use it.
pub(crate) const MAX_BODY: usize = 2 * fleet_core::limits::MAX_PROMPT_BYTES as usize;

/// The shared secret clients present as `Authorization: Bearer <token>`.
///
/// Never printed: `Debug` is redacted.
#[derive(Clone)]
pub struct BearerToken {
    digest: [u8; 32],
}

impl std::fmt::Debug for BearerToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BearerToken(<redacted>)")
    }
}

fn digest(text: &str) -> [u8; 32] {
    Sha256::digest(text.as_bytes()).into()
}

impl BearerToken {
    /// Accepts printable ASCII without whitespace, at least
    /// [`MIN_TOKEN_LEN`] bytes long.
    pub fn new(token: impl AsRef<str>) -> Result<Self> {
        let token = token.as_ref();
        if token.len() < MIN_TOKEN_LEN {
            return Err(Error::BadToken("must be at least 16 bytes"));
        }
        if !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(Error::BadToken(
                "must be printable ASCII without whitespace",
            ));
        }
        Ok(Self {
            digest: digest(token),
        })
    }

    /// Whether `presented` is the token. Both sides are hashed first, so the
    /// comparison takes the same time whatever the input's length or prefix.
    #[must_use]
    pub fn matches(&self, presented: &str) -> bool {
        let theirs = digest(presented);
        theirs
            .iter()
            .zip(&self.digest)
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0
    }
}

/// Options of the HTTP server.
#[derive(Debug, Clone)]
pub struct HttpOptions {
    /// Daemon connection and result bounds.
    pub mcp: McpOptions,
    /// The bearer token clients must present.
    pub token: BearerToken,
    /// URL path of the MCP endpoint.
    pub path: String,
    /// Stops the server (and every MCP session) when cancelled.
    pub shutdown: CancellationToken,
}

impl HttpOptions {
    /// Options serving at `/mcp`.
    #[must_use]
    pub fn new(mcp: McpOptions, token: BearerToken) -> Self {
        Self {
            mcp,
            token,
            path: "/mcp".to_owned(),
            shutdown: CancellationToken::new(),
        }
    }

    /// Serves at `path` instead of `/mcp`.
    #[must_use]
    pub fn path(mut self, path: impl Into<String>) -> Self {
        self.path = path.into();
        self
    }

    /// Uses `shutdown` to stop the server.
    #[must_use]
    pub fn shutdown(mut self, shutdown: CancellationToken) -> Self {
        self.shutdown = shutdown;
        self
    }
}

struct Guard {
    token: BearerToken,
}

/// The HTTP MCP endpoint as an axum router.
///
/// The caller owns the listener and **must bind it to a loopback address**
/// (`serve_http` does); the router itself enforces the bearer token and the
/// `Host`/`Origin` checks on every request, including unknown paths.
pub fn http_router(options: HttpOptions) -> Router {
    let HttpOptions {
        mcp,
        token,
        path,
        shutdown,
    } = options;
    let backend = Arc::new(Backend::new(mcp));
    let config = StreamableHttpServerConfig::default()
        .with_allowed_hosts(["localhost", "127.0.0.1", "::1"])
        .with_allowed_origins([
            "http://localhost:*",
            "http://127.0.0.1:*",
            "http://[::1]:*",
            "https://localhost:*",
            "https://127.0.0.1:*",
            "https://[::1]:*",
        ])
        .with_max_request_body_bytes(MAX_BODY)
        .with_cancellation_token(shutdown.child_token());
    let service = StreamableHttpService::new(
        move || Ok(FleetMcp::from_backend(Arc::clone(&backend))),
        Arc::new(LocalSessionManager::default()),
        config,
    );
    Router::new()
        .nest_service(&path, service)
        .layer(middleware::from_fn_with_state(
            Arc::new(Guard { token }),
            guard,
        ))
}

async fn guard(State(guard): State<Arc<Guard>>, request: Request, next: Next) -> Response {
    if let Some(refusal) = refuse_non_loopback(request.headers()) {
        return refusal;
    }
    let presented = bearer(request.headers()).unwrap_or_default();
    // Always compare (even an empty token) so timing does not reveal absence.
    if !guard.token.matches(presented) || presented.is_empty() {
        return unauthorized();
    }
    next.run(request).await
}

/// The `403` for a request whose `Host` or `Origin` is not loopback.
pub(crate) fn refuse_non_loopback(headers: &HeaderMap) -> Option<Response> {
    if !host_is_loopback(headers) {
        return Some(refuse(
            StatusCode::FORBIDDEN,
            "forbidden: Host must be a loopback address",
        ));
    }
    if !origin_is_loopback(headers) {
        return Some(refuse(
            StatusCode::FORBIDDEN,
            "forbidden: Origin is not allowed",
        ));
    }
    None
}

/// The `401` for a missing or wrong bearer token (no detail about why).
pub(crate) fn unauthorized() -> Response {
    let mut response = refuse(StatusCode::UNAUTHORIZED, "unauthorized");
    response.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        header::HeaderValue::from_static("Bearer realm=\"fleet\""),
    );
    response
}

fn refuse(status: StatusCode, message: &'static str) -> Response {
    (status, message).into_response()
}

pub(crate) fn bearer(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    scheme.eq_ignore_ascii_case("bearer").then(|| token.trim())
}

/// Splits `host[:port]` / `[v6][:port]` into the bare host.
fn bare_host(authority: &str) -> Option<&str> {
    if let Some(rest) = authority.strip_prefix('[') {
        let (host, tail) = rest.split_once(']')?;
        let ok = tail.is_empty()
            || tail
                .strip_prefix(':')
                .is_some_and(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()));
        return ok.then_some(host);
    }
    match authority.rsplit_once(':') {
        None => Some(authority),
        Some((host, port)) if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) => {
            Some(host)
        }
        Some(_) => None,
    }
}

fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

fn host_is_loopback(headers: &HeaderMap) -> bool {
    headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .and_then(bare_host)
        .is_some_and(is_loopback_host)
}

fn origin_is_loopback(headers: &HeaderMap) -> bool {
    let Some(origin) = headers.get(header::ORIGIN) else {
        return true;
    };
    origin
        .to_str()
        .ok()
        .and_then(|o| {
            o.strip_prefix("http://")
                .or_else(|| o.strip_prefix("https://"))
        })
        .and_then(bare_host)
        .is_some_and(is_loopback_host)
}

/// A bound, not yet running, HTTP MCP server.
#[derive(Debug)]
pub struct HttpServer {
    pub(crate) listener: TcpListener,
    pub(crate) router: Router,
    pub(crate) shutdown: CancellationToken,
}

impl HttpServer {
    /// The address actually bound (useful with port 0).
    pub fn local_addr(&self) -> Result<SocketAddr> {
        self.listener.local_addr().map_err(|source| Error::Io {
            context: "reading the bound address",
            source,
        })
    }

    /// Cancel this token to stop [`HttpServer::serve`].
    #[must_use]
    pub fn shutdown_token(&self) -> CancellationToken {
        self.shutdown.clone()
    }

    /// Serves until the shutdown token is cancelled.
    pub async fn serve(self) -> Result<()> {
        let Self {
            listener,
            router,
            shutdown,
        } = self;
        axum::serve(listener, router)
            .with_graceful_shutdown(async move { shutdown.cancelled_owned().await })
            .await
            .map_err(|source| Error::Io {
                context: "serving HTTP MCP",
                source,
            })
    }
}

/// Binds a listener on a loopback `addr`, checking both the request and what
/// the OS actually gave us.
pub(crate) async fn bind_loopback(addr: SocketAddr) -> Result<TcpListener> {
    if !addr.ip().is_loopback() {
        return Err(Error::NotLoopback(addr));
    }
    let listener = TcpListener::bind(addr).await.map_err(|source| Error::Io {
        context: "binding the HTTP MCP listener",
        source,
    })?;
    // Belt and braces: what we actually got must be loopback too.
    let bound = listener.local_addr().map_err(|source| Error::Io {
        context: "reading the bound address",
        source,
    })?;
    if !bound.ip().is_loopback() {
        return Err(Error::NotLoopback(bound));
    }
    Ok(listener)
}

/// Binds `addr` (loopback only) and prepares the server.
///
/// # Errors
///
/// [`Error::NotLoopback`] for any non-loopback address (including
/// `0.0.0.0`), [`Error::BadToken`] for a weak token, [`Error::Io`] when the
/// bind fails.
pub async fn bind_http(
    addr: SocketAddr,
    token: impl AsRef<str>,
    mcp: McpOptions,
) -> Result<HttpServer> {
    let token = BearerToken::new(token)?;
    let listener = bind_loopback(addr).await?;
    let shutdown = CancellationToken::new();
    let router = http_router(HttpOptions::new(mcp, token).shutdown(shutdown.clone()));
    Ok(HttpServer {
        listener,
        router,
        shutdown,
    })
}

/// Binds `addr` (loopback only) and serves the MCP endpoint at `/mcp` until
/// the process ends. Use [`bind_http`] to learn the port or to stop it.
pub async fn serve_http(addr: SocketAddr, token: impl AsRef<str>, mcp: McpOptions) -> Result<()> {
    bind_http(addr, token, mcp).await?.serve().await
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;

    use super::*;

    fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (k, v) in pairs {
            map.insert(*k, HeaderValue::from_static(v));
        }
        map
    }

    #[test]
    fn token_comparison_accepts_only_the_token() {
        let token = BearerToken::new("0123456789abcdef-secret").unwrap();
        assert!(token.matches("0123456789abcdef-secret"));
        assert!(!token.matches("0123456789abcdef-secreT"));
        assert!(!token.matches("0123456789abcdef"));
        assert!(!token.matches(""));
        assert_eq!(format!("{token:?}"), "BearerToken(<redacted>)");
    }

    #[test]
    fn weak_tokens_are_rejected() {
        assert!(BearerToken::new("short").is_err());
        assert!(BearerToken::new("has a space in it, long enough").is_err());
        assert!(BearerToken::new("exactly-16-bytes!").is_ok());
    }

    #[test]
    fn bearer_scheme_is_case_insensitive() {
        assert_eq!(
            bearer(&headers(&[("authorization", "Bearer abc")])),
            Some("abc")
        );
        assert_eq!(
            bearer(&headers(&[("authorization", "bearer abc")])),
            Some("abc")
        );
        assert_eq!(bearer(&headers(&[("authorization", "Basic abc")])), None);
        assert_eq!(bearer(&headers(&[("authorization", "Bearer")])), None);
        assert_eq!(bearer(&headers(&[])), None);
    }

    #[test]
    fn loopback_hosts_pass_and_others_fail() {
        for ok in [
            "localhost",
            "localhost:8080",
            "LOCALHOST:1",
            "127.0.0.1",
            "127.0.0.1:9",
            "127.1.2.3:9",
            "[::1]",
            "[::1]:9",
        ] {
            assert!(host_is_loopback(&headers(&[("host", ok)])), "{ok}");
        }
        for bad in [
            "evil.example",
            "evil.example:80",
            "localhost.evil.example",
            "127.0.0.1.evil.example",
            "10.0.0.1:80",
            "0.0.0.0",
            "[::1]x",
            "localhost:",
            "localhost:80:80",
        ] {
            assert!(!host_is_loopback(&headers(&[("host", bad)])), "{bad}");
        }
        assert!(!host_is_loopback(&headers(&[])), "missing Host is refused");
    }

    #[test]
    fn origins_must_be_loopback_when_present() {
        assert!(origin_is_loopback(&headers(&[])));
        assert!(origin_is_loopback(&headers(&[(
            "origin",
            "http://localhost:6274"
        )])));
        assert!(origin_is_loopback(&headers(&[(
            "origin",
            "https://127.0.0.1"
        )])));
        assert!(!origin_is_loopback(&headers(&[(
            "origin",
            "https://evil.example"
        )])));
        assert!(!origin_is_loopback(&headers(&[("origin", "null")])));
        assert!(!origin_is_loopback(&headers(&[(
            "origin",
            "http://localhost.evil.example"
        )])));
        assert!(!origin_is_loopback(&headers(&[(
            "origin",
            "file://localhost"
        )])));
    }

    #[tokio::test]
    async fn binding_a_public_address_is_refused() {
        let opts = McpOptions::http(fleet_client::Paths::new("/nonexistent"));
        for addr in ["0.0.0.0:0", "192.168.1.5:0", "[::]:0"] {
            let err = bind_http(addr.parse().unwrap(), "0123456789abcdef", opts.clone())
                .await
                .unwrap_err();
            assert!(matches!(err, Error::NotLoopback(_)), "{addr}: {err}");
        }
    }
}
