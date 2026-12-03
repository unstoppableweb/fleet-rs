#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]

//! Streamable-HTTP MCP route profile behaviour.

use crate::common;

use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use common::{client, gateway, send, send_raw};
use fleet_core::{SessionId, endpoint::EndpointApi};
use fleet_gateway::{Credential, CredentialSource, RouteSpec, StaticCredential};
use fleet_harness::endpoint::Secret;
use futures::stream;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt as _, Full, StreamBody, combinators::UnsyncBoxBody};
use hyper::body::{Frame, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

type StubBody = UnsyncBoxBody<Bytes, Infallible>;

#[derive(Clone)]
struct StubResponse {
    status: StatusCode,
    www_authenticate: Option<&'static str>,
}

impl Default for StubResponse {
    fn default() -> Self {
        Self {
            status: StatusCode::OK,
            www_authenticate: None,
        }
    }
}

#[derive(Clone)]
struct Seen {
    method: Method,
    target: String,
    headers: HeaderMap,
    body: Bytes,
}

struct McpUpstream {
    addr: std::net::SocketAddr,
    seen: Arc<Mutex<Vec<Seen>>>,
    task: JoinHandle<()>,
}

impl Drop for McpUpstream {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl McpUpstream {
    fn base(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().clone()
    }
}

fn full(bytes: impl Into<Bytes>) -> StubBody {
    Full::new(bytes.into())
        .map_err(|never| match never {})
        .boxed_unsync()
}

fn sse_body() -> StubBody {
    let frames = [
        Ok::<_, Infallible>(Frame::data(Bytes::from_static(
            b"event: message\ndata: one\n\n",
        ))),
        Ok::<_, Infallible>(Frame::data(Bytes::from_static(
            b"event: message\ndata: two\n\n",
        ))),
    ];
    StreamBody::new(stream::iter(frames)).boxed_unsync()
}

async fn handle_upstream(
    req: Request<Incoming>,
    expected_path: Arc<str>,
    script: Arc<Mutex<VecDeque<StubResponse>>>,
    seen: Arc<Mutex<Vec<Seen>>>,
) -> Result<Response<StubBody>, Infallible> {
    let (parts, body) = req.into_parts();
    let body = body
        .collect()
        .await
        .map(http_body_util::Collected::to_bytes)
        .unwrap_or_default();
    let target = parts
        .uri
        .path_and_query()
        .map_or_else(String::new, ToString::to_string);
    seen.lock().push(Seen {
        method: parts.method.clone(),
        target,
        headers: parts.headers.clone(),
        body,
    });

    if parts.uri.path() != expected_path.as_ref() {
        return Ok(Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(full(Bytes::from_static(b"wrong path")))
            .unwrap());
    }

    let answer = script.lock().pop_front().unwrap_or_default();
    let session_id = parts
        .headers
        .get("mcp-session-id")
        .cloned()
        .unwrap_or_else(|| HeaderValue::from_static("session-1"));
    let mut response = Response::builder()
        .status(answer.status)
        .header("mcp-session-id", session_id);
    if let Some(challenge) = answer.www_authenticate {
        response = response.header("www-authenticate", challenge);
    }
    let result = if parts.method == Method::GET && answer.status.is_success() {
        response
            .header("content-type", "text/event-stream")
            .body(sse_body())
    } else {
        response
            .header("content-type", "application/json")
            .body(full(Bytes::from_static(b"{\"upstream\":true}")))
    };
    Ok(result.unwrap())
}

async fn spawn_mcp_upstream(
    path: &'static str,
    script: impl IntoIterator<Item = StubResponse>,
) -> McpUpstream {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let expected_path: Arc<str> = Arc::from(path);
    let script = Arc::new(Mutex::new(script.into_iter().collect::<VecDeque<_>>()));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let task = tokio::spawn({
        let expected_path = Arc::clone(&expected_path);
        let script = Arc::clone(&script);
        let seen = Arc::clone(&seen);
        async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let expected_path = Arc::clone(&expected_path);
                let script = Arc::clone(&script);
                let seen = Arc::clone(&seen);
                tokio::spawn(async move {
                    serve_stub(stream, expected_path, script, seen).await;
                });
            }
        }
    });
    McpUpstream { addr, seen, task }
}

async fn serve_stub(
    stream: TcpStream,
    expected_path: Arc<str>,
    script: Arc<Mutex<VecDeque<StubResponse>>>,
    seen: Arc<Mutex<Vec<Seen>>>,
) {
    let service = service_fn(move |req| {
        handle_upstream(
            req,
            Arc::clone(&expected_path),
            Arc::clone(&script),
            Arc::clone(&seen),
        )
    });
    let _ = http1::Builder::new()
        .serve_connection(TokioIo::new(stream), service)
        .await;
}

fn mcp_route(upstream: &McpUpstream, path: &str) -> RouteSpec {
    RouteSpec::new(
        SessionId::new(),
        EndpointApi::Anthropic,
        upstream.base(path),
        Arc::new(StaticCredential::new(
            Credential::Bearer(Secret::new("upstream-access-token")),
            17,
        )),
    )
    .mcp_profile()
}

#[tokio::test]
async fn post_get_sse_and_delete_use_the_exact_endpoint_and_round_trip_session_id() {
    let upstream = spawn_mcp_upstream("/mcp", []).await;
    let gateway = gateway().await;
    let route = gateway.register(mcp_route(&upstream, "/mcp")).unwrap();
    let client = client();
    let base = route.base_url().to_owned();

    let post = send(
        &client,
        Method::POST,
        &base,
        &[("content-type", "application/json")],
        Bytes::from_static(b"{}"),
    )
    .await;
    assert_eq!(post.status, StatusCode::OK);
    assert_eq!(post.headers["mcp-session-id"], "session-1");

    let get = send(
        &client,
        Method::GET,
        &format!("{base}/"),
        &[
            ("accept", "text/event-stream"),
            ("mcp-session-id", "session-1"),
        ],
        Bytes::new(),
    )
    .await;
    assert_eq!(get.status, StatusCode::OK);
    assert_eq!(get.headers["mcp-session-id"], "session-1");
    assert_eq!(get.headers["content-type"], "text/event-stream");
    assert_eq!(
        get.body,
        "event: message\ndata: one\n\nevent: message\ndata: two\n\n"
    );

    let delete = send(
        &client,
        Method::DELETE,
        &base,
        &[("mcp-session-id", "session-1")],
        Bytes::new(),
    )
    .await;
    assert_eq!(delete.status, StatusCode::OK);
    assert_eq!(delete.headers["mcp-session-id"], "session-1");

    let seen = upstream.seen();
    assert_eq!(seen.len(), 3);
    assert_eq!(seen[0].target, "/mcp");
    assert_eq!(seen[1].target, "/mcp");
    assert_eq!(seen[2].target, "/mcp");
    assert_eq!(seen[0].method, Method::POST);
    assert_eq!(seen[1].method, Method::GET);
    assert_eq!(seen[2].method, Method::DELETE);
    assert_eq!(seen[1].headers["mcp-session-id"], "session-1");
    assert_eq!(seen[2].headers["mcp-session-id"], "session-1");
}

#[tokio::test]
async fn configured_trailing_slash_is_kept_for_the_endpoint_root() {
    let upstream = spawn_mcp_upstream("/mcp/", []).await;
    let gateway = gateway().await;
    let route = gateway.register(mcp_route(&upstream, "/mcp/")).unwrap();
    let response = send(
        &client(),
        Method::POST,
        route.base_url(),
        &[],
        Bytes::from_static(b"{}"),
    )
    .await;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(upstream.seen()[0].target, "/mcp/");
}

#[tokio::test]
async fn well_known_oauth_path_is_404_and_never_reaches_the_upstream() {
    let upstream = spawn_mcp_upstream("/mcp", []).await;
    let gateway = gateway().await;
    let route = gateway.register(mcp_route(&upstream, "/mcp")).unwrap();
    let response = send(
        &client(),
        Method::GET,
        &format!("{}/.well-known/oauth-protected-resource", route.base_url()),
        &[],
        Bytes::new(),
    )
    .await;
    assert_eq!(response.status, StatusCode::NOT_FOUND);
    assert!(upstream.seen().is_empty());
}

#[tokio::test]
async fn auth_challenges_are_suppressed_and_rejections_keep_the_generation() {
    let upstream = spawn_mcp_upstream(
        "/mcp",
        [
            StubResponse {
                status: StatusCode::UNAUTHORIZED,
                www_authenticate: Some(
                    "Bearer resource_metadata=\"https://mcp.example/.well-known/oauth-protected-resource\"",
                ),
            },
            StubResponse {
                status: StatusCode::FORBIDDEN,
                www_authenticate: Some("Bearer error=\"insufficient_scope\""),
            },
            StubResponse {
                status: StatusCode::OK,
                www_authenticate: Some("Bearer still-never-forward-this"),
            },
        ],
    )
    .await;
    let gateway = gateway().await;
    let rejected = Arc::new(Mutex::new(Vec::new()));
    let mut spec = mcp_route(&upstream, "/mcp");
    spec.mcp_auth_required_message =
        "sign in to Acme in fleet (fleet mcp-server login acme)".to_owned();
    spec.on_credential_rejected = Some({
        let rejected = Arc::clone(&rejected);
        Arc::new(move |status, generation| rejected.lock().push((status, generation)))
    });
    let route = gateway.register(spec).unwrap();

    for (method, expected_status) in [
        (Method::POST, StatusCode::UNAUTHORIZED),
        (Method::POST, StatusCode::FORBIDDEN),
        (Method::POST, StatusCode::OK),
    ] {
        let response = send(
            &client(),
            method,
            route.base_url(),
            &[],
            Bytes::from_static(b"{}"),
        )
        .await;
        assert_eq!(response.status, expected_status);
        assert!(!response.headers.contains_key("www-authenticate"));
        if expected_status == StatusCode::UNAUTHORIZED || expected_status == StatusCode::FORBIDDEN {
            assert_eq!(response.headers["content-type"], "application/json");
            assert_eq!(
                response.json(),
                serde_json::json!({
                    "error": "fleet_auth_required",
                    "message": "sign in to Acme in fleet (fleet mcp-server login acme)"
                })
            );
        } else {
            assert_eq!(response.json()["upstream"], true);
        }
    }

    assert_eq!(*rejected.lock(), vec![(401, 17), (403, 17)]);
    assert_eq!(route.stats().credential_rejections, 2);
}

struct RequiredButUnavailable;

#[async_trait]
impl CredentialSource for RequiredButUnavailable {
    async fn current(&self) -> Option<(Credential, u64)> {
        None
    }

    fn required(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn unavailable_required_credential_uses_the_fleet_auth_body() {
    let upstream = spawn_mcp_upstream("/mcp", []).await;
    let gateway = gateway().await;
    let mut spec = RouteSpec::new(
        SessionId::new(),
        EndpointApi::Anthropic,
        upstream.base("/mcp"),
        Arc::new(RequiredButUnavailable),
    )
    .mcp_profile();
    spec.mcp_auth_required_message = "sign in to Acme in fleet".to_owned();
    let route = gateway.register(spec).unwrap();

    let response = send(
        &client(),
        Method::POST,
        route.base_url(),
        &[],
        Bytes::from_static(b"{}"),
    )
    .await;
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    assert_eq!(response.headers["content-type"], "application/json");
    assert!(!response.headers.contains_key("www-authenticate"));
    assert_eq!(
        response.json(),
        serde_json::json!({
            "error": "fleet_auth_required",
            "message": "sign in to Acme in fleet"
        })
    );
    assert!(upstream.seen().is_empty());
}

#[tokio::test]
async fn origin_is_refused_and_non_loopback_host_gets_421() {
    let upstream = spawn_mcp_upstream("/mcp", []).await;
    let gateway = gateway().await;
    let route = gateway.register(mcp_route(&upstream, "/mcp")).unwrap();
    let client = client();

    let origin = send_raw(
        &client,
        Method::POST,
        route.base_url(),
        &[("origin", "https://browser.example")],
    )
    .await;
    assert_eq!(origin.status, StatusCode::FORBIDDEN);

    let host = send_raw(
        &client,
        Method::POST,
        route.base_url(),
        &[("host", "attacker.example")],
    )
    .await;
    assert_eq!(host.status, StatusCode::MISDIRECTED_REQUEST);
    assert!(upstream.seen().is_empty());
}

#[tokio::test]
async fn mcp_headers_static_headers_and_injected_bearer_are_forwarded_safely() {
    let upstream = spawn_mcp_upstream("/mcp", []).await;
    let gateway = gateway().await;
    let mut spec = mcp_route(&upstream, "/mcp");
    spec.static_headers.push((
        HeaderName::from_static("x-server-setting"),
        HeaderValue::from_static("static-value"),
    ));
    let route = gateway.register(spec).unwrap();
    let route_token = route.token().to_owned();
    let response = send(
        &client(),
        Method::POST,
        route.base_url(),
        &[
            ("accept", "application/json, text/event-stream"),
            ("content-type", "application/json"),
            ("mcp-protocol-version", "2025-03-26"),
            ("last-event-id", "event-7"),
            ("x-not-allow-listed", "drop-me"),
            ("x-session-id", "harness-session"),
        ],
        Bytes::from_static(b"{}"),
    )
    .await;
    assert_eq!(response.status, StatusCode::OK);

    let seen = upstream.seen();
    assert_eq!(seen.len(), 1);
    let request = &seen[0];
    assert_eq!(
        request.headers["authorization"],
        "Bearer upstream-access-token"
    );
    assert_ne!(
        request.headers["authorization"],
        format!("Bearer {route_token}")
    );
    assert_eq!(request.headers["x-server-setting"], "static-value");
    assert_eq!(
        request.headers["accept"],
        "application/json, text/event-stream"
    );
    assert_eq!(request.headers["mcp-protocol-version"], "2025-03-26");
    assert_eq!(request.headers["last-event-id"], "event-7");
    assert!(!request.headers.contains_key("x-not-allow-listed"));
    assert!(!request.headers.contains_key("x-session-id"));
    assert!(!request.headers.contains_key("origin"));
    assert_eq!(request.target, "/mcp");
    assert_eq!(request.method, Method::POST);
    assert_eq!(request.body, Bytes::from_static(b"{}"));
}

#[tokio::test]
async fn localhost_authority_is_accepted_as_a_loopback_host_alias() {
    let upstream = spawn_mcp_upstream("/mcp", []).await;
    let gateway = gateway().await;
    let route = gateway.register(mcp_route(&upstream, "/mcp")).unwrap();
    let port = gateway.local_addr().port();
    let response = send(
        &client(),
        Method::POST,
        route.base_url(),
        &[("host", &format!("localhost:{port}"))],
        Bytes::from_static(b"{}"),
    )
    .await;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(upstream.seen().len(), 1);
}

struct PreparedOnlyCredential {
    header: HeaderValue,
    available: std::sync::atomic::AtomicBool,
    responses: Mutex<Vec<(u16, u64)>>,
}

#[async_trait]
impl CredentialSource for PreparedOnlyCredential {
    async fn current(&self) -> Option<(Credential, u64)> {
        panic!("the prepared credential must bypass the boxed async lookup")
    }

    fn current_header(&self) -> fleet_gateway::CredentialLookup {
        fleet_gateway::CredentialLookup::Ready(
            self.available
                .load(std::sync::atomic::Ordering::Relaxed)
                .then(|| (http::header::AUTHORIZATION, self.header.clone(), 42)),
        )
    }

    fn observe_response(&self, status: u16, generation: u64) {
        self.responses.lock().push((status, generation));
    }

    fn required(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn prepared_credentials_bypass_async_lookup_and_observe_generation() {
    let upstream = spawn_mcp_upstream("/mcp", []).await;
    let gateway = gateway().await;
    let mut header = HeaderValue::from_static("Bearer prepared-access");
    header.set_sensitive(true);
    let credential = Arc::new(PreparedOnlyCredential {
        header,
        available: std::sync::atomic::AtomicBool::new(true),
        responses: Mutex::new(Vec::new()),
    });
    let route = gateway
        .register(
            RouteSpec::new(
                SessionId::new(),
                EndpointApi::Anthropic,
                upstream.base("/mcp"),
                credential.clone(),
            )
            .mcp_profile(),
        )
        .unwrap();
    let response = send(&client(), Method::POST, route.base_url(), &[], Bytes::new()).await;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(
        upstream.seen()[0].headers["authorization"],
        "Bearer prepared-access"
    );
    assert_eq!(*credential.responses.lock(), vec![(200, 42)]);
    credential
        .available
        .store(false, std::sync::atomic::Ordering::Relaxed);
    let unavailable = send(&client(), Method::POST, route.base_url(), &[], Bytes::new()).await;
    assert_eq!(unavailable.status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        upstream.seen().len(),
        1,
        "an unavailable prepared credential must not reach upstream"
    );
}
