//! Opt-in live evidence that Claude Code does not use a managed OAuth MCP route
//! and Codex uses Fleet's route without starting its own OAuth flow. The local
//! stub rejects MCP requests with `WWW-Authenticate`; the route must replace
//! that response with fleet's JSON auth error and must not forward discovery
//! paths.
//!
//! ```text
//! FLEET_LIVE_TESTS=1 cargo test -p fleet-daemon --test mcp live_oauth -- --ignored --nocapture
//! ```
//!
//! Both harnesses run against a local authorization server and a scratch
//! Fleet home/work directory. Claude has no built-in tools, and Codex uses a
//! read-only sandbox with approvals disabled. This test does not read
//! `~/.claude` or `~/.codex`, so it cannot determine whether a native CLI writes
//! to its own credential store.

#![expect(clippy::print_stderr, reason = "live test: report what happened")]
#![expect(
    clippy::unwrap_used,
    reason = "live test: a failed setup step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use fleet_core::Capabilities;
use fleet_core::capabilities::ModelInfo;
use fleet_core::commands::CommandSyntax;
use fleet_core::event::TurnInput;
use fleet_core::mcp_servers::{
    McpAuth, McpServerConfig, McpServerName, McpServerSource, McpServerTransport, McpSignInResult,
    SecretSlot,
};
use fleet_core::model::{HarnessKind, HarnessRef, PermissionMode, SessionState};
use fleet_daemon::bus::Delivery;
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::{
    AgentInfo, EventSink, HarnessDriver, HarnessError, HarnessSession, ListChanged, ModelsSaved,
    SessionSpec,
};
use fleet_harness_claude::{ClaudeConfig, ClaudeDriver};
use fleet_harness_codex::{CodexConfig, CodexDriver, ModePolicies, ModePolicy};
use fleet_proc::Supervisor;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::{CreateSession, RequestBody};
use fleet_protocol::response::ResponseBody;
use http::header::{AUTHORIZATION, CONTENT_TYPE, WWW_AUTHENTICATE};
use http::{HeaderMap, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt as _, Full, combinators::UnsyncBoxBody};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::{TokioExecutor, TokioIo};
use parking_lot::Mutex;
use serde_json::Value;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

type StubBody = UnsyncBoxBody<Bytes, Infallible>;

const MCP_NAME: &str = "managed-docs";
const ACCESS_TOKEN: &str = "fleet-managed-access-token";
const WAIT_FOR_TURN: Duration = Duration::from_secs(240);

fn live() -> bool {
    std::env::var("FLEET_LIVE_TESTS").as_deref() == Ok("1")
}

fn codex_model() -> Option<String> {
    match std::env::var("FLEET_LIVE_CODEX_MODEL") {
        Ok(model) if model.is_empty() => None,
        Ok(model) => Some(model),
        Err(_) => Some("gpt-6-luna".to_owned()),
    }
}

#[derive(Clone)]
struct StubRequest {
    method: String,
    path: String,
    authorization: Option<String>,
    test_probe: bool,
}

#[derive(Default)]
struct StubState {
    requests: Mutex<Vec<StubRequest>>,
}

struct OAuthStub {
    addr: SocketAddr,
    state: Arc<StubState>,
    task: JoinHandle<()>,
}

impl Drop for OAuthStub {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl OAuthStub {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(StubState::default());
        let origin = format!("http://{addr}");
        let task = tokio::spawn({
            let state = Arc::clone(&state);
            async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        return;
                    };
                    let state = Arc::clone(&state);
                    let origin = origin.clone();
                    tokio::spawn(async move {
                        serve_stub(stream, state, origin).await;
                    });
                }
            }
        });
        Self { addr, state, task }
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    fn requests(&self) -> Vec<StubRequest> {
        self.state.requests.lock().clone()
    }

    fn request_count(&self) -> usize {
        self.state.requests.lock().len()
    }
}

fn stub_body(bytes: impl Into<Bytes>) -> StubBody {
    Full::new(bytes.into())
        .map_err(|never| match never {})
        .boxed_unsync()
}

fn json_response(status: StatusCode, value: &Value) -> Response<StubBody> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .header(http::header::CONNECTION, "close")
        .body(stub_body(serde_json::to_vec(value).unwrap()))
        .unwrap()
}

async fn handle_stub(
    request: Request<Incoming>,
    state: Arc<StubState>,
    origin: String,
) -> Result<Response<StubBody>, Infallible> {
    let method = request.method().to_string();
    let path = request.uri().path().to_owned();
    let authorization = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let test_probe = request
        .headers()
        .get("mcp-session-id")
        .is_some_and(|v| v == "fleet-test-route-probe");
    state.requests.lock().push(StubRequest {
        test_probe,
        method,
        path: path.clone(),
        authorization,
    });
    let _ = request.into_body().collect().await;

    let response = if path.starts_with("/.well-known/oauth-protected-resource") {
        json_response(
            StatusCode::OK,
            &serde_json::json!({
                "resource": format!("{origin}/mcp"),
                "authorization_servers": [origin],
                "scopes_supported": ["mcp:read"],
            }),
        )
    } else if matches!(
        path.as_str(),
        "/.well-known/oauth-authorization-server" | "/.well-known/openid-configuration"
    ) {
        json_response(
            StatusCode::OK,
            &serde_json::json!({
                "issuer": origin,
                "authorization_endpoint": format!("{origin}/authorize"),
                "token_endpoint": format!("{origin}/token"),
                "code_challenge_methods_supported": ["S256"],
                "token_endpoint_auth_methods_supported": ["none"],
            }),
        )
    } else if path == "/register" {
        json_response(
            StatusCode::CREATED,
            &serde_json::json!({
                "client_id": "fleet-live-client",
                "token_endpoint_auth_method": "none",
            }),
        )
    } else if path == "/token" {
        json_response(
            StatusCode::OK,
            &serde_json::json!({
                "access_token": ACCESS_TOKEN,
                "token_type": "Bearer",
                "expires_in": 3600,
                "scope": "mcp:read",
                // A refresh token keeps the server signed in across the
                // upstream 401s, so the route stays live for the whole turn
                // and the harness itself meets the route's 401.
                "refresh_token": "fleet-managed-refresh-token",
            }),
        )
    } else if path == "/mcp" {
        Response::builder()
            .status(StatusCode::UNAUTHORIZED)
            .header(
                WWW_AUTHENTICATE,
                format!(
                    "Bearer resource_metadata=\"{origin}/.well-known/oauth-protected-resource\", error=\"invalid_token\""
                ),
            )
            .header(CONTENT_TYPE, "application/json")
            .header(http::header::CONNECTION, "close")
            .body(stub_body(Bytes::from_static(br#"{"error":"invalid_token"}"#)))
            .unwrap()
    } else {
        json_response(
            StatusCode::NOT_FOUND,
            &serde_json::json!({"error": "not_found"}),
        )
    };
    Ok(response)
}

async fn serve_stub(stream: TcpStream, state: Arc<StubState>, origin: String) {
    let service =
        service_fn(move |request| handle_stub(request, Arc::clone(&state), origin.clone()));
    let _ = http1::Builder::new()
        .serve_connection(TokioIo::new(stream), service)
        .await;
}

struct CapturedRoute {
    url: String,
    token: String,
}

struct RouteCaptureDriver {
    inner: Arc<dyn HarnessDriver>,
    route: Arc<Mutex<Option<CapturedRoute>>>,
    selected: Arc<AtomicBool>,
}

#[async_trait]
impl HarnessDriver for RouteCaptureDriver {
    fn kind(&self) -> HarnessKind {
        self.inner.kind()
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        self.inner.capabilities(agent)
    }

    fn agents(&self) -> Vec<AgentInfo> {
        self.inner.agents()
    }

    fn default_agent(&self) -> Option<String> {
        self.inner.default_agent()
    }

    async fn models(&self, agent: Option<&str>) -> Vec<ModelInfo> {
        self.inner.models(agent).await
    }

    fn restore_models(&self, agent: Option<&str>, models: Vec<ModelInfo>) {
        self.inner.restore_models(agent, models);
    }

    fn save_models_with(&self, saved: ModelsSaved) {
        self.inner.save_models_with(saved);
    }

    fn on_list_changed(&self, changed: ListChanged) {
        self.inner.on_list_changed(changed);
    }

    fn effort_levels(&self, agent: Option<&str>) -> &'static [&'static str] {
        self.inner.effort_levels(agent)
    }

    fn resume_keeps_settings(&self, agent: Option<&str>) -> bool {
        self.inner.resume_keeps_settings(agent)
    }

    fn command_syntax(&self, agent: Option<&str>) -> CommandSyntax {
        self.inner.command_syntax(agent)
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        let server = spec
            .mcp_servers
            .iter()
            .find(|server| server.name.as_str() == MCP_NAME);
        self.selected.fetch_or(server.is_some(), Ordering::Relaxed);
        if let Some(server) = server
            && let fleet_harness::McpTransport::Http { url, headers } = &server.transport
            && let Some(token) = headers
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
                .and_then(|(_, value)| value.strip_prefix("Bearer "))
        {
            *self.route.lock() = Some(CapturedRoute {
                url: url.clone(),
                token: token.to_owned(),
            });
        }
        self.inner.open(spec, sink).await
    }

    async fn shutdown(&self) {
        self.inner.shutdown().await;
    }
}

struct RouteEvidence {
    endpoint_status: StatusCode,
    endpoint_content_type: Option<String>,
    endpoint_has_www_authenticate: bool,
    endpoint_body: Value,
    non_endpoint_statuses: Vec<(String, StatusCode)>,
}

async fn gateway_request(
    client: &Client<HttpConnector, Full<Bytes>>,
    url: &str,
    token: &str,
    method: Method,
    body: Bytes,
) -> Result<(StatusCode, HeaderMap, Bytes), &'static str> {
    let request = Request::builder()
        .method(method)
        .uri(url)
        .header(AUTHORIZATION, format!("Bearer {token}"))
        .header(CONTENT_TYPE, "application/json")
        // This allow-listed header reaches the stub through the gateway.
        .header("mcp-session-id", "fleet-test-route-probe")
        .body(Full::new(body))
        .map_err(|_| "could not build gateway request")?;
    let response = client
        .request(request)
        .await
        .map_err(|_| "gateway request failed")?;
    let (parts, body) = response.into_parts();
    let bytes = body
        .collect()
        .await
        .map_err(|_| "could not read gateway response")?
        .to_bytes();
    Ok((parts.status, parts.headers, bytes))
}

async fn probe_route(route: &CapturedRoute) -> Result<RouteEvidence, &'static str> {
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let (endpoint_status, endpoint_headers, endpoint_body) = gateway_request(
        &client,
        &route.url,
        &route.token,
        Method::POST,
        Bytes::from_static(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\"}"),
    )
    .await?;
    let endpoint_content_type = endpoint_headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let endpoint_has_www_authenticate = endpoint_headers.contains_key(WWW_AUTHENTICATE);
    let endpoint_body =
        serde_json::from_slice(&endpoint_body).map_err(|_| "gateway auth response was not JSON")?;

    let paths = [
        "/.well-known/oauth-protected-resource",
        "/.well-known/oauth-authorization-server",
        "/.well-known/openid-configuration",
        "/register",
        "/authorize",
        "/token",
        "/anything-else",
    ];
    let mut non_endpoint_statuses = Vec::with_capacity(paths.len());
    for path in paths {
        let url = format!("{}{}", route.url.trim_end_matches('/'), path);
        let method = if path == "/token" {
            Method::POST
        } else {
            Method::GET
        };
        let (status, _, _) =
            gateway_request(&client, &url, &route.token, method, Bytes::new()).await?;
        non_endpoint_statuses.push((path.to_owned(), status));
    }

    Ok(RouteEvidence {
        endpoint_status,
        endpoint_content_type,
        endpoint_has_www_authenticate,
        endpoint_body,
        non_endpoint_statuses,
    })
}

/// A harness running its own flow must discover and register or authorize
/// first. `/token` is left out: the daemon's own refresh posts there.
fn oauth_path(path: &str) -> bool {
    path.starts_with("/.well-known/oauth-protected-resource")
        || path.starts_with("/.well-known/oauth-authorization-server")
        || matches!(
            path,
            "/.well-known/openid-configuration" | "/register" | "/authorize"
        )
}

async fn sign_in(kernel: &Kernel, name: McpServerName) {
    let started = match kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::StartMcpSignIn { name },
        )
        .await
        .unwrap()
    {
        ResponseBody::McpSignInStarted(started) => started,
        response => panic!("unexpected sign-in response: {response:?}"),
    };
    let query = started.authorize_url.split_once('?').unwrap().1;
    let state = query
        .split('&')
        .find_map(|field| field.strip_prefix("state="))
        .unwrap();
    let redirect = started.redirect_uri.parse::<http::Uri>().unwrap();
    let authority = redirect.authority().unwrap().as_str();
    let callback_path = format!("{}?code=stub-code&state={state}", redirect.path());
    let mut callback = TcpStream::connect(authority).await.unwrap();
    callback
        .write_all(
            format!(
                "GET {callback_path} HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut callback_response = Vec::new();
    tokio::time::timeout(
        Duration::from_secs(10),
        callback.read_to_end(&mut callback_response),
    )
    .await
    .unwrap()
    .unwrap();

    let result = kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::WaitMcpSignIn {
                attempt: started.attempt,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        result,
        ResponseBody::McpSignInResult(McpSignInResult::SignedIn { .. })
    ));
}

async fn wait_for_turn(kernel: &Kernel, session: fleet_core::SessionId) -> Result<(), String> {
    let before = kernel
        .sessions
        .transcript(
            session,
            PageRequest {
                limit: 500,
                after: None,
            },
        )
        .await
        .map_err(|error| format!("could not read transcript before turn: {error}"))?
        .items
        .len();
    kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            session,
            TurnInput::text("Reply with the single word: ok"),
        )
        .await
        .map_err(|error| format!("could not send turn: {error}"))?;

    let deadline = Instant::now() + WAIT_FOR_TURN;
    loop {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let state = kernel
            .sessions
            .get(session)
            .await
            .map_err(|error| format!("could not read session state: {error}"))?
            .state;
        let item_count = kernel
            .sessions
            .transcript(
                session,
                PageRequest {
                    limit: 500,
                    after: None,
                },
            )
            .await
            .map_err(|error| format!("could not read transcript after turn: {error}"))?
            .items
            .len();
        if state == SessionState::Idle && item_count > before {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("turn did not finish; last state was {state:?}"));
        }
    }
}

fn managed_server(name: McpServerName, url: String) -> McpServerConfig {
    McpServerConfig {
        name,
        description: None,
        transport: McpServerTransport::Http {
            url,
            headers: Vec::new(),
        },
        auth: McpAuth::OAuth {
            scopes: vec!["mcp:read".into()],
            client_id: Some("fleet-live-client".into()),
            client_secret: SecretSlot::Unset,
            callback: None,
        },
        source: McpServerSource::User,
    }
}

// The sign-in initialize probe is before `after_sign_in`; explicit route
// probes are tagged. Only untagged requests after sign-in are harness evidence.
fn harness_traffic(
    requests: &[StubRequest],
    after_sign_in: usize,
) -> impl Iterator<Item = &StubRequest> {
    requests
        .iter()
        .skip(after_sign_in)
        .filter(|request| !request.test_probe)
}

#[test]
fn harness_evidence_excludes_sign_in_and_explicit_route_probes() {
    let request = |path: &str, test_probe| StubRequest {
        method: "POST".into(),
        path: path.into(),
        authorization: None,
        test_probe,
    };
    let mut seen = vec![
        request("/mcp", false),
        request("/mcp", true),
        request("/.well-known/oauth-protected-resource", true),
    ];
    assert_eq!(
        harness_traffic(&seen, 1).count(),
        0,
        "setup probes must not be evidence of harness use"
    );
    seen.push(request("/mcp", false));
    assert_eq!(
        harness_traffic(&seen, 1)
            .map(|r| r.path.as_str())
            .collect::<Vec<_>>(),
        vec!["/mcp"]
    );
}

#[tokio::test]
async fn explicit_route_probe_is_tagged_for_evidence_attribution() {
    let stub = OAuthStub::start().await;
    let client = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    gateway_request(
        &client,
        &stub.url("/mcp"),
        "test-route-token",
        Method::POST,
        Bytes::new(),
    )
    .await
    .unwrap();
    let seen = stub.requests();
    assert_eq!(seen.len(), 1);
    assert!(
        seen[0].test_probe,
        "route probe did not carry its attribution tag"
    );
    assert_eq!(harness_traffic(&seen, 0).count(), 0);
}

async fn exercise_harness(
    label: &str,
    harness: HarnessRef,
    inner_driver: Arc<dyn HarnessDriver>,
    supervisor: Supervisor,
    model: Option<String>,
) {
    let expect_absence = harness.kind == HarnessKind::Claude;
    let stub = OAuthStub::start().await;
    let home = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    let route = Arc::new(Mutex::new(None));
    let selected = Arc::new(AtomicBool::new(false));
    let driver = RouteCaptureDriver {
        inner: inner_driver,
        route: Arc::clone(&route),
        selected: Arc::clone(&selected),
    };
    let kernel = fleet_daemon::test_support::open(
        Paths::new(home.path().join("fleet")),
        DaemonConfig {
            limits: Limits {
                idle_park_after: Duration::from_secs(3600),
                ..Limits::default()
            }
            .into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(driver)),
        supervisor,
    )
    .await
    .unwrap();

    let name = McpServerName::new(MCP_NAME).unwrap();
    kernel
        .deps
        .mcp_servers
        .put(managed_server(name.clone(), stub.url("/mcp")), None)
        .await
        .unwrap();
    sign_in(&kernel, name.clone()).await;
    // Ignore the discovery and token requests that belong to this sign-in.
    let after_sign_in = stub.request_count();
    let routes_before = kernel.deps.endpoints.route_counters().registered;

    let mut subscription = kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let notices: Arc<Mutex<Vec<String>>> = Arc::default();
    let notice_sink = Arc::clone(&notices);
    let notice_task = tokio::spawn(async move {
        while let Some(delivery) = subscription.next().await {
            if let Delivery::Event(event) = delivery
                && let EventBody::Session { event, .. } = &*event.body
                && let fleet_core::EventKind::Notice { notice } = &event.kind
            {
                notice_sink
                    .lock()
                    .push(format!("{}: {}", notice.code, notice.message));
            }
        }
    });

    let session = kernel
        .sessions
        .create(
            &RequestCtx::internal(),
            CreateSession {
                labels: fleet_core::session_labels::SessionLabels::default(),
                select: None,
                speed: None,
                mcp_servers: Some(vec![MCP_NAME.into()]),
                harness,
                worktree: None,
                cwd: Some(work.path().to_owned()),
                model: model.map(Into::into),
                permission_mode: Some(PermissionMode::Plan),
                endpoint: None,
                title: Some("managed MCP OAuth live test".into()),
                no_endpoint: false,
                disable_native_subagents: None,
                reasoning_effort: None,
                plugins: Some(Vec::new()),
                disabled_skills: Vec::new(),
                initial_prompt: None,
            },
        )
        .await
        .unwrap();

    // Probe the route the harness was opened with while that process still
    // owns it: once the upstream 401 signs the server out, the next turn
    // boundary restarts the harness without it and the route is dropped (404).
    let captured_route = route.lock().as_ref().map(|route| CapturedRoute {
        url: route.url.clone(),
        token: route.token.clone(),
    });
    let route_result = match (expect_absence, captured_route.as_ref()) {
        (false, Some(route)) => probe_route(route).await,
        _ => Err("harness did not receive the managed MCP route"),
    };
    let turn_result = wait_for_turn(&kernel, session.id).await;
    let after_turn = stub.requests();

    let stop_result = kernel
        .sessions
        .stop(session.id)
        .await
        .map_err(|error| format!("could not stop session: {error}"));
    tokio::time::sleep(Duration::from_millis(25)).await;
    let session_notices = notices.lock().clone();
    notice_task.abort();
    let _ = notice_task.await;
    let registered = kernel.deps.endpoints.route_counters().registered != routes_before;
    kernel.shutdown().await;
    drop(kernel);

    let seen = stub.requests();
    let after_sign_in_requests = seen
        .iter()
        .skip(after_sign_in)
        .map(|request| format!("{} {}", request.method, request.path))
        .collect::<Vec<_>>();
    eprintln!("{label} stub requests after sign-in: {after_sign_in_requests:?}");
    eprintln!("{label} session notices: {session_notices:?}");

    assert!(stop_result.is_ok(), "{}", stop_result.unwrap_err());
    assert!(turn_result.is_ok(), "{}", turn_result.unwrap_err());
    if expect_absence {
        let traffic = harness_traffic(&seen, after_sign_in).any(|request| {
            matches!(request.path.as_str(), "/mcp" | "/token") || oauth_path(&request.path)
        });
        assert!(
            !(selected.load(Ordering::Relaxed) || registered || traffic),
            "Claude must not receive or use a managed OAuth MCP route"
        );
        return;
    }
    let evidence = route_result.unwrap_or_else(|error| panic!("{label}: {error}"));
    assert_eq!(
        evidence.endpoint_status,
        StatusCode::UNAUTHORIZED,
        "{label}: the gateway preserves the upstream unauthorized status"
    );
    assert_eq!(
        evidence.endpoint_content_type.as_deref(),
        Some("application/json"),
        "{label}: the gateway returns its JSON auth body"
    );
    assert!(
        !evidence.endpoint_has_www_authenticate,
        "{label}: WWW-Authenticate reached the harness route response"
    );
    assert_eq!(
        evidence.endpoint_body["error"], "fleet_auth_required",
        "{label}: unexpected gateway auth body"
    );
    assert_eq!(
        evidence.endpoint_body["message"],
        format!("fleet: sign in to {MCP_NAME} (fleet mcp-server login {MCP_NAME})")
    );
    for (path, status) in &evidence.non_endpoint_statuses {
        assert_eq!(
            *status,
            StatusCode::NOT_FOUND,
            "{label}: route path {path} was not rejected"
        );
    }

    let harness_requests = harness_traffic(&after_turn, after_sign_in)
        .filter(|request| request.path == "/mcp")
        .count();
    assert!(
        harness_requests > 0,
        "{label}: the live harness never reached the managed MCP endpoint"
    );
    assert!(
        !seen
            .iter()
            .skip(after_sign_in)
            .any(|request| oauth_path(&request.path)),
        "{label}: post-sign-in requests included an OAuth flow: {after_sign_in_requests:?}"
    );

    // After sign-in only: the daemon's own pre-sign-in `initialize` probe
    // carries no bearer by design.
    let mcp_requests: Vec<_> = harness_traffic(&after_turn, after_sign_in)
        .filter(|request| request.path == "/mcp")
        .collect();
    assert!(
        !mcp_requests.is_empty(),
        "{label}: no request reached the upstream MCP endpoint"
    );
    let route_authorization = captured_route
        .as_ref()
        .map(|route| format!("Bearer {}", route.token));
    let injected_authorization = format!("Bearer {ACCESS_TOKEN}");
    for request in mcp_requests {
        assert_eq!(
            request.authorization.as_deref(),
            Some(injected_authorization.as_str()),
            "{label}: MCP request did not carry fleet's injected OAuth bearer"
        );
        assert_ne!(
            request.authorization.as_deref(),
            route_authorization.as_deref(),
            "{label}: the route credential was forwarded to the upstream MCP server"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "runs the real claude CLI; set FLEET_LIVE_TESTS=1"]
async fn claude_does_not_start_its_own_oauth_for_a_managed_server() {
    if !live() {
        eprintln!("FLEET_LIVE_TESTS=1 not set; skipping");
        return;
    }
    let supervisor = Supervisor::new();
    let claude = ClaudeDriver::new(
        ClaudeConfig {
            extra_args: vec![
                "--tools".into(),
                "".into(),
                "--no-session-persistence".into(),
            ],
            ..ClaudeConfig::default()
        },
        supervisor.clone(),
    );
    Box::pin(exercise_harness(
        "claude",
        HarnessRef::new(HarnessKind::Claude),
        Arc::new(claude),
        supervisor,
        Some("haiku".to_owned()),
    ))
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "runs the real codex CLI; set FLEET_LIVE_TESTS=1"]
async fn codex_does_not_start_its_own_oauth_for_a_managed_server() {
    if !live() {
        eprintln!("FLEET_LIVE_TESTS=1 not set; skipping");
        return;
    }
    let supervisor = Supervisor::new();
    let read_only = ModePolicy {
        approval: fleet_harness_codex::protocol::ApprovalPolicy::Never,
        sandbox: fleet_harness_codex::protocol::SandboxMode::ReadOnly,
        network_access: false,
    };
    let codex = CodexDriver::with_supervisor(
        CodexConfig {
            mode_policies: ModePolicies {
                ask: read_only,
                accept_edits: read_only,
                plan: read_only,
                full_access: read_only,
            },
            ..CodexConfig::default()
        },
        supervisor.clone(),
    );
    Box::pin(exercise_harness(
        "codex",
        HarnessRef::new(HarnessKind::Codex),
        Arc::new(codex),
        supervisor,
        codex_model(),
    ))
    .await;
}
