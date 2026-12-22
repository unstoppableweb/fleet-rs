//! OAuth managed MCP routes stay private to the harness admission.

#![expect(
    clippy::unwrap_used,
    reason = "integration fixtures should fail at the broken setup step"
)]

use crate::test_tempdir as tempfile;

use std::convert::Infallible;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use data_encoding::BASE64;
use fleet_core::Capabilities;
use fleet_core::endpoint::SecretRef;
use fleet_core::event::{EventKind, TurnInput};
use fleet_core::mcp_servers::{
    McpAuth, McpAuthState, McpServerConfig, McpServerName, McpServerSource, McpServerTransport,
    McpSignInResult, SecretSlot, SignOutReason,
};
use fleet_core::model::{HarnessKind, HarnessRef, Session};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::fake::FakeDriver;
use fleet_harness::{
    CloseMode, EventSink, HarnessDriver, HarnessError, HarnessSession, McpServerSpec, McpTransport,
    PluginSet, SessionSpec,
};
use fleet_proc::Supervisor;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::request::{CreateSession, RequestBody};
use fleet_protocol::response::ResponseBody;
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt as _, Full, combinators::UnsyncBoxBody};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::{TokioExecutor, TokioIo};
use parking_lot::Mutex;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

use super::wait;

type StubBody = UnsyncBoxBody<Bytes, Infallible>;

const CLIENT_SECRET_MARKER: &str = "fixture-client-secret-opaque-3c";

#[derive(Clone)]
struct TokenRequestCapture {
    authorization: Option<String>,
    body: String,
}

#[derive(Debug, Clone)]
struct Seen {
    path: String,
    authorization: Option<String>,
    extra: Option<String>,
}

#[derive(Default)]
struct StubState {
    seen: Mutex<Vec<Seen>>,
    token_requests: Mutex<Vec<TokenRequestCapture>>,
    issued: AtomicUsize,
    refresh_requests: AtomicUsize,
    reject_generation: AtomicUsize,
    refuse_refresh: AtomicBool,
    fail_next_exchange: AtomicBool,
}

pub(super) struct OAuthStub {
    addr: SocketAddr,
    shared: Arc<StubState>,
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
        let shared = Arc::new(StubState::default());
        let task = tokio::spawn({
            let shared = Arc::clone(&shared);
            async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        return;
                    };
                    let shared = Arc::clone(&shared);
                    tokio::spawn(async move {
                        serve_stub(stream, addr, shared).await;
                    });
                }
            }
        });
        Self { addr, shared, task }
    }

    fn origin(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.origin())
    }

    fn seen(&self) -> Vec<Seen> {
        self.shared.seen.lock().clone()
    }

    fn token_requests(&self) -> Vec<TokenRequestCapture> {
        self.shared.token_requests.lock().clone()
    }

    fn reject_generation(&self, generation: usize) {
        self.shared
            .reject_generation
            .store(generation, Ordering::Relaxed);
    }

    fn refuse_refresh(&self) {
        self.shared.refuse_refresh.store(true, Ordering::Relaxed);
    }

    fn fail_next_exchange(&self) {
        self.shared
            .fail_next_exchange
            .store(true, Ordering::Relaxed);
    }

    fn issued(&self) -> usize {
        self.shared.issued.load(Ordering::Relaxed)
    }

    fn refresh_requests(&self) -> usize {
        self.shared.refresh_requests.load(Ordering::Relaxed)
    }
}

fn body(bytes: impl Into<Bytes>) -> StubBody {
    Full::new(bytes.into())
        .map_err(|never| match never {})
        .boxed_unsync()
}

async fn handle_stub(
    request: Request<Incoming>,
    addr: SocketAddr,
    shared: Arc<StubState>,
) -> Result<Response<StubBody>, Infallible> {
    let path = request.uri().path().to_owned();
    let authorization = request
        .headers()
        .get(http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let extra = request
        .headers()
        .get("x-extra")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let collected = request.into_body().collect().await;
    let request_body = collected.map_or_else(|_| Bytes::new(), http_body_util::Collected::to_bytes);

    match path.as_str() {
        path if path.starts_with("/.well-known/oauth-protected-resource") => Ok(Response::builder()
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(body(
                serde_json::to_vec(&serde_json::json!({
                    "resource": format!("http://{addr}{}", match path.strip_prefix("/.well-known/oauth-protected-resource") { Some("") | None => "/mcp", Some(resource) => resource }),
                    "authorization_servers": [format!("http://{addr}")],
                    "scopes_supported": ["mcp:read"],
                }))
                .unwrap(),
            ))
            .unwrap()),
        "/.well-known/oauth-authorization-server" => Ok(Response::builder()
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(body(
                serde_json::to_vec(&serde_json::json!({
                    "issuer": format!("http://{addr}"),
                    "authorization_endpoint": format!("http://{addr}/authorize"),
                    "token_endpoint": format!("http://{addr}/token"),
                    "revocation_endpoint": format!("http://{addr}/revoke"),
                    "code_challenge_methods_supported": ["S256"],
                    "token_endpoint_auth_methods_supported": [
                        "none",
                        "client_secret_basic",
                        "client_secret_post"
                    ],
                }))
                .unwrap(),
            ))
            .unwrap()),
        "/token" => {
            shared.token_requests.lock().push(TokenRequestCapture {
                authorization: authorization.clone(),
                body: String::from_utf8_lossy(&request_body).into_owned(),
            });
            let is_refresh = String::from_utf8_lossy(&request_body)
                .split('&')
                .any(|field| field == "grant_type=refresh_token");
            if is_refresh {
                shared.refresh_requests.fetch_add(1, Ordering::Relaxed);
                if shared.refuse_refresh.load(Ordering::Relaxed) {
                    return Ok(Response::builder()
                        .status(StatusCode::BAD_REQUEST)
                        .header(http::header::CONTENT_TYPE, "application/json")
                        .body(body(Bytes::from_static(br#"{"error":"invalid_grant"}"#)))
                        .unwrap());
                }
            }
            if !is_refresh && shared.fail_next_exchange.swap(false, Ordering::Relaxed) {
                return Ok(Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .header(http::header::CONTENT_TYPE, "application/json")
                    .body(body(Bytes::from(format!(
                        "{{\"error\":\"invalid_client\",\"error_description\":\"rejected {CLIENT_SECRET_MARKER}\"}}"
                    ))))
                    .unwrap());
            }
            let generation = shared.issued.fetch_add(1, Ordering::Relaxed) + 1;
            let response = serde_json::json!({
                "access_token": format!("provider-access-{generation}"),
                "refresh_token": format!("provider-refresh-{generation}"),
                "token_type": "Bearer",
                "expires_in": if is_refresh { 7200 } else { 3600 },
                "scope": "mcp:read",
            });
            Ok(Response::builder()
                .header(http::header::CONTENT_TYPE, "application/json")
                .body(body(serde_json::to_vec(&response).unwrap()))
                .unwrap())
        }
        "/revoke" => Ok(Response::builder()
            .status(StatusCode::OK)
            .body(body(Bytes::new()))
            .unwrap()),
        "/mcp" | "/other-mcp" => {
            shared.seen.lock().push(Seen {
                path: path.clone(),
                authorization: authorization.clone(),
                extra,
            });
            let access_generation = authorization
                .as_deref()
                .and_then(|value| value.strip_prefix("Bearer provider-access-"))
                .and_then(|generation| generation.parse::<usize>().ok());
            if access_generation.is_some_and(|generation| {
                generation != shared.reject_generation.load(Ordering::Relaxed)
            }) {
                Ok(Response::builder()
                    .status(StatusCode::OK)
                    .header(http::header::CONTENT_TYPE, "application/json")
                    .header("mcp-session-id", "stub-session")
                    .body(body(Bytes::from_static(b"{\"ok\":true}")))
                    .unwrap())
            } else {
                let metadata = format!("http://{addr}/.well-known/oauth-protected-resource{path}");
                Ok(Response::builder()
                    .status(StatusCode::UNAUTHORIZED)
                    .header(
                        http::header::WWW_AUTHENTICATE,
                        format!("Bearer resource_metadata=\"{metadata}\""),
                    )
                    .body(body(Bytes::from_static(b"{}")))
                    .unwrap())
            }
        }
        _ => Ok(Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(body(Bytes::new()))
            .unwrap()),
    }
}

async fn serve_stub(stream: TcpStream, addr: SocketAddr, shared: Arc<StubState>) {
    let service = service_fn(move |request| handle_stub(request, addr, Arc::clone(&shared)));
    let _ = http1::Builder::new()
        .serve_connection(TokioIo::new(stream), service)
        .await;
}

#[derive(Clone, Default)]
struct OpenLog(Arc<Mutex<Vec<SessionSpec>>>);

impl OpenLog {
    fn opened(&self) -> Vec<SessionSpec> {
        self.0.lock().clone()
    }
}

struct RecordingFake {
    fake: FakeDriver,
    log: OpenLog,
}

#[async_trait]
impl HarnessDriver for RecordingFake {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        Capabilities {
            mcp_stdio: true,
            mcp_http: true,
            ..self.fake.capabilities(agent)
        }
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        self.log.0.lock().push(spec.clone());
        let mcp = spec.mcp_servers.clone();
        Ok(Arc::new(StableMcpSession {
            inner: self.fake.open(spec, sink).await?,
            mcp,
        }))
    }
}

#[derive(Debug)]
struct StableMcpSession {
    inner: Arc<dyn HarnessSession>,
    mcp: Vec<McpServerSpec>,
}

#[async_trait]
impl HarnessSession for StableMcpSession {
    fn native_ref(&self) -> fleet_core::model::NativeRef {
        self.inner.native_ref()
    }
    async fn start_turn(
        &self,
        turn: fleet_core::TurnId,
        input: TurnInput,
    ) -> Result<(), HarnessError> {
        self.inner.start_turn(turn, input).await
    }
    async fn interrupt(&self) -> Result<(), HarnessError> {
        self.inner.interrupt().await
    }
    async fn respond(
        &self,
        request: fleet_core::RequestId,
        decision: fleet_core::event::Decision,
    ) -> Result<(), HarnessError> {
        self.inner.respond(request, decision).await
    }
    async fn close(&self, mode: CloseMode) -> Result<fleet_core::model::NativeRef, HarnessError> {
        self.inner.close(mode).await
    }
    async fn apply_plugins(&self, set: PluginSet) -> Result<(), HarnessError> {
        // Claude has this exact restriction: plugin roots can reload only
        // while the MCP specs remain identical to the admitted set.
        if self.mcp != set.mcp_servers {
            return Err(HarnessError::Unsupported("MCP changed"));
        }
        self.inner.apply_plugins(set).await
    }
}

struct Rig {
    kernel: Arc<Kernel>,
    log: OpenLog,
    cwd: PathBuf,
    temp: TempDir,
}

async fn rig() -> Rig {
    let temp = TempDir::new().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    std::fs::create_dir_all(&cwd).unwrap();
    let config = DaemonConfig {
        limits: Limits {
            idle_park_after: Duration::from_secs(3600),
            ..Limits::default()
        }
        .into(),
        fetch_interval: Duration::from_hours(24),
        ..DaemonConfig::default()
    };
    let log = OpenLog::default();
    let drivers = DriverRegistry::new().with(Arc::new(RecordingFake {
        fake: FakeDriver::default(),
        log: log.clone(),
    }));
    let kernel = fleet_daemon::test_support::open(
        Paths::new(root.join("fleet")),
        config,
        drivers,
        Supervisor::new(),
    )
    .await
    .unwrap();
    Rig {
        kernel,
        log,
        cwd,
        temp,
    }
}

impl Rig {
    async fn create_session(&self, name: &McpServerName) -> Session {
        self.kernel
            .sessions
            .create(
                &RequestCtx::internal(),
                CreateSession {
                    labels: fleet_core::session_labels::SessionLabels::default(),
                    select: None,
                    speed: None,
                    mcp_servers: Some(vec![name.as_str().into()]),
                    harness: HarnessRef {
                        kind: HarnessKind::Fake,
                        agent: Some("fake".into()),
                    },
                    worktree: None,
                    cwd: Some(self.cwd.clone()),
                    model: None,
                    reasoning_effort: None,
                    permission_mode: None,
                    endpoint: None,
                    title: None,
                    initial_prompt: None,
                    no_endpoint: false,
                    disable_native_subagents: None,
                    plugins: Some(Vec::new()),
                    disabled_skills: Vec::new(),
                },
            )
            .await
            .unwrap()
    }

    fn subscribe(&self) -> Subscription {
        self.kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .unwrap()
    }

    fn subscribe_catalogs(&self) -> Subscription {
        self.kernel
            .bus()
            .subscribe(
                SubscriptionFilter {
                    include_catalogs: true,
                    ..SubscriptionFilter::default()
                },
                None,
            )
            .unwrap()
    }
}

fn oauth_server(
    name: McpServerName,
    url: String,
    header_file: &std::path::Path,
) -> McpServerConfig {
    McpServerConfig {
        name,
        description: None,
        transport: McpServerTransport::Http {
            url,
            headers: vec![(
                "X-Extra".into(),
                SecretSlot::Ref(SecretRef(format!("file:{}", header_file.display()).into())),
            )],
        },
        auth: McpAuth::OAuth {
            scopes: vec!["mcp:read".into()],
            client_id: Some("fleet-stub-client".into()),
            client_secret: SecretSlot::Unset,
            callback: None,
        },
        source: McpServerSource::User,
    }
}

fn private_header_file(temp: &TempDir) -> PathBuf {
    let path = temp.path().join("extra-header");
    std::fs::write(&path, "private-extra-header\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    path
}

fn private_client_secret_file(temp: &TempDir) -> PathBuf {
    let path = temp.path().join("client-secret");
    std::fs::write(&path, CLIENT_SECRET_MARKER).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    path
}

pub(super) async fn signed_in_claude_http(kernel: &Kernel, temp: &TempDir) -> OAuthStub {
    let stub = OAuthStub::start().await;
    let name = "docs".parse::<McpServerName>().unwrap();
    let config = oauth_server(name.clone(), stub.url("/mcp"), &private_header_file(temp));
    kernel.deps.mcp_servers.put(config, None).await.unwrap();
    sign_in(kernel, name).await;
    stub
}

async fn signed_in_docs(rig: &Rig, stub: &OAuthStub) -> McpServerName {
    let header_file = private_header_file(&rig.temp);
    let name = "docs".parse::<McpServerName>().unwrap();
    let entry = rig
        .kernel
        .deps
        .mcp_servers
        .put(
            oauth_server(name.clone(), stub.url("/mcp"), &header_file),
            None,
        )
        .await
        .unwrap();
    assert!(matches!(entry.auth_state, McpAuthState::SignedOut { .. }));
    sign_in(&rig.kernel, name.clone()).await;
    name
}

async fn complete_sign_in(kernel: &Kernel, name: McpServerName) -> (ResponseBody, String) {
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
    let mut public_output = format!("{started:?}");
    let query = started.authorize_url.split_once('?').unwrap().1;
    let state = query
        .split('&')
        .find_map(|field| field.strip_prefix("state="))
        .unwrap();
    let redirect = started.redirect_uri.parse::<http::Uri>().unwrap();
    let authority = redirect.authority().unwrap().as_str();
    let path = format!("{}?code=stub-code&state={state}", redirect.path());
    let mut callback = TcpStream::connect(authority).await.unwrap();
    callback
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), callback.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    let callback_response = String::from_utf8_lossy(&response);
    public_output.push_str(&callback_response);

    let result = kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::WaitMcpSignIn {
                attempt: started.attempt,
            },
        )
        .await
        .unwrap();
    let _ = write!(public_output, "{result:?}");
    (result, public_output)
}

async fn sign_in(kernel: &Kernel, name: McpServerName) {
    let (result, _) = complete_sign_in(kernel, name).await;
    assert!(matches!(
        result,
        ResponseBody::McpSignInResult(McpSignInResult::SignedIn { .. })
    ));
}

async fn persisted_catalog_and_kv(kernel: &Kernel) -> Vec<String> {
    kernel
        .deps
        .store
        .read(|conn| -> fleet_store::Result<Vec<String>> {
            let mut values = Vec::new();
            let mut statement = conn.prepare("SELECT data FROM mcp_servers")?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                values.push(row.get::<_, String>(0)?);
            }

            let mut statement = conn.prepare("SELECT key, value FROM kv")?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let key: String = row.get(0)?;
                let bytes: Vec<u8> = row.get(1)?;
                values.push(format!("{key}:{}", String::from_utf8_lossy(&bytes)));
            }
            Ok(values)
        })
        .await
        .unwrap()
}

async fn drain_events(sub: &mut Subscription) -> String {
    let mut output = Vec::new();
    loop {
        match tokio::time::timeout(Duration::from_millis(25), sub.next()).await {
            Ok(Some(Delivery::Event(event))) => output.push(format!("{:?}", event.body)),
            Ok(Some(Delivery::Deltas { items, .. })) => output.push(format!("{items:?}")),
            Ok(Some(Delivery::Lagged)) => panic!("event subscription lagged"),
            Ok(None) | Err(_) => break,
        }
    }
    output.join("\n")
}

fn harness_spec_text(spec: &SessionSpec) -> String {
    let mcp_servers = spec
        .mcp_servers
        .iter()
        .map(|spec| {
            let transport = match &spec.transport {
                McpTransport::Http { url, headers } => format!("{url} {headers:?}"),
                McpTransport::Stdio { command, args, env } => {
                    format!("{command} {args:?} {env:?}")
                }
            };
            format!("{} {transport}", spec.name)
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!("{:?}\n{:?}\n{mcp_servers}", spec, spec.env)
}

fn assert_no_sensitive_markers(surface: &str, value: &str) {
    for marker in [
        "provider-access-1",
        "provider-refresh-1",
        "provider-access-2",
        "provider-refresh-2",
        CLIENT_SECRET_MARKER,
    ] {
        assert!(
            !value.contains(marker),
            "sensitive value appeared in {surface}"
        );
    }
}

fn http_spec(specs: &[McpServerSpec]) -> (String, Vec<(String, String)>) {
    let spec = specs.iter().find(|spec| spec.name == "docs").unwrap();
    let McpTransport::Http { url, headers } = &spec.transport else {
        panic!("OAuth MCP server should use HTTP")
    };
    (url.clone(), headers.clone())
}

async fn request(url: &str, headers: &[(String, String)]) -> (StatusCode, Bytes) {
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let mut builder = Request::builder().method(Method::POST).uri(url);
    for (name, value) in headers {
        builder = builder.header(name, value);
    }
    builder = builder.header(http::header::CONTENT_TYPE, "application/json");
    let request = builder
        .body(Full::new(Bytes::from_static(
            b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\"}",
        )))
        .unwrap();
    let response = client.request(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, bytes)
}

fn route_token(headers: &[(String, String)]) -> &str {
    let value = headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
        .map(|(_, value)| value.as_str())
        .unwrap();
    value.strip_prefix("Bearer ").unwrap()
}

async fn callback_round_trip(url: &str, headers: &[(String, String)]) -> (StatusCode, Bytes) {
    request(url, headers).await
}

async fn wait_for_refreshed_token(
    kernel: &Kernel,
    name: &McpServerName,
    stub: &OAuthStub,
    previous_expiry: Option<fleet_core::Timestamp>,
) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let entry = kernel.deps.mcp_servers.get(name).await.unwrap();
            let expiry_changed = matches!(
                &entry.auth_state,
                McpAuthState::SignedIn { expires_at, .. }
                    if expires_at.as_ref() != previous_expiry.as_ref()
            );
            if stub.issued() == 2 && stub.refresh_requests() == 1 && expiry_changed {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

async fn wait_for_refresh_refused(kernel: &Kernel, name: &McpServerName) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let entry = kernel.deps.mcp_servers.get(name).await.unwrap();
            if matches!(
                entry.auth_state,
                McpAuthState::SignedOut {
                    reason: Some(SignOutReason::RefreshRefused)
                }
            ) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

async fn wait_for_plugin_pending(kernel: &Kernel, session: fleet_core::SessionId) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let plugins = kernel.sessions.plugins(session).await.unwrap();
            if plugins.pending {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

async fn wait_for_sign_in_notice(sub: &mut Subscription) -> String {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let delivery = sub.next().await.unwrap();
            match delivery {
                Delivery::Event(event) => {
                    if let EventBody::Session { event, .. } = &*event.body
                        && let EventKind::Notice { notice } = &event.kind
                        && notice.code == "mcp_server_needs_sign_in"
                    {
                        return notice.message.clone();
                    }
                }
                Delivery::Deltas { .. } => {}
                Delivery::Lagged => panic!("subscription lagged"),
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_injection_is_bound_to_the_exact_url_and_route_lives_with_admission() {
    let stub = OAuthStub::start().await;
    let rig = rig().await;
    let header_file = rig.temp.path().join("extra-header");
    std::fs::write(&header_file, "private-extra-header\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&header_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    let name = "docs".parse::<McpServerName>().unwrap();
    let entry = rig
        .kernel
        .deps
        .mcp_servers
        .put(
            oauth_server(name.clone(), stub.url("/mcp"), &header_file),
            None,
        )
        .await
        .unwrap();
    assert!(matches!(
        entry.auth_state,
        fleet_core::mcp_servers::McpAuthState::SignedOut { .. }
    ));
    sign_in(&rig.kernel, name.clone()).await;

    let first_session = rig.create_session(&name).await;
    let first_opens = rig.log.opened();
    let (old_route, old_headers) = http_spec(&first_opens[0].mcp_servers);
    assert_eq!(old_headers.len(), 1);
    assert_eq!(old_headers[0].0.to_ascii_lowercase(), "authorization");
    assert!(!old_route.contains("provider-access-"));
    assert!(!format!("{old_route}{old_headers:?}").contains("private-extra-header"));
    assert!(!format!("{old_route}{old_headers:?}").contains("provider-access-"));
    assert!(!route_token(&old_headers).starts_with("provider-access-"));

    let (status, _) = callback_round_trip(&old_route, &old_headers).await;
    assert_eq!(status, StatusCode::OK);
    let seen = stub.seen();
    assert!(seen.iter().any(|request| {
        request.path == "/mcp"
            && request.authorization.as_deref() == Some("Bearer provider-access-1")
            && request.extra.as_deref() == Some("private-extra-header")
    }));

    let raw = rig.kernel.deps.mcp_servers.get(&name).await.unwrap();
    let mut changed = raw.config;
    let McpServerTransport::Http { url, .. } = &mut changed.transport else {
        panic!("test config must use HTTP")
    };
    *url = stub.url("/other-mcp");
    rig.kernel
        .deps
        .mcp_servers
        .put(changed, Some(raw.revision))
        .await
        .unwrap();
    sign_in(&rig.kernel, name.clone()).await;

    let seen_before_old_request = stub.seen().len();
    let (status, body) = callback_round_trip(&old_route, &old_headers).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(String::from_utf8_lossy(&body).contains("fleet mcp-server login docs"));
    assert_eq!(stub.seen().len(), seen_before_old_request);

    let second_session = rig.create_session(&name).await;
    let second_opens = rig.log.opened();
    let (new_route, new_headers) = http_spec(&second_opens[1].mcp_servers);
    assert_eq!(new_headers.len(), 1);
    assert!(!format!("{new_route}{new_headers:?}").contains("private-extra-header"));
    assert!(!format!("{new_route}{new_headers:?}").contains("provider-access-"));
    let (status, _) = callback_round_trip(&new_route, &new_headers).await;
    assert_eq!(status, StatusCode::OK);
    assert!(stub.seen().iter().any(|request| {
        request.path == "/other-mcp"
            && request.authorization.as_deref() == Some("Bearer provider-access-2")
            && request.extra.as_deref() == Some("private-extra-header")
    }));

    rig.kernel.sessions.park(first_session.id).await.unwrap();
    let (status, _) = callback_round_trip(&old_route, &old_headers).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    rig.kernel.sessions.park(second_session.id).await.unwrap();
    let (status, _) = callback_round_trip(&new_route, &new_headers).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oauth_refresh_reuses_route_without_marking_session_pending_or_reopening() {
    let stub = OAuthStub::start().await;
    let rig = rig().await;
    let name = signed_in_docs(&rig, &stub).await;
    let session = rig.create_session(&name).await;
    let initial_opens = rig.log.opened();
    let (route_url, route_headers) = http_spec(&initial_opens[0].mcp_servers);
    let initial_plugins = rig.kernel.sessions.plugins(session.id).await.unwrap();
    assert!(!initial_plugins.pending);
    assert_eq!(initial_opens.len(), 1);

    let initial_entry = rig.kernel.deps.mcp_servers.get(&name).await.unwrap();
    let previous_expiry = match initial_entry.auth_state {
        McpAuthState::SignedIn { expires_at, .. } => expires_at,
        state => panic!("expected signed-in OAuth state, got {state:?}"),
    };
    stub.reject_generation(1);
    let (status, _) = callback_round_trip(&route_url, &route_headers).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(stub.seen().iter().any(|request| {
        request.path == "/mcp"
            && request.authorization.as_deref() == Some("Bearer provider-access-1")
            && request.extra.as_deref() == Some("private-extra-header")
    }));

    wait_for_refreshed_token(&rig.kernel, &name, &stub, previous_expiry).await;
    let (status, _) = callback_round_trip(&route_url, &route_headers).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(stub.issued(), 2);
    assert_eq!(stub.refresh_requests(), 1);
    assert!(stub.seen().iter().any(|request| {
        request.path == "/mcp"
            && request.authorization.as_deref() == Some("Bearer provider-access-2")
            && request.extra.as_deref() == Some("private-extra-header")
    }));

    let final_plugins = rig.kernel.sessions.plugins(session.id).await.unwrap();
    assert!(!final_plugins.pending);
    assert_eq!(final_plugins.generation, initial_plugins.generation);
    let final_opens = rig.log.opened();
    assert_eq!(final_opens.len(), 1, "refresh must not reopen the harness");
    assert!(
        http_spec(&final_opens[0].mcp_servers) == (route_url, route_headers),
        "refresh must retain the admitted route configuration"
    );
    rig.kernel.sessions.park(session.id).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejected_refresh_marks_existing_session_pending_and_new_session_needs_sign_in() {
    let stub = OAuthStub::start().await;
    let rig = rig().await;
    let name = signed_in_docs(&rig, &stub).await;
    let existing = rig.create_session(&name).await;
    let (route_url, route_headers) = http_spec(&rig.log.opened()[0].mcp_servers);
    assert!(
        !rig.kernel
            .sessions
            .plugins(existing.id)
            .await
            .unwrap()
            .pending
    );

    stub.reject_generation(1);
    stub.refuse_refresh();
    let (status, _) = callback_round_trip(&route_url, &route_headers).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    wait_for_refresh_refused(&rig.kernel, &name).await;
    assert_eq!(stub.issued(), 1);
    assert_eq!(stub.refresh_requests(), 1);
    let entry = rig.kernel.deps.mcp_servers.get(&name).await.unwrap();
    assert!(matches!(
        entry.auth_state,
        McpAuthState::SignedOut {
            reason: Some(SignOutReason::RefreshRefused)
        }
    ));
    wait_for_plugin_pending(&rig.kernel, existing.id).await;

    let mut events = rig.subscribe();
    let new_session = rig.create_session(&name).await;
    let new_plugins = rig.kernel.sessions.plugins(new_session.id).await.unwrap();
    assert_eq!(new_plugins.selection.mcp_servers, ["docs"]);
    assert!(!new_plugins.pending);
    let opens = rig.log.opened();
    assert_eq!(opens.len(), 2);
    assert!(
        opens[1].mcp_servers.is_empty(),
        "signed-out OAuth server must be skipped"
    );
    let notice = wait_for_sign_in_notice(&mut events).await;
    assert!(notice.contains("fleet mcp-server login docs"));

    rig.kernel.sessions.park(existing.id).await.unwrap();
    rig.kernel.sessions.park(new_session.id).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repeated_sign_in_reopens_even_when_the_harness_supports_live_plugin_apply() {
    let stub = OAuthStub::start().await;
    let rig = rig().await;
    let name = signed_in_docs(&rig, &stub).await;
    let session = rig.create_session(&name).await;
    let initial_opens = rig.log.opened();
    let (old_route, old_headers) = http_spec(&initial_opens[0].mcp_servers);
    assert_eq!(initial_opens.len(), 1);

    // A second sign-in without signing out represents a new upstream account
    // identity, even when both tokens target the same configured URL.
    sign_in(&rig.kernel, name.clone()).await;
    wait_for_plugin_pending(&rig.kernel, session.id).await;
    assert!(
        rig.kernel
            .sessions
            .plugins(session.id)
            .await
            .unwrap()
            .pending
    );

    let turn = rig
        .kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("continue"),
        )
        .await
        .unwrap();
    wait::turn_ended(&rig.kernel, session.id, turn).await;

    let reopened = rig.log.opened();
    assert_eq!(
        reopened.len(),
        2,
        "a changed OAuth sign-in identity must reopen the harness"
    );
    let (new_route, new_headers) = http_spec(&reopened[1].mcp_servers);
    assert_ne!(new_route, old_route);
    assert!(
        route_token(&new_headers) != route_token(&old_headers),
        "a reopened harness must receive the new route credential"
    );
    assert_eq!(new_headers.len(), 1);
    assert_eq!(new_headers[0].0.to_ascii_lowercase(), "authorization");
    let (status, _) = callback_round_trip(&new_route, &new_headers).await;
    assert_eq!(status, StatusCode::OK);
    assert!(stub.seen().iter().any(|request| {
        request.path == "/mcp"
            && request.authorization.as_deref() == Some("Bearer provider-access-2")
    }));
    assert!(
        !rig.kernel
            .sessions
            .plugins(session.id)
            .await
            .unwrap()
            .pending
    );

    let (status, _) = callback_round_trip(&old_route, &old_headers).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    rig.kernel.sessions.park(session.id).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn configured_client_secret_is_used_and_never_leaks_from_public_or_persisted_surfaces() {
    let trace = crate::logs();
    let stub = OAuthStub::start().await;
    let rig = rig().await;
    let mut events = rig.subscribe_catalogs();
    let secret_file = private_client_secret_file(&rig.temp);
    let header_file = private_header_file(&rig.temp);
    let name = "docs".parse::<McpServerName>().unwrap();
    let mut config = oauth_server(name.clone(), stub.url("/mcp"), &header_file);
    let McpAuth::OAuth { client_secret, .. } = &mut config.auth else {
        panic!("test config must use OAuth")
    };
    *client_secret = SecretSlot::Ref(SecretRef(format!("file:{}", secret_file.display()).into()));
    rig.kernel.deps.mcp_servers.put(config, None).await.unwrap();

    let (signed_in, first_public_output) = complete_sign_in(&rig.kernel, name.clone()).await;
    assert!(matches!(
        signed_in,
        ResponseBody::McpSignInResult(McpSignInResult::SignedIn { .. })
    ));
    let expected_client_auth = format!(
        "Basic {}",
        BASE64.encode(format!("fleet-stub-client:{CLIENT_SECRET_MARKER}").as_bytes())
    );
    let requests = stub.token_requests();
    assert!(!requests.is_empty());
    assert!(
        requests.iter().all(|request| {
            request.authorization.as_deref() == Some(expected_client_auth.as_str())
                && !request.body.contains(CLIENT_SECRET_MARKER)
        }),
        "token endpoint must receive the configured Basic client authentication"
    );

    let session = rig.create_session(&name).await;
    let specs = rig.log.opened();
    assert_eq!(specs.len(), 1);
    let recorded_spec = harness_spec_text(&specs[0]);

    // The provider deliberately echoes the client secret in its error body.
    // Public results, callback output, and tracing must discard that body.
    stub.fail_next_exchange();
    let (failed, second_public_output) = complete_sign_in(&rig.kernel, name.clone()).await;
    assert!(matches!(
        failed,
        ResponseBody::McpSignInResult(McpSignInResult::ExchangeFailed { .. })
    ));

    let persisted = persisted_catalog_and_kv(&rig.kernel).await;
    let event_output = drain_events(&mut events).await;
    tracing::info!(target: "mcp_oauth_injection", "trace capture active");
    let trace_output = String::from_utf8(trace.0.lock().clone()).unwrap();
    assert!(
        trace_output.contains("trace capture active"),
        "the tracing scan must observe the installed capture layer"
    );
    let public_output = format!("{first_public_output}\n{second_public_output}");
    for (label, surface) in [
        ("mcp_servers table and kv", persisted.join("\n")),
        ("events", event_output),
        ("captured tracing", trace_output),
        ("public sign-in results", public_output),
        ("recorded harness specification", recorded_spec),
    ] {
        assert_no_sensitive_markers(label, &surface);
    }
    rig.kernel.sessions.park(session.id).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn login_retry_keeps_installed_grant_injected_through_cancel_and_denial() {
    let stub = OAuthStub::start().await;
    let rig = rig().await;
    let name = signed_in_docs(&rig, &stub).await;
    for denied in [false, true] {
        let started = match rig
            .kernel
            .handle(
                &RequestCtx::internal(),
                RequestBody::StartMcpSignIn { name: name.clone() },
            )
            .await
            .unwrap()
        {
            ResponseBody::McpSignInStarted(started) => started,
            response => panic!("unexpected response: {response:?}"),
        };
        let entry = rig.kernel.deps.mcp_servers.get(&name).await.unwrap();
        assert!(
            entry.auth_state.is_signed_in(),
            "a retry hid the working grant"
        );
        let session = rig.create_session(&name).await;
        let opens = rig.log.opened();
        let (url, headers) = http_spec(&opens.last().unwrap().mcp_servers);
        assert_eq!(callback_round_trip(&url, &headers).await.0, StatusCode::OK);
        if denied {
            let state = started
                .authorize_url
                .split('&')
                .find_map(|part| part.strip_prefix("state="))
                .unwrap();
            let callback = format!("{}?error=access_denied&state={state}", started.redirect_uri);
            assert_eq!(
                rig.kernel
                    .handle(
                        &RequestCtx::internal(),
                        RequestBody::FinishMcpSignIn {
                            attempt: started.attempt,
                            callback_url: callback
                        }
                    )
                    .await
                    .unwrap(),
                ResponseBody::McpSignInResult(McpSignInResult::Denied)
            );
        } else {
            rig.kernel
                .handle(
                    &RequestCtx::internal(),
                    RequestBody::CancelMcpSignIn {
                        attempt: started.attempt,
                    },
                )
                .await
                .unwrap();
        }
        assert!(
            rig.kernel
                .deps
                .mcp_servers
                .get(&name)
                .await
                .unwrap()
                .auth_state
                .is_signed_in()
        );
        assert_eq!(callback_round_trip(&url, &headers).await.0, StatusCode::OK);
        assert!(
            !rig.kernel
                .sessions
                .plugins(session.id)
                .await
                .unwrap()
                .pending,
            "a retry that preserved the installed state must not displace the session's MCP set"
        );
        rig.kernel.sessions.park(session.id).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plugin_only_change_reuses_oauth_route_without_restarting_harness() {
    let stub = OAuthStub::start().await;
    let rig = rig().await;
    let name = signed_in_docs(&rig, &stub).await;
    let session = rig.create_session(&name).await;
    let original = rig.log.opened()[0].mcp_servers.clone();
    let fixture = rig.temp.path().join("skills-only-plugin");
    std::fs::create_dir_all(fixture.join(".claude-plugin")).unwrap();
    std::fs::create_dir_all(fixture.join("skills/ping")).unwrap();
    std::fs::write(
        fixture.join(".claude-plugin/plugin.json"),
        r#"{"name":"skills-only","version":"1.0.0"}"#,
    )
    .unwrap();
    std::fs::write(
        fixture.join("skills/ping/SKILL.md"),
        "---\nname: ping\ndescription: Return pong.\n---\nReturn pong.\n",
    )
    .unwrap();
    let plugin = rig
        .kernel
        .deps
        .plugins
        .add(fleet_core::plugins::PluginSource::Path {
            path: fixture,
            root: None,
        })
        .await
        .unwrap()
        .0;
    rig.kernel
        .sessions
        .change_plugins(
            session.id,
            fleet_daemon::plugins::SelectionChange::ReplaceKeepingMcp {
                selection: fleet_core::plugins::PluginSelection {
                    enabled: vec![plugin.name],
                    ..Default::default()
                },
                mcp_servers: None,
            },
        )
        .await
        .unwrap();
    let turn = rig
        .kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("continue"),
        )
        .await
        .unwrap();
    wait::turn_ended(&rig.kernel, session.id, turn).await;
    assert_eq!(
        rig.log.opened().len(),
        1,
        "plugin-only change restarted the harness because its OAuth spec changed"
    );
    assert!(
        !rig.kernel
            .sessions
            .plugins(session.id)
            .await
            .unwrap()
            .pending
    );
    let (url, headers) = http_spec(&original);
    assert_eq!(
        callback_round_trip(&url, &headers).await.0,
        StatusCode::OK,
        "admitted route must stay registered"
    );
    rig.kernel.sessions.park(session.id).await.unwrap();
}

async fn start_kernel_sign_in(
    kernel: &Kernel,
    name: McpServerName,
) -> fleet_core::mcp_servers::McpSignInStarted {
    match kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::StartMcpSignIn { name },
        )
        .await
        .unwrap()
    {
        ResponseBody::McpSignInStarted(started) => started,
        response => panic!("unexpected start response: {response:?}"),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn kernel_shutdown_closes_oauth_listener_waiters_and_refresh_scheduler() {
    let stub = OAuthStub::start().await;
    let rig = rig().await;
    let _signed_in = signed_in_docs(&rig, &stub).await;
    let pending: McpServerName = "shutdown-pending".parse().unwrap();
    rig.kernel
        .deps
        .mcp_servers
        .put(
            oauth_server(
                pending.clone(),
                stub.url("/mcp"),
                &private_header_file(&rig.temp),
            ),
            None,
        )
        .await
        .unwrap();
    let started = start_kernel_sign_in(&rig.kernel, pending).await;
    let redirect: http::Uri = started.redirect_uri.parse().unwrap();
    let authority = redirect.authority().unwrap().as_str().to_owned();
    let waiter = tokio::spawn({
        let kernel = Arc::clone(&rig.kernel);
        async move {
            kernel
                .handle(
                    &RequestCtx::internal(),
                    RequestBody::WaitMcpSignIn {
                        attempt: started.attempt,
                    },
                )
                .await
        }
    });
    tokio::task::yield_now().await;
    rig.kernel.shutdown().await;
    let result = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .unwrap_or_else(|_| panic!("kernel shutdown stranded an OAuth waiter"))
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            result,
            ResponseBody::McpSignInResult(McpSignInResult::Cancelled)
        ),
        "{result:?}"
    );
    super::until_real("shutdown callback listener closed", async || {
        TcpStream::connect(&authority).await.is_err()
    })
    .await;
    assert!(
        TcpStream::connect(&authority).await.is_err(),
        "shutdown left the callback listener bound"
    );
    let before = stub.refresh_requests();
    // Stop Tokio's auto-advance while local network I/O drains, then cross
    // the original 80% refresh deadline without waiting an hour on the host.
    tokio::time::pause();
    let busy = tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    });
    tokio::time::advance(Duration::from_mins(50)).await;
    for _ in 0..2000 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        stub.refresh_requests(),
        before,
        "OAuth refresh traffic continued after kernel shutdown"
    );
    busy.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_kernel_sign_in_wait_does_not_cancel_the_attempt() {
    let stub = OAuthStub::start().await;
    let rig = rig().await;
    let name: McpServerName = "cancel-wait".parse().unwrap();
    rig.kernel
        .deps
        .mcp_servers
        .put(
            oauth_server(
                name.clone(),
                stub.url("/mcp"),
                &private_header_file(&rig.temp),
            ),
            None,
        )
        .await
        .unwrap();
    let started = start_kernel_sign_in(&rig.kernel, name).await;
    let ctx = RequestCtx::internal();
    let cancel = ctx.cancel.clone();
    let waiter = tokio::spawn({
        let kernel = Arc::clone(&rig.kernel);
        async move {
            kernel
                .handle(
                    &ctx,
                    RequestBody::WaitMcpSignIn {
                        attempt: started.attempt,
                    },
                )
                .await
        }
    });
    cancel.cancel();
    let error = tokio::time::timeout(Duration::from_secs(2), waiter)
        .await
        .unwrap_or_else(|_| panic!("cancelled client left its OAuth wait running"))
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, fleet_protocol::ErrorCode::Unavailable);
    let query = started.authorize_url.split_once('?').unwrap().1;
    let state = query
        .split('&')
        .find_map(|s| s.strip_prefix("state="))
        .unwrap();
    let response = rig
        .kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::FinishMcpSignIn {
                attempt: started.attempt,
                callback_url: format!("{}?code=stub-code&state={state}", started.redirect_uri),
            },
        )
        .await
        .unwrap();
    assert!(
        matches!(
            response,
            ResponseBody::McpSignInResult(McpSignInResult::SignedIn { .. })
        ),
        "{response:?}"
    );
    rig.kernel.shutdown().await;
}
