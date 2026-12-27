//! The account-proxy connection (`set/test/remove/get_account_proxy`) through
//! the daemon kernel, against a raw-TCP fake `CLIProxyAPI`.
//!
//! The fake counts every request and records the request line and the
//! `Authorization` header, so the tests can say what the check sent (one
//! `GET /v1/models`, a bearer only for a key reference, never a retry). Key
//! references are `file:` references to 0600 files: the daemon reads `env:`
//! references from its own process environment, and setting one here would
//! need `unsafe`.

#![cfg(unix)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::io;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use fleet_core::capabilities::ModelInfo;
use fleet_core::endpoint::{
    EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia, SecretRef,
};
use fleet_core::model::HarnessKind;
use fleet_core::{Capabilities, EndpointId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::endpoints::{
    AccountProxyConfig, EndpointConfig, RoutingConfig, config_profile_id,
};
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths, ServiceError};
use fleet_harness::fake::FakeDriver;
use fleet_harness::{EventSink, HarnessDriver, HarnessError, HarnessSession, SessionSpec};
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{Catalog, EventBody, SubscriptionFilter};
use fleet_protocol::request::RequestBody;
use fleet_protocol::response::ResponseBody;
use fleet_protocol::routing::{
    AccountProxy, AccountProxyResult, EndpointInfo, EndpointSource, ProxyFailure,
};
use parking_lot::Mutex;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tracing_subscriber::fmt::MakeWriter;

/// Key values are fake and obvious; the secret-hygiene test greps for them.
const KEY: &str = "cpa-test-key-0123456789";

// ---- fake CLIProxyAPI --------------------------------------------------------

/// What the fake answers to `GET /v1/models`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    /// 200 with a model list and `X-CPA-VERSION`.
    Models,
    /// 200 with a model list, no version header.
    ModelsNoVersion,
    /// 401 `{"error":"Invalid API key"}`.
    Unauthorized,
    /// 403, the address ban text.
    Banned,
    /// 404 plain text: not a proxy.
    NotFound,
    /// 500.
    ServerError,
    /// Accept, read the request, never answer.
    Hang,
}

#[derive(Clone, Debug)]
struct Seen {
    request_line: String,
    authorization: Option<String>,
}

struct FakeState {
    mode: Mutex<Mode>,
    body: Mutex<String>,
    seen: Mutex<Vec<Seen>>,
}

struct Fake {
    addr: SocketAddr,
    state: Arc<FakeState>,
    accept: JoinHandle<()>,
}

fn model_body(models: &[(&str, Option<&str>)]) -> String {
    let data: Vec<_> = models
        .iter()
        .map(|(id, owner)| match owner {
            Some(owner) => serde_json::json!({"id": id, "object": "model", "owned_by": owner}),
            None => serde_json::json!({"id": id, "object": "model"}),
        })
        .collect();
    serde_json::json!({"object": "list", "data": data}).to_string()
}

/// The default list: one model the Claude driver also has (`claude-own`, no
/// owner), so deduplication is visible.
const DEFAULT_MODELS: &[(&str, Option<&str>)] = &[
    ("claude-sonnet-x", Some("anthropic")),
    ("gpt-x", Some("openai")),
    ("claude-own", None),
];

impl Fake {
    async fn start(mode: Mode) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(FakeState {
            mode: Mutex::new(mode),
            body: Mutex::new(model_body(DEFAULT_MODELS)),
            seen: Mutex::default(),
        });
        let accept = tokio::spawn({
            let state = Arc::clone(&state);
            async move {
                while let Ok((stream, _)) = listener.accept().await {
                    let state = Arc::clone(&state);
                    tokio::spawn(async move {
                        let _ = serve(stream, &state).await;
                    });
                }
            }
        });
        Self {
            addr,
            state,
            accept,
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn mode(&self, mode: Mode) {
        *self.state.mode.lock() = mode;
    }

    fn set_models(&self, models: &[(&str, Option<&str>)]) {
        *self.state.body.lock() = model_body(models);
    }

    fn seen(&self) -> Vec<Seen> {
        self.state.seen.lock().clone()
    }

    fn count(&self) -> usize {
        self.state.seen.lock().len()
    }

    /// Closes the listener (and waits until it is closed).
    async fn stop(self) {
        self.accept.abort();
        let _ = self.accept.await;
    }
}

async fn serve(mut stream: TcpStream, state: &FakeState) -> io::Result<()> {
    let mut buf = Vec::new();
    loop {
        let mut chunk = [0u8; 4096];
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Ok(());
        }
        if buf.is_empty() && chunk[0] == 0x16 {
            // A TLS hello at a plain port (it has no blank line to wait for):
            // answer in plain text, which fails the client's handshake.
            stream
                .write_all(
                    b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                )
                .await?;
            return stream.shutdown().await;
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
    }
    let head = String::from_utf8_lossy(&buf).into_owned();
    let mut lines = head.lines();
    let request_line = lines.next().unwrap_or_default().to_owned();
    let authorization = lines.find_map(|l| {
        let (name, value) = l.split_once(':')?;
        name.trim()
            .eq_ignore_ascii_case("authorization")
            .then(|| value.trim().to_owned())
    });
    state.seen.lock().push(Seen {
        request_line,
        authorization,
    });
    let mode = *state.mode.lock();
    let (status, version, content_type, body) = match mode {
        Mode::Hang => {
            tokio::time::sleep(Duration::from_secs(120)).await;
            return Ok(());
        }
        Mode::Models => (200, true, "application/json", state.body.lock().clone()),
        Mode::ModelsNoVersion => (200, false, "application/json", state.body.lock().clone()),
        Mode::Unauthorized => (
            401,
            true,
            "application/json",
            r#"{"error":"Invalid API key"}"#.to_owned(),
        ),
        Mode::Banned => (
            403,
            false,
            "text/plain",
            "IP banned due to too many failed attempts. Try again in 30m0s".to_owned(),
        ),
        Mode::NotFound => (404, false, "text/plain", "404 page not found".to_owned()),
        Mode::ServerError => (500, false, "text/plain", String::new()),
    };
    let version = if version {
        "x-cpa-version: 8.0.27\r\n"
    } else {
        ""
    };
    let reply = format!(
        "HTTP/1.1 {status} X\r\n{version}content-type: {content_type}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(reply.as_bytes()).await?;
    stream.shutdown().await
}

// ---- drivers that report a given family -----------------------------------------

/// A fake harness that says it is `kind` and offers one model of its own.
struct KindDriver {
    kind: HarnessKind,
    own: &'static str,
    inner: FakeDriver,
}

impl KindDriver {
    fn new(kind: HarnessKind, own: &'static str) -> Arc<Self> {
        Arc::new(Self {
            kind,
            own,
            inner: FakeDriver::default(),
        })
    }
}

#[async_trait]
impl HarnessDriver for KindDriver {
    fn kind(&self) -> HarnessKind {
        self.kind
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        self.inner.capabilities(agent)
    }

    async fn models(&self, _agent: Option<&str>) -> Vec<ModelInfo> {
        vec![ModelInfo {
            is_default: true,
            ..ModelInfo::new(self.own, self.own)
        }]
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        self.inner.open(spec, sink).await
    }
}

fn drivers() -> DriverRegistry {
    DriverRegistry::new()
        .with(KindDriver::new(HarnessKind::Claude, "claude-own"))
        .with(KindDriver::new(HarnessKind::Codex, "gpt-own"))
}

// ---- rig ---------------------------------------------------------------------------

/// How long the coalescing window of catalog announcements is.
const QUIET: Duration = Duration::from_millis(30);

async fn open_kernel(home: &Path, routing: RoutingConfig) -> Arc<Kernel> {
    Kernel::open_with(
        Paths::new(home),
        DaemonConfig {
            limits: Limits {
                catalog_quiet: QUIET,
                catalog_cap: QUIET,
                ..Limits::default()
            }
            .into(),
            ..DaemonConfig::default()
        },
        drivers(),
        Supervisor::new(),
        routing,
    )
    .await
    .expect("kernel opens")
}

struct Rig {
    kernel: Arc<Kernel>,
    routing: RoutingConfig,
    home: TempDir,
    keys: TempDir,
}

async fn rig(routing: RoutingConfig) -> Rig {
    let home = TempDir::new().unwrap();
    let kernel = open_kernel(home.path(), routing.clone()).await;
    Rig {
        kernel,
        routing,
        home,
        keys: TempDir::new().unwrap(),
    }
}

/// A rig whose check gives up after `timeout`.
async fn rig_with_timeout(timeout: Duration) -> Rig {
    rig(RoutingConfig {
        proxy_check_timeout: Some(timeout),
        ..RoutingConfig::default()
    })
    .await
}

fn id_list(models: &[ModelInfo]) -> Vec<&str> {
    models.iter().map(|m| m.id.as_str()).collect()
}

impl Rig {
    /// A client key in a 0600 file, as a reference.
    fn key_file(&self, name: &str, text: &str) -> SecretRef {
        let path = self.keys.path().join(name);
        std::fs::write(&path, format!("{text}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        SecretRef(format!("file:{}", path.display()).into())
    }

    async fn call(&self, body: RequestBody) -> Result<ResponseBody, ServiceError> {
        self.kernel.handle(&RequestCtx::internal(), body).await
    }

    async fn try_set(
        &self,
        url: &str,
        key: Option<SecretRef>,
    ) -> Result<AccountProxyResult, ServiceError> {
        match self
            .call(RequestBody::SetAccountProxy {
                url: url.to_owned(),
                key,
            })
            .await?
        {
            ResponseBody::AccountProxyResult(result) => Ok(result),
            _ => panic!("expected AccountProxyResult"),
        }
    }

    async fn set(&self, url: &str, key: Option<SecretRef>) -> AccountProxyResult {
        self.try_set(url, key).await.expect("set answers")
    }

    async fn test(&self) -> Result<AccountProxyResult, ServiceError> {
        match self.call(RequestBody::TestAccountProxy).await? {
            ResponseBody::AccountProxyResult(result) => Ok(result),
            _ => panic!("expected AccountProxyResult"),
        }
    }

    async fn get(&self) -> Option<AccountProxy> {
        match self.call(RequestBody::GetAccountProxy).await.unwrap() {
            ResponseBody::AccountProxy(proxy) => proxy,
            _ => panic!("expected AccountProxy"),
        }
    }

    async fn remove(&self) -> Result<(), ServiceError> {
        match self.call(RequestBody::RemoveAccountProxy).await? {
            ResponseBody::Ok => Ok(()),
            _ => panic!("expected Ok"),
        }
    }

    /// The endpoint listing, by profile name.
    async fn endpoints(&self) -> Vec<EndpointInfo> {
        let ResponseBody::Endpoints(mut list) =
            self.call(RequestBody::ListEndpoints).await.unwrap()
        else {
            panic!("expected Endpoints")
        };
        list.sort_by(|a, b| a.profile.name.cmp(&b.profile.name));
        list
    }

    /// The model list `list_harnesses` gives `kind`.
    async fn models(&self, kind: HarnessKind) -> Vec<ModelInfo> {
        let ResponseBody::Harnesses(list) = self.call(RequestBody::ListHarnesses).await.unwrap()
        else {
            panic!("expected Harnesses")
        };
        list.into_iter()
            .find(|h| h.kind == kind)
            .unwrap_or_else(|| panic!("no {kind:?} harness"))
            .models
    }

    fn subscribe(&self) -> Subscription {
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

    /// Shuts the daemon down and opens another on the same home.
    async fn restart(&mut self) {
        self.kernel.shutdown().await;
        self.kernel = open_kernel(self.home.path(), self.routing.clone()).await;
    }
}

/// The catalog changes announced until the bus has been quiet for a while.
async fn announced(sub: &mut Subscription) -> Vec<Catalog> {
    let mut out = Vec::new();
    while let Ok(Some(delivery)) =
        tokio::time::timeout(Duration::from_millis(300), sub.next()).await
    {
        if let Delivery::Event(entry) = delivery
            && let EventBody::CatalogChanged(catalog) = &*entry.body
        {
            out.push(*catalog);
        }
    }
    out
}

/// Both of `Endpoints` and `Harnesses`, once each.
fn assert_both(changes: &[Catalog], what: &str) {
    assert_eq!(changes.len(), 2, "{what}: {changes:?}");
    assert!(changes.contains(&Catalog::Endpoints), "{what}: {changes:?}");
    assert!(changes.contains(&Catalog::Harnesses), "{what}: {changes:?}");
}

/// Sets `url` and checks it was refused for `want` and nothing was saved.
async fn assert_refused(
    rig: &Rig,
    url: &str,
    key: Option<SecretRef>,
    want: ProxyFailure,
) -> AccountProxyResult {
    let result = rig.set(url, key).await;
    assert!(!result.check.ok, "{url}: {:?}", result.check);
    assert_eq!(
        result.check.failure,
        Some(want),
        "{url}: {:?}",
        result.check
    );
    assert!(result.check.models.is_empty(), "{url}");
    assert!(
        result.check.message.is_some(),
        "{url}: failures explain themselves"
    );
    assert_eq!(result.proxy, None, "{url}");
    assert_eq!(rig.get().await, None, "{url}");
    assert!(rig.endpoints().await.is_empty(), "{url}");
    result
}

// ---- Set -----------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_checks_models_with_the_key_and_saves_the_connection() {
    let rig = rig(RoutingConfig::default()).await;
    let fake = Fake::start(Mode::Models).await;
    let key = rig.key_file("cpa.key", KEY);

    let result = rig.set(&fake.url(), Some(key.clone())).await;

    assert!(result.check.ok, "{:?}", result.check);
    assert_eq!(result.check.failure, None);
    assert_eq!(result.check.status, Some(200));
    assert_eq!(result.check.version.as_deref(), Some("8.0.27"));
    let ids: Vec<_> = result.check.models.iter().map(|m| m.id.as_str()).collect();
    assert_eq!(ids, ["claude-sonnet-x", "gpt-x", "claude-own"]);
    assert_eq!(
        result.check.models[0].owned_by.as_deref(),
        Some("anthropic")
    );
    assert_eq!(result.check.models[2].owned_by, None);

    let proxy = result.proxy.expect("saved");
    assert_eq!(proxy.name, "cpa");
    assert_eq!(proxy.url, fake.url());
    assert_eq!(proxy.key, Some(key.clone()));
    assert_eq!(proxy.source, EndpointSource::Store);
    assert_eq!(proxy.routes, [HarnessKind::Claude, HarnessKind::Codex]);
    assert_eq!(proxy.check.as_ref(), Some(&result.check));
    assert_eq!(rig.get().await, Some(proxy));

    // Exactly one request, with the bearer.
    let seen = fake.seen();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(seen[0].request_line, "GET /v1/models HTTP/1.1");
    assert_eq!(
        seen[0].authorization.as_deref(),
        Some(format!("Bearer {KEY}").as_str())
    );

    // The three profiles, derived from the name `cpa`.
    let list = rig.endpoints().await;
    let shape: Vec<_> = list
        .iter()
        .map(|e| {
            (
                e.profile.name.as_str(),
                e.profile.api,
                e.profile.base_url.clone(),
                e.default_for.clone(),
            )
        })
        .collect();
    let base = fake.url();
    assert_eq!(
        shape,
        [
            (
                "cpa-chat",
                EndpointApi::OpenAiChat,
                format!("{base}/v1"),
                vec![]
            ),
            (
                "cpa-claude",
                EndpointApi::Anthropic,
                base.clone(),
                vec![HarnessKind::Claude]
            ),
            (
                "cpa-codex",
                EndpointApi::OpenAiResponses,
                format!("{base}/v1"),
                vec![HarnessKind::Codex]
            ),
        ]
    );
    for info in &list {
        assert_eq!(
            info.connection.as_deref(),
            Some("cpa"),
            "{}",
            info.profile.name
        );
        assert_eq!(info.source, EndpointSource::Store);
        assert!(!info.shadowed);
        assert_eq!(
            info.profile.auth,
            EndpointAuth::Bearer {
                secret: key.clone()
            }
        );
        assert_eq!(info.profile.id, config_profile_id(&info.profile.name));
    }

    // The models join both routed harnesses, after the driver's own, once.
    let claude = rig.models(HarnessKind::Claude).await;
    assert_eq!(id_list(&claude), ["claude-own", "claude-sonnet-x", "gpt-x"]);
    assert!(claude[0].is_default);
    assert!(claude[1..].iter().all(|m| !m.is_default));
    assert_eq!(claude[1].description, "via account proxy (anthropic)");
    assert_eq!(claude[2].description, "via account proxy (openai)");
    let codex = rig.models(HarnessKind::Codex).await;
    assert_eq!(
        id_list(&codex),
        ["gpt-own", "claude-sonnet-x", "gpt-x", "claude-own"]
    );
    assert!(codex[0].is_default);
    assert!(codex[1..].iter().all(|m| !m.is_default));
    assert_eq!(codex[3].description, "via account proxy");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_without_a_key_sends_no_authorization() {
    let rig = rig(RoutingConfig::default()).await;
    let fake = Fake::start(Mode::Models).await;

    let result = rig.set(&fake.url(), None).await;

    assert!(result.check.ok, "{:?}", result.check);
    let proxy = result.proxy.expect("saved");
    assert_eq!(proxy.key, None);
    let seen = fake.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].authorization, None);
    assert!(
        rig.endpoints()
            .await
            .iter()
            .all(|e| e.profile.auth == EndpointAuth::None)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_normalizes_the_address() {
    let rig = rig(RoutingConfig::default()).await;
    let fake = Fake::start(Mode::Models).await;

    let result = rig.set(&format!("{}/v1/", fake.url()), None).await;

    assert!(result.check.ok, "{:?}", result.check);
    assert_eq!(result.proxy.expect("saved").url, fake.url());
    assert_eq!(rig.get().await.unwrap().url, fake.url());
    assert_eq!(fake.seen()[0].request_line, "GET /v1/models HTTP/1.1");
}

// ---- failures ----------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unusable_address_is_bad_url() {
    let rig = rig(RoutingConfig::default()).await;
    // Not http(s); plain http off the loopback (the gateway only allows it
    // for the local machine).
    for url in ["ftp://x", "http://example.com", ""] {
        assert_refused(&rig, url, None, ProxyFailure::BadUrl).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unresolvable_host_is_dns() {
    // The probe timeout also covers the name lookup, which a loaded host took
    // 4-7 s to finish for this name alone. A fast NXDOMAIN is still Dns; only a
    // lookup that runs past this bound reads as Timeout.
    let rig = rig_with_timeout(Duration::from_secs(30)).await;
    // `.invalid` never resolves (RFC 6761); plain http off-box would be BadUrl.
    assert_refused(
        &rig,
        "https://fleet-cpa-test.invalid",
        None,
        ProxyFailure::Dns,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_closed_port_is_refused() {
    let rig = rig(RoutingConfig::default()).await;
    // Bound, but it does not listen: it refuses, and nobody else gets the port.
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let port = socket.local_addr().unwrap().port();
    assert_refused(
        &rig,
        &format!("http://127.0.0.1:{port}"),
        None,
        ProxyFailure::Refused,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tls_at_a_plain_port_is_tls() {
    let rig = rig(RoutingConfig::default()).await;
    let fake = Fake::start(Mode::Models).await;
    assert_refused(
        &rig,
        &format!("https://127.0.0.1:{}", fake.addr.port()),
        None,
        ProxyFailure::Tls,
    )
    .await;
    assert_eq!(fake.count(), 0, "no HTTP request got through");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_proxy_times_out_after_the_configured_time() {
    let rig = rig_with_timeout(Duration::from_millis(300)).await;
    let fake = Fake::start(Mode::Hang).await;
    let started = std::time::Instant::now();
    let result = assert_refused(&rig, &fake.url(), None, ProxyFailure::Timeout).await;
    assert!(started.elapsed() < Duration::from_secs(10), "{result:?}");
    assert_eq!(fake.count(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unreadable_key_references_are_credentials_failures() {
    let rig = rig(RoutingConfig::default()).await;
    let fake = Fake::start(Mode::Models).await;
    let missing = rig.keys.path().join("missing.key");
    for reference in [
        "env:FLEET_TEST_CPA_KEY_DEFINITELY_UNSET".to_owned(),
        format!("file:{}", missing.display()),
    ] {
        assert_refused(
            &rig,
            &fake.url(),
            Some(SecretRef(reference.into())),
            ProxyFailure::Credentials,
        )
        .await;
    }
    assert_eq!(fake.count(), 0, "no request is made without the key");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn answers_that_are_not_a_model_list_are_classified() {
    let rig = rig(RoutingConfig::default()).await;
    let fake = Fake::start(Mode::NotFound).await;
    let key = rig.key_file("cpa.key", KEY);
    let table = [
        (Mode::NotFound, ProxyFailure::NotProxy, 404),
        (Mode::Unauthorized, ProxyFailure::Unauthorized, 401),
        (Mode::Banned, ProxyFailure::Blocked, 403),
        (Mode::ServerError, ProxyFailure::ServerError, 500),
    ];
    for (mode, failure, status) in table {
        fake.mode(mode);
        let before = fake.count();
        let result = assert_refused(&rig, &fake.url(), Some(key.clone()), failure).await;
        assert_eq!(result.check.status, Some(status), "{mode:?}");
        assert_eq!(fake.count(), before + 1, "{mode:?}: one request, no retry");
    }

    // A model list without the version header is still accepted: only an
    // answer that is neither a list nor versioned is "not a proxy".
    fake.mode(Mode::ModelsNoVersion);
    let result = rig.set(&fake.url(), Some(key)).await;
    assert!(result.check.ok, "{:?}", result.check);
    assert_eq!(result.check.version, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rejected_key_is_requested_once_and_never_retried() {
    let rig = rig(RoutingConfig::default()).await;
    let fake = Fake::start(Mode::Unauthorized).await;
    let key = rig.key_file("cpa.key", KEY);

    assert_refused(
        &rig,
        &fake.url(),
        Some(key.clone()),
        ProxyFailure::Unauthorized,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(fake.count(), 1, "nothing retried the 401");

    // Save a connection, then let the proxy start refusing the key.
    fake.mode(Mode::Models);
    assert!(rig.set(&fake.url(), Some(key)).await.check.ok);
    assert_eq!(fake.count(), 2);
    fake.mode(Mode::Unauthorized);

    let tested = rig.test().await.unwrap();
    assert_eq!(tested.check.failure, Some(ProxyFailure::Unauthorized));
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(fake.count(), 3, "one explicit test, one request");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_set_leaves_the_saved_connection_alone() {
    let rig = rig(RoutingConfig::default()).await;
    let good = Fake::start(Mode::Models).await;
    let bad = Fake::start(Mode::Unauthorized).await;
    assert!(rig.set(&good.url(), None).await.check.ok);
    let before = rig.get().await.unwrap();
    let profiles_before = rig.endpoints().await;
    let mut sub = rig.subscribe();
    announced(&mut sub).await;

    let result = rig.set(&bad.url(), None).await;

    assert_eq!(result.check.failure, Some(ProxyFailure::Unauthorized));
    assert_eq!(result.proxy.as_ref(), Some(&before), "the old connection");
    assert_eq!(rig.get().await, Some(before));
    assert_eq!(rig.endpoints().await, profiles_before);
    assert_eq!(
        announced(&mut sub).await,
        [],
        "a failed set announces nothing"
    );
    assert_eq!(good.count(), 1, "the saved proxy was not asked again");
}

// ---- Test ---------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_refreshes_the_models_and_announces_a_change() {
    let rig = rig(RoutingConfig::default()).await;
    let fake = Fake::start(Mode::Models).await;
    fake.set_models(&[("claude-a", None)]);
    assert!(rig.set(&fake.url(), None).await.check.ok);
    let mut sub = rig.subscribe();
    announced(&mut sub).await;

    fake.set_models(&[("claude-a", None), ("claude-b", Some("anthropic"))]);
    let result = rig.test().await.unwrap();

    assert!(result.check.ok, "{:?}", result.check);
    assert_eq!(result.check.models.len(), 2);
    assert_eq!(result.proxy.unwrap().check.unwrap().models.len(), 2);
    assert_eq!(
        id_list(&rig.models(HarnessKind::Claude).await),
        ["claude-own", "claude-a", "claude-b"]
    );
    assert_both(&announced(&mut sub).await, "models changed");

    // The same answer again changes nothing, so nothing is announced.
    assert!(rig.test().await.unwrap().check.ok);
    assert_eq!(announced(&mut sub).await, []);
    assert_eq!(fake.count(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_test_drops_the_cached_models() {
    let rig = rig(RoutingConfig::default()).await;
    let fake = Fake::start(Mode::Models).await;
    assert!(rig.set(&fake.url(), None).await.check.ok);
    let mut sub = rig.subscribe();
    announced(&mut sub).await;

    fake.mode(Mode::ServerError);
    let result = rig.test().await.unwrap();

    assert!(!result.check.ok);
    assert_eq!(result.check.failure, Some(ProxyFailure::ServerError));
    assert!(
        result.check.models.is_empty(),
        "a failed check lists no models"
    );
    let proxy = rig.get().await.unwrap();
    assert_eq!(
        proxy.check.unwrap().failure,
        Some(ProxyFailure::ServerError)
    );
    assert_eq!(
        id_list(&rig.models(HarnessKind::Claude).await),
        ["claude-own"],
        "a failed check drops the proxy's saved models (Claude's own stay)"
    );
    assert_eq!(rig.endpoints().await.len(), 3, "the connection stays saved");
    assert_both(&announced(&mut sub).await, "the check's outcome changed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_without_a_connection_is_not_found() {
    let rig = rig(RoutingConfig::default()).await;
    let err = rig.test().await.unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound, "{}", err.message);
}

// ---- Remove --------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_forgets_the_connection_its_profiles_and_models() {
    let rig = rig(RoutingConfig::default()).await;
    let fake = Fake::start(Mode::Models).await;
    let mut sub = rig.subscribe();
    assert!(rig.set(&fake.url(), None).await.check.ok);
    assert_both(&announced(&mut sub).await, "set");

    rig.remove().await.unwrap();

    assert_both(&announced(&mut sub).await, "remove");
    assert_eq!(rig.get().await, None);
    assert!(
        rig.endpoints().await.is_empty(),
        "profiles and default_for gone"
    );
    assert_eq!(
        id_list(&rig.models(HarnessKind::Claude).await),
        ["claude-own"]
    );
    assert_eq!(id_list(&rig.models(HarnessKind::Codex).await), ["gpt-own"]);
    assert_eq!(
        rig.test().await.unwrap_err().code,
        ErrorCode::NotFound,
        "nothing left to test"
    );

    // Removing nothing is fine, and says nothing to anyone.
    rig.remove().await.unwrap();
    assert_eq!(announced(&mut sub).await, []);
    assert_eq!(fake.count(), 1);
}

// ---- restart ------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_keeps_the_connection_and_models_without_the_network() {
    let mut rig = rig(RoutingConfig::default()).await;
    let fake = Fake::start(Mode::Models).await;
    let key = rig.key_file("cpa.key", KEY);
    assert!(rig.set(&fake.url(), Some(key)).await.check.ok);
    let proxy = rig.get().await.unwrap();
    let profiles = rig.endpoints().await;
    let claude = rig.models(HarnessKind::Claude).await;
    let codex = rig.models(HarnessKind::Codex).await;
    assert_eq!(fake.count(), 1);

    // The proxy goes away before the daemon comes back.
    rig.kernel.shutdown().await;
    fake.stop().await;
    rig.restart().await;

    assert_eq!(
        rig.get().await.unwrap(),
        proxy,
        "the cached check came back"
    );
    let after = rig.endpoints().await;
    assert_eq!(after, profiles);
    assert_eq!(
        after.iter().map(|e| e.profile.id).collect::<Vec<_>>(),
        profiles.iter().map(|e| e.profile.id).collect::<Vec<_>>()
    );
    assert_eq!(rig.models(HarnessKind::Claude).await, claude);
    assert_eq!(rig.models(HarnessKind::Codex).await, codex);
    assert!(id_list(&claude).contains(&"claude-sonnet-x"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_check_saved_before_the_versioned_key_is_never_read() {
    use fleet_store::WriteCmd;

    // The key names as written, not the constant: a reverted constant fails
    // here (the check is then not under the versioned key).
    const SAVED: &str = "account_proxy.check.v2";
    const OLD: &str = "account_proxy.check";

    let mut rig = rig(RoutingConfig::default()).await;
    let fake = Fake::start(Mode::Models).await;
    assert!(rig.set(&fake.url(), None).await.check.ok);
    // Move the saved check to the key a daemon before this change used.
    let saved = rig
        .kernel
        .deps
        .store
        .read(|conn| fleet_store::kv::get(conn, SAVED))
        .await
        .unwrap()
        .expect("the check is saved under the versioned key");
    let store = &rig.kernel.deps.store;
    store
        .write(WriteCmd::PutKv {
            key: OLD.to_owned(),
            value: saved,
        })
        .await
        .unwrap();
    store
        .write(WriteCmd::DeleteKv(SAVED.to_owned()))
        .await
        .unwrap();
    rig.kernel.shutdown().await;
    fake.stop().await;
    rig.restart().await;

    assert_eq!(
        id_list(&rig.models(HarnessKind::Claude).await),
        ["claude-own"],
        "the old list is not advertised"
    );
    assert!(rig.get().await.unwrap().check.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stored_address_that_fails_the_set_check_is_ignored_at_start() {
    use fleet_daemon::endpoints::account_proxy::KV_CONNECTION;
    use fleet_store::WriteCmd;

    let logs = captured_logs();
    let mut rig = rig(RoutingConfig::default()).await;
    // A row an older daemon could have saved: plain http to another host.
    rig.kernel
        .deps
        .store
        .write(WriteCmd::PutKv {
            key: KV_CONNECTION.to_owned(),
            value: br#"{"url":"http://cpa.example.invalid:8317"}"#.to_vec(),
        })
        .await
        .unwrap();
    rig.restart().await;

    assert_eq!(rig.get().await, None, "the stored connection is not used");
    assert!(rig.endpoints().await.is_empty(), "no profile from it");
    let text = String::from_utf8(logs.0.lock().clone()).unwrap();
    assert!(
        text.contains("the stored account proxy is ignored: its address fails the check")
            && text.contains("plain-http base URLs must point to a loopback host"),
        "the reason is visible"
    );
}

// Here for `captured_logs` (one process-wide subscriber per binary).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_direct_config_profile_with_plain_http_off_box_is_skipped_at_start() {
    let logs = captured_logs();
    let config = |name: &str, base_url: &str, via: EndpointVia| EndpointConfig {
        name: name.into(),
        api: EndpointApi::Anthropic,
        base_url: base_url.into(),
        auth: EndpointAuth::Bearer {
            secret: SecretRef("env:FLEET_TEST_OLD_DIRECT_NEVER_SET".into()),
        },
        headers: std::collections::BTreeMap::default(),
        model_map: std::collections::BTreeMap::default(),
        compat: EndpointCompat::default(),
        via,
    };
    // fleetd starts: the old profile is skipped, the valid one stays.
    let rig = rig(RoutingConfig {
        endpoints: vec![
            config("old-direct", "http://gw.internal:80", EndpointVia::Direct),
            config("kept", "https://llm.example.test", EndpointVia::Direct),
        ],
        ..RoutingConfig::default()
    })
    .await;
    let names: Vec<_> = rig
        .endpoints()
        .await
        .into_iter()
        .map(|e| e.profile.name)
        .collect();
    assert_eq!(names, ["kept"]);
    let text = String::from_utf8(logs.0.lock().clone()).unwrap();
    assert!(
        text.contains("config profile `old-direct` is skipped")
            && text.contains("plain-http base URLs must point to a loopback host"),
        "the warning names the profile and the reason"
    );
    // Any other invalid config profile still stops the start.
    let home = TempDir::new().unwrap();
    let opened = Kernel::open_with(
        Paths::new(home.path()),
        DaemonConfig::default(),
        DriverRegistry::new(),
        Supervisor::new(),
        RoutingConfig {
            endpoints: vec![config(
                "gateway-off-box",
                "http://gw.internal:80",
                EndpointVia::Gateway,
            )],
            ..RoutingConfig::default()
        },
    )
    .await;
    assert!(opened.is_err(), "a gateway profile is not skipped");
    // A direct profile with another defect as well (here its name) is not
    // skipped either: the start stops as before.
    let home = TempDir::new().unwrap();
    let opened = Kernel::open_with(
        Paths::new(home.path()),
        DaemonConfig::default(),
        DriverRegistry::new(),
        Supervisor::new(),
        RoutingConfig {
            endpoints: vec![config(
                "bad name",
                "http://gw.internal:80",
                EndpointVia::Direct,
            )],
            ..RoutingConfig::default()
        },
    )
    .await;
    let Err(error) = opened else {
        panic!("a direct profile with a bad name must stop the start");
    };
    assert!(error.message.contains("name must be"), "{}", error.message);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_a_connection_start_up_skipped_keeps_it_gone() {
    let mut rig = rig(RoutingConfig::default()).await;
    let fake = Fake::start(Mode::Models).await;
    assert!(rig.set(&fake.url(), None).await.check.ok);

    // config.toml gains a profile with one of the connection's names: the
    // stored connection is skipped at start, but its rows are still there.
    let clash = RoutingConfig {
        endpoints: vec![EndpointConfig {
            name: "cpa-claude".into(),
            api: EndpointApi::Anthropic,
            base_url: "https://llm.example.test".into(),
            auth: EndpointAuth::None,
            headers: std::collections::BTreeMap::default(),
            model_map: std::collections::BTreeMap::default(),
            compat: EndpointCompat::default(),
            via: EndpointVia::Gateway,
        }],
        ..RoutingConfig::default()
    };
    rig.routing = clash;
    rig.restart().await;
    assert!(rig.get().await.is_none(), "skipped at start");
    rig.remove().await.unwrap();

    // Once the clash is gone, the removed connection must not come back.
    rig.routing = RoutingConfig::default();
    rig.restart().await;
    assert!(rig.get().await.is_none(), "remove deleted the stored rows");
    assert_eq!(fake.count(), 1);
}

// ---- config.toml connection ---------------------------------------------------------------------

fn config_routing(url: &str) -> RoutingConfig {
    RoutingConfig {
        account_proxies: vec![AccountProxyConfig {
            name: "cpa".into(),
            url: url.to_owned(),
            client_key: None,
            management_key: None,
            keep_chat_on_one_account: true,
            claude: true,
            codex: true,
        }],
        claude_account_proxy: Some("cpa".into()),
        ..RoutingConfig::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn configured_catalogs_follow_each_harness_default() {
    let gemini = Fake::start(Mode::Models).await;
    let claude = Fake::start(Mode::Models).await;
    let codex = Fake::start(Mode::Models).await;
    for (fake, model) in [
        (&gemini, "gemini-only"),
        (&claude, "claude-only"),
        (&codex, "codex-only"),
    ] {
        fake.set_models(&[(model, None)]);
    }
    let mut routing = config_routing(&gemini.url());
    routing.account_proxies[0].name = "gemini".into();
    for (name, url) in [("claude", claude.url()), ("codex", codex.url())] {
        routing.account_proxies.push(AccountProxyConfig {
            name: name.into(),
            url,
            ..routing.account_proxies[0].clone()
        });
    }
    routing.antigravity_account_proxy = Some("gemini".into());
    routing.claude_account_proxy = Some("claude".into());
    routing.codex_account_proxy = Some("codex".into());
    let mut rig = rig(routing).await;
    assert_eq!((gemini.count(), claude.count(), codex.count()), (0, 0, 0));
    assert!(rig.test().await.unwrap().check.ok);
    for pass in 0..2 {
        assert_eq!(
            id_list(&rig.models(HarnessKind::Claude).await),
            ["claude-own", "claude-only"]
        );
        assert_eq!(
            id_list(&rig.models(HarnessKind::Codex).await),
            ["gpt-own", "codex-only"]
        );
        if pass == 0 {
            rig.restart().await;
        }
    }
    assert_eq!((gemini.count(), claude.count(), codex.count()), (1, 1, 1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_config_connection_is_read_only_but_can_be_tested() {
    let fake = Fake::start(Mode::Models).await;
    let rig = rig(config_routing(&fake.url())).await;

    let proxy = rig.get().await.expect("the config connection shows");
    assert_eq!(proxy.name, "cpa");
    assert_eq!(proxy.url, fake.url());
    assert_eq!(proxy.source, EndpointSource::Config);
    assert_eq!(proxy.routes, [HarnessKind::Claude]);
    assert_eq!(proxy.check, None, "nothing has asked the proxy yet");
    assert_eq!(fake.count(), 0, "starting asks nobody");

    let list = rig.endpoints().await;
    let ids: Vec<_> = list
        .iter()
        .map(|e| (e.profile.name.as_str(), e.profile.id))
        .collect();
    assert_eq!(
        ids,
        [
            ("cpa-chat", config_profile_id("cpa-chat")),
            ("cpa-claude", config_profile_id("cpa-claude")),
            ("cpa-codex", config_profile_id("cpa-codex")),
        ]
    );
    assert!(list.iter().all(|e| e.source == EndpointSource::Config));
    assert!(list.iter().all(|e| e.connection.as_deref() == Some("cpa")));

    for refused in [
        rig.try_set(&fake.url(), None).await.map(|_| ()),
        rig.remove().await,
    ] {
        let err = refused.unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidRequest);
        assert!(err.message.contains("config.toml"), "{}", err.message);
    }
    assert_eq!(fake.count(), 0, "a refused set asks nobody");
    assert_eq!(rig.get().await.unwrap().source, EndpointSource::Config);

    let tested = rig.test().await.unwrap();
    assert!(tested.check.ok, "{:?}", tested.check);
    assert_eq!(fake.count(), 1);
    let proxy = tested.proxy.unwrap();
    assert_eq!(proxy.source, EndpointSource::Config);
    assert_eq!(proxy.check.as_ref(), Some(&tested.check));
    // Only Claude routes through it by default.
    assert_eq!(
        id_list(&rig.models(HarnessKind::Claude).await),
        ["claude-own", "claude-sonnet-x", "gpt-x"]
    );
    assert_eq!(id_list(&rig.models(HarnessKind::Codex).await), ["gpt-own"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stored_profile_with_a_derived_name_blocks_set() {
    let rig = rig(RoutingConfig::default()).await;
    let fake = Fake::start(Mode::Models).await;
    let profile = EndpointProfile {
        id: EndpointId::new(),
        name: "cpa-claude".into(),
        api: EndpointApi::Anthropic,
        base_url: "http://127.0.0.1:1".into(),
        auth: EndpointAuth::None,
        headers: std::collections::BTreeMap::default(),
        model_map: std::collections::BTreeMap::default(),
        compat: EndpointCompat::default(),
        via: EndpointVia::Gateway,
    };
    rig.call(RequestBody::PutEndpoint { profile })
        .await
        .unwrap();

    let err = rig.try_set(&fake.url(), None).await.unwrap_err();

    assert_eq!(err.code, ErrorCode::InvalidRequest, "{}", err.message);
    assert!(err.message.contains("cpa-claude"), "{}", err.message);
    assert_eq!(fake.count(), 0, "refused before asking the proxy");
    assert_eq!(rig.get().await, None);
}

// ---- secrets ----------------------------------------------------------------------------------------

#[derive(Clone, Default)]
struct LogBuf(Arc<Mutex<Vec<u8>>>);

impl io::Write for LogBuf {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl MakeWriter<'_> for LogBuf {
    type Writer = Self;

    fn make_writer(&self) -> Self {
        self.clone()
    }
}

/// Captures every tracing event of the process at TRACE. A process-wide
/// subscriber (not `set_default`) because the daemon logs from tasks and
/// threads other than the test's own.
fn captured_logs() -> &'static LogBuf {
    static LOGS: OnceLock<LogBuf> = OnceLock::new();
    LOGS.get_or_init(|| {
        let logs = LogBuf::default();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_ansi(false)
            .with_writer(logs.clone())
            .finish();
        tracing::subscriber::set_global_default(subscriber)
            .expect("no other test in this binary installs a subscriber");
        logs
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_key_value_is_nowhere_in_logs_or_answers() {
    let logs = captured_logs();
    let secret = "cpa-secret-value-XYZ";
    let rig = rig(RoutingConfig::default()).await;
    let fake = Fake::start(Mode::Unauthorized).await;
    let key = rig.key_file("cpa.key", secret);

    let mut answers = Vec::new();
    // A refused key, then an accepted one, then a refusal on a saved connection.
    let refused = rig.set(&fake.url(), Some(key.clone())).await;
    assert_eq!(refused.check.failure, Some(ProxyFailure::Unauthorized));
    answers.push(serde_json::to_string(&refused).unwrap());
    fake.mode(Mode::Models);
    let saved = rig.set(&fake.url(), Some(key.clone())).await;
    assert!(saved.check.ok);
    answers.push(serde_json::to_string(&saved).unwrap());
    fake.mode(Mode::Unauthorized);
    let tested = rig.test().await.unwrap();
    assert_eq!(tested.check.failure, Some(ProxyFailure::Unauthorized));
    answers.push(serde_json::to_string(&tested).unwrap());
    answers.push(serde_json::to_string(&rig.get().await).unwrap());
    answers.push(serde_json::to_string(&rig.endpoints().await).unwrap());

    // The test is not vacuous: the key was used, as a bearer, three times.
    let seen = fake.seen();
    assert_eq!(seen.len(), 3);
    assert!(
        seen.iter()
            .all(|s| s.authorization.as_deref() == Some(&*format!("Bearer {secret}")))
    );
    let text = String::from_utf8(logs.0.lock().clone()).unwrap();
    assert!(
        text.contains("account proxy checked"),
        "the capture sees the daemon's logs"
    );
    assert!(!text.contains(secret), "the key leaked into the logs");
    for answer in &answers {
        assert!(!answer.contains(secret), "the key leaked into {answer}");
    }
}

// ---- account quota -------------------------------------

/// One request the quota fake got: request line, `Authorization`, body,
/// `Host`.
type QuotaSeen = (String, Option<String>, String, Option<String>);

/// How the quota fake answers.
#[derive(PartialEq, Eq)]
enum QuotaMode {
    Ok,
    /// This status to everything.
    Status(u16),
    /// Never answers (the read times out).
    Slow,
    /// Serves the inventory, holds the first `api-call` open until a
    /// `GET /release` (not recorded) asks for its answer, and refuses every
    /// other request with 401.
    HoldThenReject,
    RawResponse {
        bytes: String,
        stall: bool,
    },
}

/// A raw-TCP fake of the two `CLIProxyAPI` management calls a quota read
/// makes: the inventory lists one `provider` credential (with tokens fleet
/// must never read) and every `api-call` answers `usage` as the provider's
/// body.
async fn quota_fake(
    mode: QuotaMode,
    provider: &'static str,
    usage: String,
) -> (String, Arc<Mutex<Vec<QuotaSeen>>>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Arc<Mutex<Vec<QuotaSeen>>> = Arc::default();
    let record = Arc::clone(&seen);
    let task = tokio::spawn(async move {
        let mut held: Vec<TcpStream> = Vec::new();
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut raw = Vec::new();
            let mut chunk = [0; 4096];
            let (head, body) = loop {
                let n = socket.read(&mut chunk).await.unwrap();
                assert!(n > 0, "the client closed before a full request");
                raw.extend_from_slice(&chunk[..n]);
                let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
                    continue;
                };
                let head = String::from_utf8_lossy(&raw[..end]).into_owned();
                let length = head
                    .lines()
                    .find_map(|l| {
                        let (name, value) = l.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().ok())?
                    })
                    .unwrap_or(0);
                if raw.len() >= end + 4 + length {
                    let body =
                        String::from_utf8_lossy(&raw[end + 4..end + 4 + length]).into_owned();
                    break (head, body);
                }
            };
            let line = head.lines().next().unwrap_or_default().to_owned();
            let auth = head.lines().find_map(|l| {
                let (name, value) = l.split_once(':')?;
                name.eq_ignore_ascii_case("authorization")
                    .then(|| value.trim().to_owned())
            });
            let host = head.lines().find_map(|l| {
                let (name, value) = l.split_once(':')?;
                name.eq_ignore_ascii_case("host")
                    .then(|| value.trim().to_owned())
            });
            if line.starts_with("GET /release ") {
                if let Some(mut call) = held.pop() {
                    let _ = call
                        .write_all(http_reply(200, &api_call(&usage)).as_bytes())
                        .await;
                }
                let _ = socket.write_all(http_reply(200, "{}").as_bytes()).await;
                continue;
            }
            let calls = record.lock().len();
            record.lock().push((line.clone(), auth, body, host));
            if mode == QuotaMode::HoldThenReject && calls > 0 {
                if calls == 1 && line.starts_with("POST /v8/management/requests/api-call ") {
                    held.push(socket);
                } else {
                    assert!(held.is_empty(), "another request arrived before release");
                    let _ = socket.write_all(http_reply(401, "{}").as_bytes()).await;
                }
                continue;
            }
            if let QuotaMode::RawResponse { bytes, stall } = &mode {
                socket.write_all(bytes.as_bytes()).await.unwrap();
                if *stall {
                    held.push(socket);
                }
                continue;
            }
            if mode == QuotaMode::Slow {
                // Open and unanswered; the next request is still accepted.
                held.push(socket);
                continue;
            }
            let answer = if let QuotaMode::Status(status) = mode {
                (status, "{}".to_owned())
            } else if line.starts_with("GET /v8/management/credentials ") {
                (
                    200,
                    serde_json::json!({"files": [
                        // Listed first, but not the session's account.
                        {"auth_index": "ffff0000", "provider": provider,
                         "project_id": "proj-other-account"},
                        {"auth_index": "abcd1234", "provider": provider,
                         "project_id": "proj-synthetic",
                         "id_token": {"chatgpt_account_id": "ws-synthetic"},
                         "access_token": "inventory-token-never-read",
                         "refresh_token": "inventory-token-never-read"}]})
                    .to_string(),
                )
            } else if line.starts_with("POST /v8/management/requests/api-call ") {
                (200, api_call(&usage))
            } else {
                (404, "{}".to_owned())
            };
            let _ = socket
                .write_all(http_reply(answer.0, &answer.1).as_bytes())
                .await;
        }
    });
    (url, seen, task)
}

/// An `api-call` answer carrying `usage` as the provider's body.
fn api_call(usage: &str) -> String {
    serde_json::json!({"status_code": 200, "header": {}, "body": usage}).to_string()
}

/// A one-shot HTTP/1.1 answer with a JSON body.
fn http_reply(status: u16, body: &str) -> String {
    format!(
        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_quota_reads_through_the_management_api_and_never_shows_a_secret() {
    use fleet_core::model::HarnessRef;
    use fleet_daemon::endpoints::quota::{AccountQuota, QuotaHarness, QuotaWindow};

    const KEY: &str = "cpa-quota-management-key-0123456789";
    let session = fleet_core::SessionId::new();
    let logs = captured_logs();
    let now = jiff::Timestamp::now().as_second();
    let at = |secs: i64| {
        jiff::Timestamp::from_second(now + secs)
            .unwrap()
            .to_string()
    };
    // T3 Code `antigravityUsageLimits.test.ts` `summary`, times moved to now.
    let summary = serde_json::json!({"groups": [
        {"displayName": "Gemini Models", "buckets": [
            {"bucketId": "gemini-5h", "window": "5h", "remainingFraction": 0.91, "resetTime": at(3600)}]},
        {"displayName": "Claude and GPT models", "buckets": [
            {"bucketId": "3p-weekly", "window": "weekly", "remainingFraction": 0, "resetTime": at(7200)}]}]})
    .to_string();
    let agy = HarnessRef {
        kind: HarnessKind::Acp,
        agent: Some("antigravity".into()),
    };

    // A failure, a rejected key (401: one warning, no retry storm), a read.
    for (status, failure_log) in [
        (500, "account quota read failed"),
        (401, "the account proxy rejected the management key"),
        (200, ""),
    ] {
        let ok = status == 200;
        let mode = if ok {
            QuotaMode::Ok
        } else {
            QuotaMode::Status(status)
        };
        let (fake_url, seen, task) = quota_fake(mode, "antigravity", summary.clone()).await;
        // Configured by name: the fake listens on 127.0.0.1 only, where the
        // probe connects (the pinned address); the `Host` header keeps the
        // configured host.
        let url = fake_url.replace("127.0.0.1", "localhost");
        let configured = url.trim_start_matches("http://").to_owned();
        let keys = TempDir::new().unwrap();
        let path = keys.path().join("management.key");
        std::fs::write(&path, format!("{KEY}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let rig = rig(RoutingConfig {
            account_proxies: vec![AccountProxyConfig {
                name: "cpa".into(),
                url,
                client_key: None,
                management_key: Some(SecretRef(format!("file:{}", path.display()).into())),
                keep_chat_on_one_account: true,
                claude: true,
                codex: true,
            }],
            antigravity_quota_proxy: Some("cpa".into()),
            // The account agy signs in with, not the first one listed.
            antigravity_quota_account: Some("abcd1234".into()),
            ..RoutingConfig::default()
        })
        .await;
        let endpoints = &rig.kernel.deps.endpoints;
        // A cold cache never waits: it schedules one read.
        assert_eq!(
            endpoints.quota_reset(session, &agy, Some("claude-sonnet-4-6"), None),
            None
        );
        let quota = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if ok && let Some(quota) = endpoints.account_quota(session, &agy) {
                    return Some(quota);
                }
                if !ok && quota_warned(logs, "Antigravity", failure_log) {
                    return None;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the quota read ended");
        let seen_all = Arc::clone(&seen);
        let seen = seen.lock().clone();
        if ok {
            assert_eq!(
                *quota.unwrap().quota,
                AccountQuota {
                    windows: vec![
                        QuotaWindow {
                            name: "gemini-5h".into(),
                            label: "Gemini Models 5h".into(),
                            scope: Some("gemini".into()),
                            used_percent: 9,
                            exhausted: false,
                            resets_at: Some(now + 3600)
                        },
                        QuotaWindow {
                            name: "3p-weekly".into(),
                            label: "Claude and GPT models weekly".into(),
                            scope: Some("3p".into()),
                            used_percent: 100,
                            exhausted: true,
                            resets_at: Some(now + 7200)
                        },
                    ]
                }
            );
            // The stop's reset: the used-up window's, not a guess.
            // The stop's reset: the used-up window of the model's family.
            assert_eq!(
                endpoints.quota_reset(session, &agy, Some("claude-sonnet-4-6"), None),
                Some(now + 7200)
            );
            // A Gemini model's buckets are not used up; an unknown model
            // has no family.
            assert_eq!(
                endpoints.quota_reset(session, &agy, Some("gemini-3.8-flash"), None),
                None
            );
            assert_eq!(endpoints.quota_reset(session, &agy, None, None), None);
            // Harnesses without a configured source have none.
            assert_eq!(
                endpoints.quota_reset(session, &HarnessRef::new(HarnessKind::Claude), None, None),
                None
            );
            assert_eq!(seen.len(), 2, "{seen:?}");
            assert!(seen[0].0.starts_with("GET /v8/management/credentials "));
            assert!(
                seen[1]
                    .0
                    .starts_with("POST /v8/management/requests/api-call ")
            );
            // The proxy fills the account credential: fleet sends a placeholder.
            let call: serde_json::Value = serde_json::from_str(&seen[1].2).unwrap();
            assert_eq!(call["auth_index"], "abcd1234");
            assert_eq!(call["method"], "POST");
            assert_eq!(
                call["url"],
                "https://daily-cloudcode-pa.googleapis.com/v1internal:retrieveUserQuotaSummary"
            );
            assert_eq!(call["header"]["Authorization"], "Bearer $TOKEN$");
            assert_eq!(call["data"], r#"{"project":"proj-synthetic"}"#);
        } else {
            assert_eq!(
                seen.len(),
                1,
                "a failed inventory read stops there: {seen:?}"
            );
            assert!(endpoints.account_quota(session, &agy).is_none());
        }
        if status == 401 {
            // The next read never sends the rejected key again.
            endpoints.expire_account_quota(QuotaHarness::Antigravity);
            assert!(endpoints.account_quota(session, &agy).is_none());
            tokio::time::timeout(Duration::from_secs(5), async {
                while endpoints.account_quota_refreshing(QuotaHarness::Antigravity) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the second read ended");
            let again = seen_all.lock().len();
            assert_eq!(again, 1, "the rejected key was sent again");
        }
        assert!(
            seen.iter()
                .all(|s| s.3.as_deref() == Some(configured.as_str())),
            "every management request carries Host {configured}: {seen:?}"
        );
        // The key went only into the management calls' bearer.
        assert!(
            seen.iter()
                .all(|s| s.1.as_deref() == Some(&*format!("Bearer {KEY}")))
        );
        let debug = format!(
            "{endpoints:?} {:?}",
            endpoints.account_quota(session, &agy).map(|q| q.quota)
        );
        assert!(!debug.contains(KEY), "{debug}");
        task.abort();
    }
    let text = String::from_utf8(logs.0.lock().clone()).unwrap();
    for secret in [
        KEY,
        "inventory-token-never-read",
        "proj-synthetic",
        "proj-other-account",
        "abcd1234",
    ] {
        assert!(!text.contains(secret), "`{secret}` leaked into the logs");
    }
}

/// Whether a quota read of `harness` (its `Debug` name) logged `warning`.
/// By harness: the tests of this binary share one log.
fn quota_warned(logs: &LogBuf, harness: &str, warning: &str) -> bool {
    String::from_utf8_lossy(&logs.0.lock())
        .lines()
        .any(|l| l.contains(warning) && l.contains(&format!("harness={harness}")))
}

/// A quota rig: the `[[account_proxy]]` `cpa` at `url` with a management
/// key file, as the quota source of `harness`.
async fn quota_rig(url: String, key: &str, harness: HarnessKind) -> (Rig, TempDir) {
    let keys = TempDir::new().unwrap();
    let path = keys.path().join("management.key");
    std::fs::write(&path, format!("{key}\n")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let source = Some("cpa".into());
    let rig = rig(RoutingConfig {
        account_proxies: vec![AccountProxyConfig {
            name: "cpa".into(),
            url,
            client_key: None,
            management_key: Some(SecretRef(format!("file:{}", path.display()).into())),
            keep_chat_on_one_account: true,
            claude: true,
            codex: true,
        }],
        claude_quota_proxy: (harness == HarnessKind::Claude)
            .then(|| source.clone())
            .flatten(),
        codex_quota_proxy: (harness == HarnessKind::Codex).then_some(source).flatten(),
        ..RoutingConfig::default()
    })
    .await;
    (rig, keys)
}

/// Claude's and Codex's quota sources: the read
/// T3 Code makes, through `api-call` with the proxy's `$TOKEN$`; the key only
/// in the management bearer; no other client's `User-Agent`; nothing secret
/// in logs or `Debug`; a session the proxy does not serve gets no quota; a
/// slow or failing proxy never makes a reader wait. The routed path (the
/// serving account, the stop's reset, the banner) is
/// `integration::endpoints::routed_sessions_take_the_serving_accounts_quota`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn claude_and_codex_quota_reads_through_the_management_api_and_never_show_a_secret() {
    use fleet_core::model::HarnessRef;

    const KEY: &str = "cpa-quota-management-key-claude-codex-42";
    let logs = captured_logs();
    let session = fleet_core::SessionId::new();
    // T3 Code's `ClaudeUsage` and `CodexUsage` shapes, values made up.
    let claude = serde_json::json!({
        "five_hour": {"utilization": 97.0, "resets_at": "2027-01-15T10:00:00Z"},
        "seven_day": {"utilization": 12.0, "resets_at": null}})
    .to_string();
    let codex = serde_json::json!({"plan_type": "plus", "rate_limit": {
        "primary_window": {"used_percent": 97, "reset_at": 1_800_007_200_i64, "limit_window_seconds": 18_000}}})
    .to_string();
    for (kind, provider, usage, url) in [
        (
            HarnessKind::Claude,
            "claude",
            claude,
            "https://api.anthropic.com/api/oauth/usage",
        ),
        (
            HarnessKind::Codex,
            "codex",
            codex,
            "https://chatgpt.com/backend-api/wham/usage",
        ),
    ] {
        let harness = HarnessRef::new(kind);
        let name = format!("{kind:?}");

        // Answers come: the read is the T3 Code one, the key only a bearer.
        let (base, seen, task) = quota_fake(QuotaMode::Ok, provider, usage).await;
        let (rig, _keys) = quota_rig(base, KEY, kind).await;
        let endpoints = &rig.kernel.deps.endpoints;
        assert_eq!(
            endpoints.quota_reset(session, &harness, None, None),
            None,
            "a cold cache"
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            while seen.lock().len() < 3 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the quota read ran");
        let seen = seen.lock().clone();
        assert_eq!(
            seen.len(),
            3,
            "one inventory read, one per account: {seen:?}"
        );
        assert!(seen[0].0.starts_with("GET /v8/management/credentials "));
        let calls: Vec<serde_json::Value> = seen[1..]
            .iter()
            .map(|s| {
                assert!(s.0.starts_with("POST /v8/management/requests/api-call "));
                serde_json::from_str(&s.2).unwrap()
            })
            .collect();
        let indexes: Vec<&str> = calls
            .iter()
            .map(|c| c["auth_index"].as_str().unwrap())
            .collect();
        assert_eq!(
            indexes,
            ["ffff0000", "abcd1234"],
            "the {provider} credentials only"
        );
        for call in &calls {
            assert_eq!(call["method"], "GET");
            assert_eq!(call["url"], url);
            let header = call["header"].as_object().unwrap();
            assert_eq!(
                header["Authorization"], "Bearer $TOKEN$",
                "the proxy fills it"
            );
            for name in header.keys() {
                assert!(
                    !["user-agent", "originator"].contains(&name.to_ascii_lowercase().as_str()),
                    "fleet imitates no client: {name}"
                );
            }
            if kind == HarnessKind::Claude {
                assert_eq!(header["anthropic-beta"], "oauth-2025-04-20");
            }
        }
        if kind == HarnessKind::Codex {
            assert_eq!(calls[1]["header"]["Chatgpt-Account-Id"], "ws-synthetic");
            assert!(calls[0]["header"].get("Chatgpt-Account-Id").is_none());
        }
        assert!(
            seen.iter()
                .all(|s| s.1.as_deref() == Some(&*format!("Bearer {KEY}")))
        );
        // The proxy serves this session nothing: its account is not known.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(endpoints.account_quota(session, &harness).is_none());
        assert!(endpoints.quota_notices(session, &harness).is_none());
        let debug = format!("{endpoints:?}");
        assert!(!debug.contains(KEY), "{debug}");
        task.abort();

        // A failing proxy: one warning that names the harness only.
        let (base, _, task) = quota_fake(QuotaMode::Status(500), provider, String::new()).await;
        let (rig, _keys) = quota_rig(base, KEY, kind).await;
        assert_eq!(
            rig.kernel
                .deps
                .endpoints
                .quota_reset(session, &harness, None, None),
            None
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            while !quota_warned(logs, &name, "account quota read failed") {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the failed read was logged");
        task.abort();

        // A proxy that never answers: every reader returns at once.
        let (base, seen, task) = quota_fake(QuotaMode::Slow, provider, String::new()).await;
        let (rig, _keys) = quota_rig(base, KEY, kind).await;
        let endpoints = &rig.kernel.deps.endpoints;
        assert_eq!(endpoints.quota_reset(session, &harness, None, None), None);
        tokio::time::timeout(Duration::from_secs(10), async {
            while seen.lock().is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the read is in flight");
        let started = std::time::Instant::now();
        for _ in 0..100 {
            assert_eq!(endpoints.quota_reset(session, &harness, None, None), None);
            assert!(endpoints.quota_notices(session, &harness).is_none());
        }
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "a reader waited on the proxy: {:?}",
            started.elapsed()
        );
        // Time for a second read, if a reader had started one, to arrive.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            seen.lock().len(),
            1,
            "one read in flight, not one per reader"
        );
        task.abort();
    }
    let text = String::from_utf8(logs.0.lock().clone()).unwrap();
    for secret in [
        KEY,
        "inventory-token-never-read",
        "ws-synthetic",
        "abcd1234",
        "ffff0000",
        "proj-other-account",
    ] {
        assert!(!text.contains(secret), "`{secret}` leaked into the logs");
    }
}

/// A management key the proxy rejected for one quota source is never
/// sent by another source to the same proxy: Claude's read gets a 401, and
/// the `agy` source on the same `[[account_proxy]]` then sends nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_rejected_for_one_source_is_not_sent_by_another() {
    use fleet_core::model::HarnessRef;
    use fleet_daemon::endpoints::quota::QuotaHarness;

    const KEY: &str = "cpa-quota-management-key-shared-rejection";
    let session = fleet_core::SessionId::new();
    let (url, seen, task) = quota_fake(QuotaMode::Status(401), "claude", String::new()).await;
    let keys = TempDir::new().unwrap();
    let path = keys.path().join("management.key");
    std::fs::write(&path, format!("{KEY}\n")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let rig = rig(RoutingConfig {
        account_proxies: vec![AccountProxyConfig {
            name: "cpa".into(),
            url,
            client_key: None,
            management_key: Some(SecretRef(format!("file:{}", path.display()).into())),
            keep_chat_on_one_account: true,
            claude: true,
            codex: true,
        }],
        claude_quota_proxy: Some("cpa".into()),
        antigravity_quota_proxy: Some("cpa".into()),
        antigravity_quota_account: Some("abcd1234".into()),
        ..RoutingConfig::default()
    })
    .await;
    let endpoints = &rig.kernel.deps.endpoints;
    let wait_read = |harness| async move {
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            while endpoints.account_quota_refreshing(harness) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the read ended");
    };
    // Claude's read: one request, refused.
    assert!(
        endpoints
            .account_quota(session, &HarnessRef::new(HarnessKind::Claude))
            .is_none()
    );
    wait_read(QuotaHarness::Claude).await;
    let requests = seen.lock().clone();
    assert_eq!(requests.len(), 1, "{requests:?}");
    // `agy` on the same proxy: the same key is not sent.
    let agy = HarnessRef {
        kind: HarnessKind::Acp,
        agent: Some("antigravity".into()),
    };
    assert!(endpoints.account_quota(session, &agy).is_none());
    wait_read(QuotaHarness::Antigravity).await;
    let requests = seen.lock().len();
    assert_eq!(requests, 1, "the rejected key was sent again");
    task.abort();
}

/// The admission rule allows one management-key request per proxy URL
/// at a time, admitted right before it is sent. Claude's refresh lists two
/// accounts and its first `api-call` is held. Codex starts a refresh but
/// cannot send until that call completes. After release, whichever source
/// sends next gets a 401. Neither source can send that key again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_request_per_proxy_and_a_rejection_stops_every_source() {
    use fleet_core::model::HarnessRef;
    use fleet_daemon::endpoints::quota::QuotaHarness;

    const KEY: &str = "cpa-quota-management-key-running-refresh";
    let session = fleet_core::SessionId::new();
    let usage =
        serde_json::json!({"five_hour": {"utilization": 10.0, "resets_at": null}}).to_string();
    let (url, seen, task) = quota_fake(QuotaMode::HoldThenReject, "claude", usage).await;
    let keys = TempDir::new().unwrap();
    let path = keys.path().join("management.key");
    std::fs::write(&path, format!("{KEY}\n")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let rig = rig(RoutingConfig {
        account_proxies: vec![AccountProxyConfig {
            name: "cpa".into(),
            url: url.clone(),
            client_key: None,
            management_key: Some(SecretRef(format!("file:{}", path.display()).into())),
            keep_chat_on_one_account: true,
            claude: true,
            codex: true,
        }],
        claude_quota_proxy: Some("cpa".into()),
        codex_quota_proxy: Some("cpa".into()),
        ..RoutingConfig::default()
    })
    .await;
    let endpoints = &rig.kernel.deps.endpoints;
    let requests = || seen.lock().len();
    // Claude's refresh: the inventory, then the first account's call, held.
    let claude = HarnessRef::new(HarnessKind::Claude);
    assert!(endpoints.account_quota(session, &claude).is_none());
    until("the first api-call", || requests() == 2).await;
    let codex = HarnessRef::new(HarnessKind::Codex);
    assert!(endpoints.account_quota(session, &codex).is_none());
    assert!(endpoints.account_quota_refreshing(QuotaHarness::Codex));
    assert_eq!(requests(), 2, "another request while one is in flight");
    let mut release = TcpStream::connect(url.trim_start_matches("http://"))
        .await
        .unwrap();
    release
        .write_all(b"GET /release HTTP/1.1\r\nhost: fake\r\ncontent-length: 0\r\n\r\n")
        .await
        .unwrap();
    let mut answer = Vec::new();
    release.read_to_end(&mut answer).await.unwrap();
    assert!(answer.starts_with(b"HTTP/1.1 200 "));
    let idle = || {
        !endpoints.account_quota_refreshing(QuotaHarness::Claude)
            && !endpoints.account_quota_refreshing(QuotaHarness::Codex)
    };
    until("both quota refreshes", idle).await;
    assert_eq!(requests(), 3, "one request after release was refused");
    // No source sends the rejected key again.
    for (kind, harness) in [
        (QuotaHarness::Claude, &claude),
        (QuotaHarness::Codex, &codex),
    ] {
        endpoints.expire_account_quota(kind);
        assert!(endpoints.account_quota(session, harness).is_none());
    }
    until("both subsequent refreshes", idle).await;
    assert_eq!(requests(), 3, "the rejected key was sent again");
    task.abort();
}

/// Waits (at most 10 s) until `done`.
async fn until(what: &str, done: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(std::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_valid_rejection_status_lines_stop_quota_reads() {
    let malformed_first = requests_after_response("HTTP/1.1 403 Invalid\0reason\r\n", true).await;
    let malformed_final = requests_after_response(
        concat!(
            "HTTP/1.1 103 Early Hints\r\n\r\n",
            "HTTP/1.1 403 Invalid\0reason\r\n"
        ),
        true,
    )
    .await;
    let stalled_head = requests_after_response(
        concat!(
            "HTTP/1.1 103 Early Hints\r\n\r\n",
            "HTTP/1.1 403 Forbidden\r\n"
        ),
        true,
    )
    .await;
    let stalled_body = requests_after_response(
        "HTTP/1.1 401 Unauthorized\r\nContent-Length: 4096\r\n\r\n{",
        true,
    )
    .await;
    let closed_head = requests_after_response("HTTP/1.1 401 \r\n", false).await;
    let malformed_header =
        requests_after_response("HTTP/1.1 401 \r\nInvalid Header: sample\r\n\r\n", false).await;
    let many_headers = format!(
        "HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 403 Forbidden\r\n{}\r\n",
        "X-Test: sample\r\n".repeat(101),
    );
    let large_head = requests_after_response(&many_headers, false).await;
    assert_eq!(
        (
            malformed_first,
            malformed_final,
            stalled_head,
            stalled_body,
            closed_head,
            malformed_header,
            large_head,
        ),
        (2, 2, 1, 1, 1, 1, 1),
        "requests after refreshing the quota twice",
    );
}

async fn requests_after_response(bytes: &str, stall: bool) -> usize {
    use fleet_core::model::HarnessRef;
    use fleet_daemon::endpoints::quota::QuotaHarness;

    const KEY: &str = "cpa-quota-management-key-stalled-body";
    let session = fleet_core::SessionId::new();
    let (url, seen, task) = quota_fake(
        QuotaMode::RawResponse {
            bytes: bytes.into(),
            stall,
        },
        "claude",
        String::new(),
    )
    .await;
    let (rig, _keys) = quota_rig(url, KEY, HarnessKind::Claude).await;
    let endpoints = &rig.kernel.deps.endpoints;
    let claude = HarnessRef::new(HarnessKind::Claude);
    let started = std::time::Instant::now();
    assert!(endpoints.account_quota(session, &claude).is_none());
    until("the first read", || {
        seen.lock().len() == 1 && !endpoints.account_quota_refreshing(QuotaHarness::Claude)
    })
    .await;
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );
    endpoints.expire_account_quota(QuotaHarness::Claude);
    assert!(endpoints.account_quota(session, &claude).is_none());
    until("the second read", || {
        !endpoints.account_quota_refreshing(QuotaHarness::Claude)
    })
    .await;
    let requests = seen.lock().len();
    task.abort();
    requests
}

use ::tempfile as test_tempdir;
