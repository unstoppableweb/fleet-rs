//! Canopy auth contracts against a loopback provider; no OS keychain or browser.
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test failures name the failed contract"
)]

use crate::test_tempdir as tempfile;

use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU16, AtomicUsize, Ordering},
};
use std::time::Duration;

use fleet_canopy::Origin;
use fleet_core::canopy::{
    CanopyAccount, CanopyAccountState, CanopyChangeKind, CanopyIdentity, CanopyKeyCleanup,
    CanopySignInResult, CanopySignInStarted, CanopySignOutReason, CanopySignedIn,
};
use fleet_daemon::{
    DaemonConfig, DriverRegistry, Paths,
    bus::{BusConfig, Delivery, EventBus, Subscription},
    canopy::CanopyService,
    catalog_events::CatalogEvents,
    ctx::RequestCtx,
    secrets::{
        SecretError,
        sealed::{KeyStore, MemoryKeyStore, SealedVault, SlotKey, VaultKeys},
        vault::{FileVault, Vault},
    },
};
use fleet_harness::{endpoint::Secret, fake::FakeDriver};
use fleet_proc::Supervisor;
use fleet_protocol::{
    error::ErrorCode,
    event::{Epoch, SubscriptionFilter},
    request::RequestBody as R,
    response::ResponseBody as S,
};
use fleet_store::{Store, StoreConfig};
use futures::FutureExt as _;
use parking_lot::{Condvar, Mutex};
use rusqlite::OptionalExtension as _;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream},
    sync::Notify,
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);
struct CaptureWriter(Capture);
impl std::io::Write for CaptureWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.0.lock().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Capture {
    type Writer = CaptureWriter;
    fn make_writer(&'a self) -> Self::Writer {
        CaptureWriter(self.clone())
    }
}

#[derive(Default)]
struct ProviderState {
    expected: Mutex<HashMap<String, (String, String)>>,
    tokens: Mutex<Vec<String>>,
    revoked: Mutex<Vec<String>>,
    requests: AtomicUsize,
    connections: AtomicUsize,
    exchanges: AtomicUsize,
    revoke_status: AtomicU16,
    exchange_status: AtomicU16,
    hold_exchange: AtomicBool,
    reuse_token: AtomicBool,
    invalid_account: AtomicBool,
    exchange_entered: Notify,
    exchange_release: Notify,
    account_status: AtomicU16,
    entitlements_status: AtomicU16,
    account_body: Mutex<Value>,
    entitlements_body: Mutex<Value>,
    bare_401: AtomicBool,
    account_reads: AtomicUsize,
    entitlements_reads: AtomicUsize,
    hold_account: AtomicBool,
    account_entered: Notify,
    account_release: Notify,
    signals: Mutex<Vec<Value>>,
    signal_status: AtomicU16,
    hold_signal: AtomicBool,
    signal_entered: Notify,
    signal_release: Notify,
    web_origin: Mutex<String>,
    web_status: AtomicU16,
    web_paths: Mutex<Vec<String>>,
    web_links: Mutex<Vec<String>>,
    hold_web: AtomicBool,
    web_entered: Notify,
    web_release: Notify,
    ingests: Mutex<Vec<IngestRequest>>,
    ingest_replies: Mutex<VecDeque<IngestReply>>,
    hold_ingest: AtomicBool,
    ingest_entered: Notify,
    ingest_release: Notify,
}

#[derive(Debug, Clone, PartialEq)]
struct IngestRequest {
    body: Value,
    bearer: String,
}

#[derive(Debug, Clone)]
struct IngestReply {
    status: Option<u16>,
    code: Option<String>,
}
struct Provider {
    origin: Origin,
    state: Arc<ProviderState>,
    stop: CancellationToken,
}
impl Drop for Provider {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
impl Provider {
    async fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = Origin::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let state = Arc::new(ProviderState::default());
        state.revoke_status.store(204, Ordering::SeqCst);
        state.exchange_status.store(200, Ordering::SeqCst);
        state.signal_status.store(202, Ordering::SeqCst);
        state.account_status.store(200, Ordering::SeqCst);
        state.entitlements_status.store(200, Ordering::SeqCst);
        state.web_status.store(200, Ordering::SeqCst);
        *state.web_origin.lock() = origin.as_str().into();
        *state.account_body.lock() = json!({
            "account":{"id":"account-1","name":"Example User","email":"user@example.com","role":"DEVELOPER"},
            "organizations":[{"id":"org-1","name":"Example Org"}],
            "personalOrganizationId":"org-1", "teams":[], "capabilities":["chat"],
            "enforcedSettings":[]
        });
        *state.entitlements_body.lock() = json!({
            "capabilities":["remote_control","data_sync_control"],
            "plan":{"key":"pro","displayName":"Pro"}
        });
        let stop = CancellationToken::new();
        let task_state = Arc::clone(&state);
        let task_stop = stop.clone();
        tokio::spawn(async move {
            loop {
                let accepted = tokio::select! { () = task_stop.cancelled() => return, accepted = listener.accept() => accepted };
                let (stream, _) = accepted.unwrap();
                task_state.connections.fetch_add(1, Ordering::SeqCst);
                let state = Arc::clone(&task_state);
                tokio::spawn(async move {
                    provider_request(stream, state).await;
                });
            }
        });
        Self {
            origin,
            state,
            stop,
        }
    }
    fn callback(&self, started: &CanopySignInStarted) -> String {
        let query = query(&started.authorize_url);
        assert_eq!(query["code_challenge_method"], "S256");
        assert_eq!(query["client_name"], "Fleet");
        assert!(uuid::Uuid::parse_str(&query["client_device_id"]).is_ok());
        assert_eq!(query["client_version"], env!("CARGO_PKG_VERSION"));
        assert_ne!(query["client_hostname"], "");
        assert_eq!(query["redirect_uri"], started.redirect_uri);
        let code = uuid::Builder::from_random_bytes(rand::random())
            .into_uuid()
            .to_string();
        self.state.expected.lock().insert(
            code.clone(),
            (
                query["code_challenge"].clone(),
                started.redirect_uri.clone(),
            ),
        );
        format!(
            "{}?code={code}&state={}",
            started.redirect_uri, query["state"]
        )
    }
    fn tokens(&self) -> Vec<String> {
        self.state.tokens.lock().clone()
    }
    fn ingests(&self) -> Vec<IngestRequest> {
        self.state.ingests.lock().clone()
    }
    fn reply_to_next_ingest(&self, status: u16, code: Option<&str>) {
        self.state.ingest_replies.lock().push_back(IngestReply {
            status: Some(status),
            code: code.map(str::to_owned),
        });
    }
    fn close_next_ingest(&self) {
        self.state.ingest_replies.lock().push_back(IngestReply {
            status: None,
            code: None,
        });
    }
    fn revoked(&self, key: &str) -> bool {
        self.state
            .revoked
            .lock()
            .iter()
            .any(|revoked| revoked == key)
    }
    async fn wait_revoked(&self, key: &str) {
        until(|| self.revoked(key)).await;
    }
}

fn decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'%' => {
                out.push(u8::from_str_radix(&value[index + 1..index + 3], 16).unwrap());
                index += 3;
            }
            b'+' => {
                out.push(b' ');
                index += 1;
            }
            byte => {
                out.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8(out).unwrap()
}
fn query(url: &str) -> HashMap<String, String> {
    url.split_once('?')
        .unwrap()
        .1
        .split('&')
        .map(|part| {
            let (name, value) = part.split_once('=').unwrap();
            (decode(name), decode(value))
        })
        .collect()
}

async fn provider_request(mut stream: TcpStream, state: Arc<ProviderState>) {
    let mut bytes = Vec::new();
    let (head_end, length) = loop {
        let mut chunk = [0; 4096];
        let count = stream.read(&mut chunk).await.unwrap();
        assert_ne!(count, 0);
        bytes.extend_from_slice(&chunk[..count]);
        if let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
            let head = std::str::from_utf8(&bytes[..end]).unwrap();
            let length = head
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .map_or(0, |(_, value)| value.trim().parse::<usize>().unwrap());
            break (end, length);
        }
    };
    while bytes.len() < head_end + 4 + length {
        let mut chunk = [0; 4096];
        let count = stream.read(&mut chunk).await.unwrap();
        assert_ne!(count, 0);
        bytes.extend_from_slice(&chunk[..count]);
    }
    state.requests.fetch_add(1, Ordering::SeqCst);
    let head = std::str::from_utf8(&bytes[..head_end]).unwrap();
    let first = head.lines().next().unwrap();
    let (status, body) = if first.starts_with("POST /api/v1/desktop-app/desktop-auth/token ") {
        let body: Value =
            serde_json::from_slice(&bytes[head_end + 4..head_end + 4 + length]).unwrap();
        let (challenge, redirect) = state
            .expected
            .lock()
            .remove(body["code"].as_str().unwrap())
            .expect("code belongs to an authorize URL");
        let calculated = data_encoding::BASE64URL_NOPAD.encode(&Sha256::digest(
            body["codeVerifier"].as_str().unwrap().as_bytes(),
        ));
        assert_eq!(
            calculated, challenge,
            "PKCE verifier must prove the authorize challenge"
        );
        assert_eq!(body["redirectUri"].as_str().unwrap(), redirect);
        let exchange_id = state.exchanges.fetch_add(1, Ordering::SeqCst) + 1;
        let token = if state.reuse_token.load(Ordering::SeqCst) {
            state.tokens.lock()[0].clone()
        } else {
            format!(
                "csk_{}",
                uuid::Builder::from_random_bytes(rand::random()).into_uuid()
            )
        };
        state.tokens.lock().push(token.clone());
        if state.hold_exchange.swap(false, Ordering::SeqCst) {
            state.exchange_entered.notify_one();
            state.exchange_release.notified().await;
        }
        let status = state.exchange_status.load(Ordering::SeqCst);
        if status == 200 && state.invalid_account.load(Ordering::SeqCst) {
            // A usable key whose account facts fleet cannot read.
            (status, serde_json::to_vec(&json!({"token":token,"userApiKey":{"id":format!("public-key-{exchange_id}")},"account":{"name":"Example User"},"organizations":[{"name":"no id"}]})).unwrap())
        } else if status == 200 {
            let mut response = state.account_body.lock().clone();
            response["token"] = json!(token);
            response["userApiKey"] = json!({"id":format!("public-key-{exchange_id}")});
            (status, serde_json::to_vec(&response).unwrap())
        } else {
            (status, br#"{"error":"synthetic refusal"}"#.to_vec())
        }
    } else if first.starts_with("POST /api/v1/desktop-app/auth-link ") {
        let headers: HashMap<_, _> = head
            .lines()
            .skip(1)
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.to_ascii_lowercase(), value.trim()))
            .collect();
        let bearer = headers["authorization"].strip_prefix("Bearer ").unwrap();
        assert!(state.tokens.lock().iter().any(|token| token == bearer));
        assert_eq!(headers["content-type"], "application/json");
        assert_eq!(headers["accept"], "application/json");
        assert_eq!(
            headers["user-agent"],
            format!(
                "fleet/{} ({})",
                env!("CARGO_PKG_VERSION"),
                "daemon-test-build"
            )
        );
        let body: Value =
            serde_json::from_slice(&bytes[head_end + 4..head_end + 4 + length]).unwrap();
        assert_eq!(body.as_object().unwrap().len(), 1);
        state
            .web_paths
            .lock()
            .push(body["redirectPath"].as_str().unwrap().into());
        let link = format!(
            "{}/api/v1/desktop-app/auth-link/consume?code={}",
            state.web_origin.lock(),
            uuid::Builder::from_random_bytes(rand::random()).into_uuid()
        );
        state.web_links.lock().push(link.clone());
        let status = state.web_status.load(Ordering::SeqCst);
        let body = if status == 200 {
            serde_json::to_vec(&json!({"url":link})).unwrap()
        } else if status == 401 && state.bare_401.load(Ordering::SeqCst) {
            b"<html>proxy refused authentication</html>".to_vec()
        } else {
            // Reflect the one-use credential to exercise error sanitization too.
            serde_json::to_vec(&json!({"error":link})).unwrap()
        };
        if state.hold_web.swap(false, Ordering::SeqCst) {
            state.web_entered.notify_one();
            state.web_release.notified().await;
        }
        (status, body)
    } else if first.starts_with("POST /api/v1/product-activity/turns ") {
        let headers: HashMap<_, _> = head
            .lines()
            .skip(1)
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.to_ascii_lowercase(), value.trim()))
            .collect();
        let bearer = headers["authorization"].strip_prefix("Bearer ").unwrap();
        assert!(state.tokens.lock().iter().any(|token| token == bearer));
        assert_eq!(headers["accept"], "application/json");
        assert_eq!(headers["content-type"], "application/json");
        assert_eq!(
            headers["user-agent"],
            format!(
                "fleet/{} ({})",
                env!("CARGO_PKG_VERSION"),
                "daemon-test-build"
            )
        );
        assert!(!headers.keys().any(|key| key.starts_with("x-canopy-client")));
        assert!(headers.keys().all(|name| matches!(
            name.as_str(),
            "authorization"
                | "accept"
                | "content-type"
                | "user-agent"
                | "host"
                | "content-length"
                | "connection"
                | "transfer-encoding"
        )));
        let signal: Value =
            serde_json::from_slice(&bytes[head_end + 4..head_end + 4 + length]).unwrap();
        assert_eq!(signal.as_object().unwrap().len(), 1);
        let key = signal["turnKey"].as_str().unwrap();
        assert_eq!(key.len(), 64);
        assert!(
            key.bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        );
        state.signals.lock().push(signal);
        let status = state.signal_status.load(Ordering::SeqCst);
        if state.hold_signal.swap(false, Ordering::SeqCst) {
            state.signal_entered.notify_one();
            state.signal_release.notified().await;
        }
        let body = if status == 401 && !state.bare_401.load(Ordering::SeqCst) {
            serde_json::to_vec(&json!({"error":bearer})).unwrap()
        } else {
            Vec::new()
        };
        (status, body)
    } else if first.starts_with("POST /api/v1/desktop-app/telemetry/ingest ") {
        let headers: HashMap<_, _> = head
            .lines()
            .skip(1)
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.to_ascii_lowercase(), value.trim()))
            .collect();
        let bearer = headers["authorization"]
            .strip_prefix("Bearer ")
            .unwrap()
            .to_owned();
        assert!(state.tokens.lock().iter().any(|token| token == &bearer));
        assert_eq!(headers["accept"], "application/json");
        assert_eq!(headers["content-type"], "application/json");
        assert_eq!(
            headers["user-agent"],
            format!(
                "fleet/{} ({})",
                env!("CARGO_PKG_VERSION"),
                "daemon-test-build"
            )
        );
        assert!(!headers.keys().any(|key| key.starts_with("x-canopy-client")));
        assert!(headers.keys().all(|name| matches!(
            name.as_str(),
            "authorization"
                | "accept"
                | "content-type"
                | "user-agent"
                | "host"
                | "content-length"
                | "connection"
                | "transfer-encoding"
        )));
        let body =
            serde_json::from_slice::<Value>(&bytes[head_end + 4..head_end + 4 + length]).unwrap();
        state.ingests.lock().push(IngestRequest { body, bearer });
        if state.hold_ingest.swap(false, Ordering::SeqCst) {
            state.ingest_entered.notify_one();
            state.ingest_release.notified().await;
        }
        let reply = state
            .ingest_replies
            .lock()
            .pop_front()
            .unwrap_or(IngestReply {
                status: Some(202),
                code: None,
            });
        let Some(status) = reply.status else {
            // Closing without an HTTP response exercises the network-error path.
            return;
        };
        let body = if status == 401 {
            br#"{"error":"synthetic unauthorized"}"#.to_vec()
        } else if let Some(code) = reply.code {
            serde_json::to_vec(&json!({"code": code})).unwrap()
        } else {
            Vec::new()
        };
        (status, body)
    } else if first.starts_with("GET /api/v1/desktop-app/account ")
        || first.starts_with("GET /api/v1/entitlements ")
    {
        let bearer = head
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
            .unwrap()
            .1
            .trim()
            .strip_prefix("Bearer ")
            .unwrap();
        assert!(
            state.tokens.lock().iter().any(|token| token == bearer),
            "probe uses a minted key"
        );
        let user_agent = head
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("user-agent"))
            .unwrap()
            .1
            .trim();
        assert_eq!(
            user_agent,
            format!(
                "fleet/{} ({})",
                env!("CARGO_PKG_VERSION"),
                "daemon-test-build"
            )
        );
        let account = first.starts_with("GET /api/v1/desktop-app/account ");
        let (status, response) = if account {
            state.account_reads.fetch_add(1, Ordering::SeqCst);
            (
                state.account_status.load(Ordering::SeqCst),
                state.account_body.lock().clone(),
            )
        } else {
            state.entitlements_reads.fetch_add(1, Ordering::SeqCst);
            (
                state.entitlements_status.load(Ordering::SeqCst),
                state.entitlements_body.lock().clone(),
            )
        };
        let body = if status == 200 {
            serde_json::to_vec(&response).unwrap()
        } else if status == 401 && state.bare_401.load(Ordering::SeqCst) {
            b"<html>proxy refused authentication</html>".to_vec()
        } else {
            // Even reflected credentials in server errors must not escape the client.
            serde_json::to_vec(&json!({"error": bearer})).unwrap()
        };
        if account && state.hold_account.swap(false, Ordering::SeqCst) {
            state.account_entered.notify_one();
            state.account_release.notified().await;
        }
        (status, body)
    } else {
        assert!(first.starts_with("DELETE /api/v1/desktop-app/desktop-auth/current-key "));
        let bearer = head
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
            .unwrap()
            .1
            .trim()
            .strip_prefix("Bearer ")
            .unwrap();
        state.revoked.lock().push(bearer.to_owned());
        (state.revoke_status.load(Ordering::SeqCst), Vec::new())
    };
    let head = format!(
        "HTTP/1.1 {status} Stub\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    if stream.write_all(head.as_bytes()).await.is_ok() {
        let _ = stream.write_all(&body).await;
    }
}

async fn browser(url: &str) -> String {
    let uri: http::Uri = url.parse().unwrap();
    let mut stream = TcpStream::connect(uri.authority().unwrap().as_str())
        .await
        .unwrap();
    stream
        .write_all(
            format!(
                "GET {} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
                uri.path_and_query().unwrap(),
                uri.authority().unwrap()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).await.unwrap();
    String::from_utf8(bytes).unwrap()
}
async fn until(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("condition completed");
}

async fn advance_maintenance_until(mut done: impl AsyncFnMut() -> bool, failure: &str) {
    // Tokio deadlines also advance with paused time; bound retries by wall time.
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(31)).await;
        tokio::time::resume();
        tokio::time::sleep(Duration::from_millis(50)).await;
        if done().await {
            return;
        }
        assert!(std::time::Instant::now() < deadline, "{failure}");
    }
}

struct Rig {
    temp: TempDir,
    db: Store,
    keys: Arc<MemoryKeyStore>,
    vault: Arc<dyn Vault>,
    service: Arc<CanopyService>,
    bus: EventBus,
    events: Subscription,
    saw_event: bool,
    shutdown: CancellationToken,
    public: Mutex<Vec<u8>>,
    capture: Capture,
    _tracing: tracing::subscriber::DefaultGuard,
}
impl Rig {
    async fn new(origin: Origin) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let keys = Arc::new(MemoryKeyStore::default());
        let vault = Arc::new(SealedVault::new(
            FileVault::open(temp.path().join("vault")).unwrap(),
            keys.clone(),
        ));
        Self::with_vault(temp, keys, vault, origin).await
    }
    async fn with_vault(
        temp: TempDir,
        keys: Arc<MemoryKeyStore>,
        vault: Arc<dyn Vault>,
        origin: Origin,
    ) -> Self {
        let capture = Capture::default();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .without_time()
            .with_ansi(false)
            .with_writer(capture.clone())
            .finish();
        tempfile::keep_log_lines();
        let tracing = tracing::subscriber::set_default(subscriber);
        let db = Store::open(temp.path().join("fleet.db"), StoreConfig::default()).unwrap();
        let bus = EventBus::new(Epoch(1), BusConfig::default());
        let events = bus
            .subscribe(
                SubscriptionFilter {
                    include_catalogs: true,
                    ..SubscriptionFilter::default()
                },
                None,
            )
            .unwrap();
        let shutdown = CancellationToken::new();
        let catalogs = CatalogEvents::new(bus.clone(), Duration::ZERO, Duration::ZERO);
        let service = CanopyService::open(
            db.clone(),
            Arc::clone(&vault),
            origin,
            "daemon-test-build",
            catalogs,
            shutdown.clone(),
        )
        .await
        .unwrap();
        Self {
            temp,
            db,
            keys,
            vault,
            service,
            bus,
            events,
            saw_event: false,
            shutdown,
            public: Mutex::new(Vec::new()),
            capture,
            _tracing: tracing,
        }
    }
    async fn reopen(&mut self, origin: Origin) {
        self.service.shutdown().await;
        self.shutdown = CancellationToken::new();
        self.vault = Arc::new(SealedVault::new(
            FileVault::open(self.temp.path().join("vault")).unwrap(),
            self.keys.clone(),
        ));
        self.service = CanopyService::open(
            self.db.clone(),
            Arc::clone(&self.vault),
            origin,
            "daemon-test-build",
            CatalogEvents::new(self.bus.clone(), Duration::ZERO, Duration::ZERO),
            self.shutdown.clone(),
        )
        .await
        .unwrap();
    }
    fn record(&self, value: &impl serde::Serialize) {
        self.public
            .lock()
            .extend(serde_json::to_vec(value).unwrap());
    }
    async fn sign_in(&self, provider: &Provider) -> CanopySignInResult {
        let started = self.service.start().await.unwrap();
        self.record(&started);
        let result = self
            .service
            .finish(started.attempt, provider.callback(&started))
            .await
            .unwrap();
        self.record(&result);
        result
    }
    async fn canopy_events(&mut self) -> usize {
        tokio::time::sleep(Duration::from_millis(1)).await;
        let mut count = 0;
        while let Some(Some(Delivery::Event(event))) = self.events.next().now_or_never() {
            self.saw_event = true;
            self.record(&event.body);
            count += usize::from(matches!(
                *event.body,
                fleet_protocol::event::EventBody::CatalogChanged(fleet_protocol::Catalog::Canopy)
            ));
        }
        count
    }
    async fn scan(&mut self, provider: &Provider) {
        self.record(&self.service.account().await);
        tokio::time::sleep(Duration::from_millis(1)).await;
        while let Some(Some(delivery)) = self.events.next().now_or_never() {
            if let Delivery::Event(event) = delivery {
                self.saw_event = true;
                self.record(&event.body);
            }
        }
        assert!(
            self.saw_event,
            "account changes publish catalog invalidations"
        );
        let rows = self
            .db
            .read(|conn| {
                let mut query = conn.prepare("SELECT value FROM kv")?;
                Ok(query
                    .query_map([], |row| row.get::<_, Vec<u8>>(0))?
                    .collect::<Result<Vec<_>, _>>()?)
            })
            .await
            .unwrap();
        let mut credentials = provider.tokens();
        for url in provider.state.web_links.lock().iter() {
            credentials.push(url.clone());
            credentials.extend(query(url).into_values());
        }
        let log = String::from_utf8_lossy(&self.capture.0.lock()).into_owned();
        assert!(log.contains("applied schema migration"), "no log capture");
        for token in credentials {
            for row in &rows {
                assert_lacks(row, &token);
            }
            assert_lacks(&self.public.lock(), &token);
            assert_lacks(&self.capture.0.lock(), &token);
            scan_files(self.temp.path(), &token);
        }
    }
}
fn assert_lacks(bytes: &[u8], token: &str) {
    assert!(
        !bytes
            .windows(token.len())
            .any(|window| window == token.as_bytes()),
        "a credential escaped its secret boundary"
    );
}
fn scan_files(root: &Path, token: &str) {
    for entry in std::fs::read_dir(root).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        if entry.file_type().unwrap().is_dir() {
            scan_files(&path, token);
        } else {
            #[cfg(windows)]
            let bytes = match std::fs::read(&path) {
                Ok(bytes) => bytes,
                Err(err) if err.raw_os_error() == Some(33) => {
                    match path.file_name().and_then(|name| name.to_str()) {
                        Some("fleet.db.writer-lock" | "fleet.db.open-lock") => {
                            assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);
                            continue;
                        }
                        // SQLite keeps only page numbers and lock marks here, no database content.
                        Some("fleet.db-shm") => continue,
                        _ => panic!("read {}: {err}", path.display()),
                    }
                }
                Err(err) => panic!("read {}: {err}", path.display()),
            };
            #[cfg(not(windows))]
            let bytes = std::fs::read(&path).unwrap();
            assert_lacks(&bytes, token);
        }
    }
}
fn signed_in(result: &CanopySignInResult) {
    assert!(matches!(result, CanopySignInResult::SignedIn { .. }));
}
fn cleanup(result: &CanopySignInResult) -> Option<&CanopyKeyCleanup> {
    match result {
        CanopySignInResult::SignedIn { cleanup, .. }
        | CanopySignInResult::ExchangeFailed { cleanup, .. }
        | CanopySignInResult::StorageUnavailable { cleanup }
        | CanopySignInResult::StorageFailed { cleanup } => cleanup.as_ref(),
        _ => None,
    }
}

#[tokio::test]
async fn browser_success_restart_no_network_and_sign_out_revoke() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    let started = rig.service.start().await.unwrap();
    let callback = provider.callback(&started);
    let browser = tokio::spawn(async move { browser(&callback).await });
    let result = rig.service.wait(started.attempt).await.unwrap();
    rig.record(&result);
    signed_in(&result);
    let page = browser.await.unwrap();
    assert!(page.starts_with("HTTP/1.1 200"));
    assert!(page.contains("Fleet is connected to Canopy"));
    rig.record(&page);
    let account = rig.service.account().await;
    let CanopyAccountState::SignedIn(account) = account.state else {
        panic!("account committed");
    };
    assert_eq!(account.account.id, "account-1");
    assert!(!account.expired);
    let before = provider.state.requests.load(Ordering::SeqCst);
    let device = rig
        .db
        .read(|conn| fleet_store::kv::get(conn, "canopy.device_id"))
        .await
        .unwrap();
    rig.reopen(provider.origin.clone()).await;
    assert!(matches!(
        rig.service.account().await.state,
        CanopyAccountState::SignedIn(_)
    ));
    assert_eq!(provider.state.requests.load(Ordering::SeqCst), before);
    assert_eq!(
        device,
        rig.db
            .read(|conn| fleet_store::kv::get(conn, "canopy.device_id"))
            .await
            .unwrap()
    );
    let raw = std::fs::read(
        rig.temp
            .path()
            .join("vault")
            .join(FileVault::filename(&format!(
                "canopy/{}/api-key",
                provider.origin.key()
            ))),
    )
    .unwrap();
    assert!(raw.starts_with(b"fleet-sealed:"));
    for token in provider.tokens() {
        assert_lacks(&raw, &token);
    }
    rig.scan(&provider).await;
    let result = rig.service.sign_out(false).await.unwrap();
    rig.record(&result);
    assert!(result.revoked);
    assert!(provider.revoked(&provider.tokens()[0]));
    assert!(matches!(
        rig.service.account().await.state,
        CanopyAccountState::SignedOut { reason: None }
    ));
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn committed_account_changes_survive_pending_and_cancelled_sign_ins() {
    let provider = Provider::new().await;
    let rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);

    let first = rig.service.account().await.last_change.unwrap();
    let identity = CanopyIdentity {
        email: "user@example.com".into(),
        organization: Some("Example Org".into()),
    };
    assert_eq!(first.seq, 1);
    assert_eq!(first.kind, CanopyChangeKind::SignedIn);
    assert_eq!(first.account, Some(identity.clone()));
    assert_eq!(first.previous, None);

    let pending = rig.service.start().await.unwrap();
    assert_eq!(rig.service.account().await.last_change, Some(first.clone()));
    rig.service.cancel(pending.attempt).await.unwrap();
    assert_eq!(rig.service.account().await.last_change, Some(first));

    signed_in(&rig.sign_in(&provider).await);
    let replaced = rig.service.account().await.last_change.unwrap();
    assert_eq!(replaced.seq, 2);
    assert_eq!(replaced.kind, CanopyChangeKind::Replaced);
    assert_eq!(replaced.account, Some(identity.clone()));
    assert_eq!(replaced.previous, Some(identity.clone()));

    rig.service.sign_out(false).await.unwrap();
    let signed_out = rig.service.account().await.last_change.unwrap();
    assert_eq!(signed_out.seq, 3);
    assert_eq!(signed_out.kind, CanopyChangeKind::SignedOut);
    assert_eq!(signed_out.account, None);
    assert_eq!(signed_out.previous, Some(identity));

    rig.service.shutdown().await;
}

#[tokio::test]
async fn failed_revoke_still_signs_out_and_resign_in_revokes_previous_key() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    let first = provider.tokens()[0].clone();
    signed_in(&rig.sign_in(&provider).await);
    provider.wait_revoked(&first).await;
    provider.state.revoke_status.store(500, Ordering::SeqCst);
    let result = rig.service.sign_out(false).await.unwrap();
    rig.record(&result);
    assert!(!result.revoked);
    assert!(result.error.is_some());
    assert!(matches!(
        rig.service.account().await.state,
        CanopyAccountState::SignedOut { .. }
    ));
    let change = rig.service.account().await.last_change.unwrap();
    assert_eq!(change.seq, 3);
    assert_eq!(change.kind, CanopyChangeKind::SignedOut);
    assert_eq!(
        change.previous,
        Some(CanopyIdentity {
            email: "user@example.com".into(),
            organization: Some("Example Org".into()),
        })
    );
    rig.reopen(provider.origin.clone()).await;
    assert!(matches!(
        rig.service.account().await.state,
        CanopyAccountState::SignedOut { .. }
    ));
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn paste_rejects_malformed_url_and_mismatched_state_without_claiming() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    let started = rig.service.start().await.unwrap();
    for bad in [
        "not a callback".into(),
        format!("{}?code=unused&state=wrong", started.redirect_uri),
    ] {
        let error = rig.service.finish(started.attempt, bad).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidRequest);
        rig.public.lock().extend(error.to_string().as_bytes());
        assert!(matches!(
            rig.service.account().await.state,
            CanopyAccountState::SigningIn { .. }
        ));
    }
    let result = rig
        .service
        .finish(started.attempt, provider.callback(&started))
        .await
        .unwrap();
    rig.record(&result);
    signed_in(&result);
    assert_eq!(provider.state.exchanges.load(Ordering::SeqCst), 1);
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn cancel_replace_expire_and_shutdown_resolve_pending_attempts() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    let first = rig.service.start().await.unwrap();
    let second = rig.service.start().await.unwrap();
    assert_eq!(
        rig.service.wait(first.attempt).await.unwrap(),
        CanopySignInResult::Replaced
    );
    rig.service.cancel(second.attempt).await.unwrap();
    assert_eq!(
        rig.service.wait(second.attempt).await.unwrap(),
        CanopySignInResult::Cancelled
    );
    let third = rig.service.start().await.unwrap();
    tokio::time::pause();
    tokio::time::advance(fleet_oauth::DEFAULT_CALLBACK_TIMEOUT + Duration::from_secs(1)).await;
    assert_eq!(
        rig.service.wait(third.attempt).await.unwrap(),
        CanopySignInResult::Expired
    );
    tokio::time::resume();
    let fourth = rig.service.start().await.unwrap();
    rig.service.shutdown().await;
    assert_eq!(
        rig.service.wait(fourth.attempt).await.unwrap(),
        CanopySignInResult::Cancelled
    );
    assert_eq!(
        rig.service.start().await.unwrap_err().code,
        ErrorCode::Unavailable
    );
    assert_eq!(provider.state.requests.load(Ordering::SeqCst), 0);
    rig.scan(&provider).await;
}

#[tokio::test]
async fn replaced_cancelled_and_logged_out_late_exchanges_revoke_their_new_keys() {
    for outcome in ["replace", "cancel", "logout"] {
        let provider = Provider::new().await;
        let mut rig = Rig::new(provider.origin.clone()).await;
        let started = rig.service.start().await.unwrap();
        let callback = provider.callback(&started);
        provider.state.hold_exchange.store(true, Ordering::SeqCst);
        let service = Arc::clone(&rig.service);
        let pending =
            tokio::spawn(async move { service.finish(started.attempt, callback).await.unwrap() });
        provider.state.exchange_entered.notified().await;
        match outcome {
            "replace" => {
                let next = rig.service.start().await.unwrap();
                rig.service.cancel(next.attempt).await.unwrap();
            }
            "cancel" => rig.service.cancel(started.attempt).await.unwrap(),
            _ => {
                rig.service.sign_out(false).await.unwrap();
            }
        }
        provider.state.exchange_release.notify_one();
        let result = pending.await.unwrap();
        rig.record(&result);
        assert_eq!(
            result,
            if outcome == "replace" {
                CanopySignInResult::Replaced
            } else {
                CanopySignInResult::Cancelled
            }
        );
        provider.wait_revoked(&provider.tokens()[0]).await;
        assert!(matches!(
            rig.service.account().await.state,
            CanopyAccountState::SignedOut { .. }
        ));
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn unavailable_storage_refuses_start_before_any_provider_work() {
    let provider = Provider::new().await;
    let temp = tempfile::tempdir().unwrap();
    let keys = Arc::new(MemoryKeyStore::unavailable("synthetic locked store"));
    let vault = Arc::new(SealedVault::new(
        FileVault::open(temp.path().join("vault")).unwrap(),
        keys.clone(),
    ));
    let mut rig = Rig::with_vault(temp, keys, vault, provider.origin.clone()).await;
    let error = rig.service.start().await.unwrap_err();
    assert_eq!(error.code, ErrorCode::Unavailable);
    rig.public.lock().extend(error.to_string().as_bytes());
    assert!(matches!(
        rig.service.account().await.state,
        CanopyAccountState::SignedOut {
            reason: Some(CanopySignOutReason::StorageUnavailable)
        }
    ));
    assert_eq!(provider.state.requests.load(Ordering::SeqCst), 0);
    assert!(rig.service.sign_out(false).await.is_ok());
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[derive(Debug)]
struct FailWrites {
    vault: Arc<dyn Vault>,
    mode: AtomicUsize,
    writes: AtomicUsize,
    delete_failures: AtomicUsize,
}
impl Vault for FailWrites {
    fn put(&self, id: &str, value: &Secret) -> Result<(), SecretError> {
        match self.mode.load(Ordering::SeqCst) {
            1 => Err(SecretError::SecureStorage("synthetic locked store".into())),
            2 => Err(SecretError::Unavailable("synthetic failed write".into())),
            3 if self.writes.fetch_add(1, Ordering::SeqCst) > 0 => {
                Err(SecretError::Unavailable("synthetic failed restore".into()))
            }
            mode @ (4 | 5) => {
                self.vault.put(id, value)?;
                if mode == 4 {
                    self.mode.store(0, Ordering::SeqCst);
                }
                Err(SecretError::Unavailable(
                    "synthetic failure after replacement".into(),
                ))
            }
            _ => self.vault.put(id, value),
        }
    }
    fn get(&self, id: &str) -> Result<Option<Secret>, SecretError> {
        match self.mode.load(Ordering::SeqCst) {
            6 => Err(SecretError::SecureStorage("synthetic read refusal".into())),
            7 => Err(SecretError::Unavailable("synthetic read failure".into())),
            _ => self.vault.get(id),
        }
    }
    fn delete(&self, id: &str) -> Result<(), SecretError> {
        if self.mode.load(Ordering::SeqCst) == 8 {
            self.delete_failures.fetch_add(1, Ordering::SeqCst);
            Err(SecretError::Unavailable("synthetic delete failure".into()))
        } else {
            self.vault.delete(id)
        }
    }
    fn writable(&self, id: &str) -> Result<(), SecretError> {
        self.vault.writable(id)
    }
    fn key_ready(&self) -> bool {
        self.vault.key_ready()
    }
}
#[tokio::test]
async fn failed_vault_writes_revoke_new_key_and_preserve_previous_sign_in() {
    for mode in [1, 2, 4, 5] {
        let provider = Provider::new().await;
        let temp = tempfile::tempdir().unwrap();
        let keys = Arc::new(MemoryKeyStore::default());
        let sealed = Arc::new(SealedVault::new(
            FileVault::open(temp.path().join("vault")).unwrap(),
            keys.clone(),
        ));
        let vault = Arc::new(FailWrites {
            vault: sealed,
            mode: AtomicUsize::new(0),
            writes: AtomicUsize::new(0),
            delete_failures: AtomicUsize::new(0),
        });
        let mut rig = Rig::with_vault(temp, keys, vault.clone(), provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        let before = rig.service.account().await;
        vault.mode.store(mode, Ordering::SeqCst);
        let result = rig.sign_in(&provider).await;
        assert!(if mode == 1 {
            matches!(result, CanopySignInResult::StorageUnavailable { .. })
        } else {
            matches!(result, CanopySignInResult::StorageFailed { .. })
        });
        assert!(provider.revoked(&provider.tokens()[1]));
        assert!(!provider.revoked(&provider.tokens()[0]));
        assert_eq!(rig.service.account().await, before);
        rig.reopen(provider.origin.clone()).await;
        assert_restored_account(&rig.service.account().await, &before);
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn failed_kv_commit_restores_old_vault_key_and_revokes_new_key() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    let before = rig.service.account().await;
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("CREATE TRIGGER refuse_canopy BEFORE INSERT ON kv WHEN NEW.key LIKE 'canopy.account/%' BEGIN SELECT RAISE(FAIL, 'synthetic storage failure'); END;").unwrap();
    assert!(matches!(
        rig.sign_in(&provider).await,
        CanopySignInResult::StorageFailed { .. }
    ));
    assert_eq!(rig.service.account().await, before);
    assert!(provider.revoked(&provider.tokens()[1]));
    conn.execute_batch("DROP TRIGGER refuse_canopy").unwrap();
    rig.reopen(provider.origin.clone()).await;
    assert_restored_account(&rig.service.account().await, &before);
    let stored = rig
        .vault
        .get(&format!("canopy/{}/api-key", provider.origin.key()))
        .unwrap()
        .unwrap();
    let record: Value =
        serde_json::from_str(stored.expose()).expect("sealed credential is a JSON record");
    let restored_original_key = record["token"].as_str() == Some(provider.tokens()[0].as_str());
    let CanopyAccountState::SignedIn(before_account) = &before.state else {
        panic!("previous account is signed in");
    };
    assert_eq!(record["key_id"], before_account.key_id);
    assert!(
        restored_original_key,
        "rollback must restore the previous credential"
    );
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn origin_switch_keeps_previous_account_and_one_sided_storage_is_signed_out() {
    let provider = Provider::new().await;
    let other = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    let original = rig.service.account().await;
    let requests = provider.state.requests.load(Ordering::SeqCst);
    rig.reopen(other.origin.clone()).await;
    assert!(matches!(
        rig.service.account().await.state,
        CanopyAccountState::SignedOut { .. }
    ));
    rig.reopen(provider.origin.clone()).await;
    assert_restored_account(&rig.service.account().await, &original);
    assert_eq!(provider.state.requests.load(Ordering::SeqCst), requests);
    rig.vault
        .delete(&format!("canopy/{}/api-key", provider.origin.key()))
        .unwrap();
    rig.reopen(provider.origin.clone()).await;
    assert!(matches!(
        rig.service.account().await.state,
        CanopyAccountState::SignedOut { .. }
    ));
    rig.scan(&provider).await;
    rig.scan(&other).await;
    rig.service.shutdown().await;
}

#[derive(Debug, Default)]
struct PromptKeys {
    keys: MemoryKeyStore,
    answered: Mutex<bool>,
    answer: Condvar,
}
impl KeyStore for PromptKeys {
    fn load(&self) -> Result<Option<SlotKey>, SecretError> {
        let mut answered = self.answered.lock();
        self.answer.wait_while(&mut answered, |ready| !*ready);
        drop(answered);
        self.keys.load()
    }
    fn store(&self, key: &SlotKey) -> Result<(), SecretError> {
        self.keys.store(key)
    }
}
async fn late_keychain_recovery(recovery: &str) {
    let provider = Provider::new().await;
    let temp = tempfile::tempdir().unwrap();
    let keys = Arc::new(PromptKeys::default());
    *keys.answered.lock() = true;
    let sealed = || {
        Arc::new(
            SealedVault::new(
                FileVault::open(temp.path().join("vault")).unwrap(),
                keys.clone(),
            )
            .with_load_timeout(Duration::from_millis(20)),
        )
    };
    let mut rig = Rig::with_vault(
        tempfile::tempdir().unwrap(),
        Arc::new(MemoryKeyStore::default()),
        sealed(),
        provider.origin.clone(),
    )
    .await;
    signed_in(&rig.sign_in(&provider).await);
    let before = rig.service.account().await;
    rig.service.shutdown().await;
    *keys.answered.lock() = false;
    rig.vault = sealed();
    rig.service = CanopyService::open(
        rig.db.clone(),
        Arc::clone(&rig.vault),
        provider.origin.clone(),
        "daemon-test-build",
        CatalogEvents::new(rig.bus.clone(), Duration::ZERO, Duration::ZERO),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(matches!(
        rig.service.account().await.state,
        CanopyAccountState::SignedOut {
            reason: Some(CanopySignOutReason::StorageUnavailable)
        }
    ));
    let calls = provider.state.requests.load(Ordering::SeqCst);
    *keys.answered.lock() = true;
    keys.answer.notify_all();
    until(|| keys.keys.loads() == 2).await;
    if recovery == "maintenance" {
        until(|| rig.vault.key_ready()).await;
        tokio::time::sleep(Duration::from_millis(1)).await;
        while let Some(Some(_)) = rig.events.next().now_or_never() {}
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(31)).await;
        tokio::time::resume();
        // Observe the announcement before making any account request.
        let event = tokio::time::timeout(Duration::from_secs(3), rig.events.next())
            .await
            .expect("maintenance announces keychain recovery without a request")
            .unwrap();
        let Delivery::Event(event) = event else {
            panic!("catalog event")
        };
        assert!(matches!(
            *event.body,
            fleet_protocol::event::EventBody::CatalogChanged(fleet_protocol::Catalog::Canopy)
        ));
        rig.record(&event.body);
        rig.saw_event = true;
        assert_restored_account(&rig.service.account().await, &before);
        assert_eq!(provider.state.requests.load(Ordering::SeqCst), calls);
    } else if recovery == "account" {
        tokio::time::timeout(Duration::from_secs(3), async {
            while rig.service.account().await.state != before.state {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_restored_account(&rig.service.account().await, &before);
        assert_eq!(provider.state.requests.load(Ordering::SeqCst), calls);
    } else {
        // Start must restore K1 without an intervening account read.
        let started = rig.service.start().await.unwrap();
        let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
        if recovery == "failed_save" {
            conn.execute_batch("CREATE TRIGGER refuse_canopy BEFORE INSERT ON kv WHEN NEW.key LIKE 'canopy.account/%' BEGIN SELECT RAISE(FAIL, 'synthetic storage failure'); END;").unwrap();
        }
        let result = rig
            .service
            .finish(started.attempt, provider.callback(&started))
            .await
            .unwrap();
        rig.record(&result);
        if recovery == "start" {
            signed_in(&result);
            provider.wait_revoked(&provider.tokens()[0]).await;
        } else {
            assert!(matches!(result, CanopySignInResult::StorageFailed { .. }));
            assert!(provider.revoked(&provider.tokens()[1]));
            assert!(!provider.revoked(&provider.tokens()[0]));
            assert_restored_account(&rig.service.account().await, &before);
            conn.execute_batch("DROP TRIGGER refuse_canopy").unwrap();
            rig.service.shutdown().await;
            rig.vault = sealed();
            rig.service = CanopyService::open(
                rig.db.clone(),
                Arc::clone(&rig.vault),
                provider.origin.clone(),
                "daemon-test-build",
                CatalogEvents::new(rig.bus.clone(), Duration::ZERO, Duration::ZERO),
                CancellationToken::new(),
            )
            .await
            .unwrap();
            assert_restored_account(&rig.service.account().await, &before);
        }
    }
    rig.scan(&provider).await;
    for token in provider.tokens() {
        scan_files(temp.path(), &token);
    }
    rig.service.shutdown().await;
}

#[tokio::test]
async fn late_keychain_answer_restores_stored_account_without_prompting_or_network() {
    late_keychain_recovery("account").await;
}

#[tokio::test]
async fn late_keychain_maintenance_restores_and_announces_without_a_request() {
    late_keychain_recovery("maintenance").await;
}

#[tokio::test]
async fn corrupt_vault_header_maintenance_stays_signed_out_without_catalog_events() {
    #[derive(Debug)]
    struct CountReads {
        vault: Arc<dyn Vault>,
        reads: AtomicUsize,
    }
    impl Vault for CountReads {
        fn put(&self, id: &str, value: &Secret) -> Result<(), SecretError> {
            self.vault.put(id, value)
        }
        fn get(&self, id: &str) -> Result<Option<Secret>, SecretError> {
            let result = self.vault.get(id);
            self.reads.fetch_add(1, Ordering::SeqCst);
            result
        }
        fn delete(&self, id: &str) -> Result<(), SecretError> {
            self.vault.delete(id)
        }
        fn writable(&self, id: &str) -> Result<(), SecretError> {
            self.vault.writable(id)
        }
        fn key_ready(&self) -> bool {
            self.vault.key_ready()
        }
    }

    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    rig.scan(&provider).await;
    rig.service.shutdown().await;
    // Match the corrupt-header case in the vault v2 tests, keeping the slot key.
    let raw = FileVault::open(rig.temp.path().join("vault")).unwrap();
    raw.put(
        fleet_daemon::secrets::sealed::HEADER_ID,
        &Secret::new("garbage"),
    )
    .unwrap();
    let vault = Arc::new(CountReads {
        vault: Arc::new(SealedVault::new(raw, rig.keys.clone())),
        reads: AtomicUsize::new(0),
    });
    rig.vault = vault.clone();
    rig.shutdown = CancellationToken::new();
    rig.service = CanopyService::open(
        rig.db.clone(),
        Arc::clone(&rig.vault),
        provider.origin.clone(),
        "daemon-test-build",
        CatalogEvents::new(rig.bus.clone(), Duration::ZERO, Duration::ZERO),
        rig.shutdown.clone(),
    )
    .await
    .unwrap();
    assert!(
        vault.key_ready(),
        "the keychain answered; only the header refuses"
    );
    let before = rig.service.account().await;
    assert!(matches!(
        before.state,
        CanopyAccountState::SignedOut {
            reason: Some(CanopySignOutReason::StorageUnavailable)
        }
    ));
    tokio::time::sleep(Duration::from_millis(1)).await;
    while let Some(Some(_)) = rig.events.next().now_or_never() {}
    let calls = provider.state.requests.load(Ordering::SeqCst);
    for _ in 0..2 {
        let reads = vault.reads.load(Ordering::SeqCst);
        // Prove maintenance retried before any request can trigger a retry.
        advance_maintenance_until(
            async || vault.reads.load(Ordering::SeqCst) > reads,
            "maintenance retries the corrupt header within the real-time limit",
        )
        .await;
        // Taking the commit lock through account() also waits for the tick to settle.
        assert_eq!(rig.service.account().await, before);
    }
    tokio::time::sleep(Duration::from_millis(1)).await;
    let mut announcements = 0;
    while let Some(Some(Delivery::Event(event))) = rig.events.next().now_or_never() {
        rig.record(&event.body);
        if matches!(
            *event.body,
            fleet_protocol::event::EventBody::CatalogChanged(fleet_protocol::Catalog::Canopy)
        ) {
            announcements += 1;
        }
    }
    assert_eq!(
        announcements, 0,
        "unchanged storage refusals must stay quiet across maintenance ticks"
    );
    assert_eq!(provider.state.requests.load(Ordering::SeqCst), calls);
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn late_keychain_start_restores_and_revokes_previous_key() {
    late_keychain_recovery("start").await;
}

#[tokio::test]
async fn late_keychain_start_preserves_previous_key_after_failed_save() {
    late_keychain_recovery("failed_save").await;
}

#[tokio::test]
async fn kernel_dispatch_and_restart_use_one_shared_sealed_vault() {
    let capture = Capture::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .without_time()
        .with_ansi(false)
        .with_writer(capture.clone())
        .finish();
    tempfile::keep_log_lines();
    let _tracing = tracing::subscriber::set_default(subscriber);
    let provider = Provider::new().await;
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(temp.path().join("fleet"));
    let open = || {
        fleet_daemon::test_support::open(
            paths.clone(),
            DaemonConfig {
                build_id: "daemon-test-build".to_owned(),
                canopy_origin: provider.origin.clone(),
                vault_keys: VaultKeys::Ephemeral,
                ..DaemonConfig::default()
            },
            DriverRegistry::new().with(Arc::new(FakeDriver::default())),
            Supervisor::new(),
        )
    };
    let kernel = open().await.unwrap();
    let mut events = kernel
        .deps
        .bus
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .unwrap();
    let ctx = RequestCtx::internal();
    let S::CanopySignInStarted(started) = kernel.handle(&ctx, R::StartCanopySignIn).await.unwrap()
    else {
        panic!("start response");
    };
    let callback = provider.callback(&started);
    let browser = tokio::spawn(async move { browser(&callback).await });
    let response = kernel
        .handle(
            &ctx,
            R::WaitCanopySignIn {
                attempt: started.attempt,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        response,
        S::CanopySignInResult(CanopySignInResult::SignedIn { .. })
    ));
    let mut public = serde_json::to_vec(&response).unwrap();
    public.extend(browser.await.unwrap().as_bytes());
    let before = provider.state.requests.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1)).await;
    while let Some(Some(Delivery::Event(event))) = events.next().now_or_never() {
        public.extend(serde_json::to_vec(&event.body).unwrap());
    }
    for token in provider.tokens() {
        scan_files(temp.path(), &token);
    }
    until(|| String::from_utf8_lossy(&capture.0.lock()).contains("worktree index ready")).await;
    kernel.shutdown().await;
    drop(kernel);
    let kernel = open().await.unwrap();
    let mut events = kernel
        .deps
        .bus
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .unwrap();

    assert_eq!(provider.state.requests.load(Ordering::SeqCst), before);
    let response = kernel.handle(&ctx, R::GetCanopyAccount).await.unwrap();
    assert!(
        matches!(response, S::CanopyAccount(ref account) if matches!(account.state, CanopyAccountState::SignedIn(_)))
    );
    public.extend(serde_json::to_vec(&response).unwrap());
    let response = kernel.handle(&ctx, R::RefreshCanopyAccount).await.unwrap();
    let S::CanopyAccount(ref account) = response else {
        panic!("refresh account response")
    };
    assert!(signed_in_account(account).entitlements.is_some());
    public.extend(serde_json::to_vec(&response).unwrap());
    let response = kernel
        .handle(&ctx, R::OpenCanopyWeb { path: "/".into() })
        .await
        .unwrap();
    let S::CanopyWebLink(ref link) = response else {
        panic!("web link response");
    };
    assert!(
        provider.state.web_links.lock().as_slice() == [link.url.clone()],
        "minted link returned only to its caller"
    );
    let debug = format!("{response:?}");
    assert_lacks(debug.as_bytes(), &link.url);
    public.extend(debug.as_bytes());
    let S::CanopySignedOut(result) = kernel.handle(&ctx, R::CanopySignOut(None)).await.unwrap()
    else {
        panic!("sign-out response");
    };
    assert!(result.revoked);
    public.extend(serde_json::to_vec(&result).unwrap());
    let S::CanopySignInStarted(pending) = kernel.handle(&ctx, R::StartCanopySignIn).await.unwrap()
    else {
        panic!("start response");
    };
    let error = kernel
        .handle(
            &ctx,
            R::FinishCanopySignIn {
                attempt: pending.attempt,
                callback_url: "invalid callback".into(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidRequest);
    public.extend(error.to_string().as_bytes());
    assert!(matches!(
        kernel
            .handle(
                &ctx,
                R::CancelCanopySignIn {
                    attempt: pending.attempt
                }
            )
            .await
            .unwrap(),
        S::Ok
    ));
    let response = kernel
        .handle(
            &ctx,
            R::WaitCanopySignIn {
                attempt: pending.attempt,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        response,
        S::CanopySignInResult(CanopySignInResult::Cancelled)
    ));
    public.extend(serde_json::to_vec(&response).unwrap());
    tokio::time::sleep(Duration::from_millis(1)).await;
    while let Some(Some(Delivery::Event(event))) = events.next().now_or_never() {
        public.extend(serde_json::to_vec(&event.body).unwrap());
    }
    let rows = kernel
        .deps
        .store
        .read(|conn| {
            let mut query = conn.prepare("SELECT value FROM kv")?;
            Ok(query
                .query_map([], |row| row.get::<_, Vec<u8>>(0))?
                .collect::<Result<Vec<_>, _>>()?)
        })
        .await
        .unwrap();
    for token in provider
        .tokens()
        .into_iter()
        .chain(provider.state.web_links.lock().clone())
    {
        for row in &rows {
            assert_lacks(row, &token);
        }
        assert_lacks(&capture.0.lock(), &token);
        assert_lacks(&public, &token);
        scan_files(temp.path(), &token);
    }
    kernel.shutdown().await;
}

#[tokio::test]
async fn pasted_and_browser_callbacks_exchange_only_once() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    let started = rig.service.start().await.unwrap();
    let callback = provider.callback(&started);
    provider.state.hold_exchange.store(true, Ordering::SeqCst);
    let browser_url = callback.clone();
    let browser = tokio::spawn(async move { browser(&browser_url).await });
    provider.state.exchange_entered.notified().await;
    let terminal_callback = callback.clone();
    let service = Arc::clone(&rig.service);
    let paste =
        tokio::spawn(async move { service.finish(started.attempt, callback).await.unwrap() });
    provider.state.exchange_release.notify_one();
    let result = paste.await.unwrap();
    rig.record(&result);
    signed_in(&result);
    assert!(browser.await.unwrap().starts_with("HTTP/1.1 200"));
    assert_eq!(provider.state.exchanges.load(Ordering::SeqCst), 1);
    let waited = rig.service.wait(started.attempt).await.unwrap();
    assert_eq!(waited, result);
    let finished = rig
        .service
        .finish(started.attempt, terminal_callback)
        .await
        .unwrap();
    assert_eq!(finished, waited);
    assert_eq!(rig.service.wait(started.attempt).await.unwrap(), waited);
    rig.record(&finished);
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn failed_kv_rollback_deletes_both_records_and_signs_out() {
    let provider = Provider::new().await;
    let temp = tempfile::tempdir().unwrap();
    let keys = Arc::new(MemoryKeyStore::default());
    let sealed = Arc::new(SealedVault::new(
        FileVault::open(temp.path().join("vault")).unwrap(),
        keys.clone(),
    ));
    let vault = Arc::new(FailWrites {
        vault: sealed,
        mode: AtomicUsize::new(0),
        writes: AtomicUsize::new(0),
        delete_failures: AtomicUsize::new(0),
    });
    let mut rig = Rig::with_vault(temp, keys, vault.clone(), provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("CREATE TRIGGER refuse_canopy BEFORE INSERT ON kv WHEN NEW.key LIKE 'canopy.account/%' BEGIN SELECT RAISE(FAIL, 'synthetic storage failure'); END;").unwrap();
    vault.mode.store(3, Ordering::SeqCst);
    assert!(matches!(
        rig.sign_in(&provider).await,
        CanopySignInResult::StorageFailed { .. }
    ));
    assert!(provider.revoked(&provider.tokens()[1]));
    assert!(provider.revoked(&provider.tokens()[0]));
    let signed_out = rig.service.account().await;
    assert!(matches!(
        signed_out.state,
        CanopyAccountState::SignedOut { .. }
    ));
    let change = signed_out.last_change.unwrap();
    assert_eq!(change.seq, 2);
    assert_eq!(change.kind, CanopyChangeKind::SignedOut);
    assert_eq!(
        change.previous,
        Some(CanopyIdentity {
            email: "user@example.com".into(),
            organization: Some("Example Org".into()),
        })
    );
    assert!(
        vault
            .get(&format!("canopy/{}/api-key", provider.origin.key()))
            .unwrap()
            .is_none()
    );
    let id = format!("canopy.account/{}", provider.origin.key());
    assert!(
        rig.db
            .read(move |conn| fleet_store::kv::get(conn, &id))
            .await
            .unwrap()
            .is_none()
    );
    rig.reopen(provider.origin.clone()).await;
    assert!(matches!(
        rig.service.account().await.state,
        CanopyAccountState::SignedOut { .. }
    ));
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

async fn logout_after_boot_refusal(unlock: bool) {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    rig.service.shutdown().await;
    rig.keys.set_unavailable(Some("synthetic locked store"));
    rig.vault = Arc::new(
        SealedVault::new(
            FileVault::open(rig.temp.path().join("vault")).unwrap(),
            rig.keys.clone(),
        )
        .with_retry_after(Duration::ZERO),
    );
    rig.service = CanopyService::open(
        rig.db.clone(),
        Arc::clone(&rig.vault),
        provider.origin.clone(),
        "daemon-test-build",
        CatalogEvents::new(rig.bus.clone(), Duration::ZERO, Duration::ZERO),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(matches!(
        rig.service.account().await.state,
        CanopyAccountState::SignedOut {
            reason: Some(CanopySignOutReason::StorageUnavailable)
        }
    ));
    let account_id = format!("canopy.account/{}", provider.origin.key());
    if unlock {
        rig.keys.set_unavailable(None);
    } else {
        // A locked keychain hides the key: refuse and keep it to revoke later.
        let refused = rig.service.sign_out(false).await.unwrap_err();
        assert_eq!(refused.code, ErrorCode::Unavailable);
        rig.public.lock().extend(refused.to_string().as_bytes());
        assert!(provider.state.revoked.lock().is_empty());
        let row = account_id.clone();
        assert!(
            rig.db
                .read(move |conn| fleet_store::kv::get(conn, &row))
                .await
                .unwrap()
                .is_some()
        );
    }
    let result = rig.service.sign_out(!unlock).await.unwrap();
    rig.record(&result);
    assert_eq!(result.revoked, unlock);
    assert_eq!(
        result.error.as_deref(),
        if unlock {
            None
        } else {
            Some("storage_unavailable")
        }
    );
    assert_eq!(provider.revoked(&provider.tokens()[0]), unlock);
    assert!(
        rig.vault
            .get(&format!("canopy/{}/api-key", provider.origin.key()))
            .unwrap()
            .is_none()
    );
    assert!(
        rig.db
            .read(move |conn| fleet_store::kv::get(conn, &account_id))
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        rig.service.account().await.state,
        CanopyAccountState::SignedOut { reason: None }
    ));
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn logout_reads_stored_key_after_unlock() {
    logout_after_boot_refusal(true).await;
}

#[tokio::test]
async fn logout_reports_unreadable_stored_key_after_local_delete() {
    logout_after_boot_refusal(false).await;
}

async fn restore_rejects_mismatched_records(change_origin: bool) {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    let vault_id = format!("canopy/{}/api-key", provider.origin.key());
    let account_id = format!("canopy.account/{}", provider.origin.key());
    if change_origin {
        let read_id = account_id.clone();
        let row = rig
            .db
            .read(move |conn| fleet_store::kv::get(conn, &read_id))
            .await
            .unwrap()
            .unwrap();
        let mut value: Value = serde_json::from_slice(&row).unwrap();
        value["origin"] = json!("https://different.example");
        rig.db
            .write(fleet_store::WriteCmd::PutKv {
                key: account_id.clone(),
                value: serde_json::to_vec(&value).unwrap(),
            })
            .await
            .unwrap();
    } else {
        let mismatched = serde_json::to_string(
            &json!({"key_id":"different-key-id", "token":provider.tokens()[0]}),
        )
        .unwrap();
        rig.vault.put(&vault_id, &Secret::new(mismatched)).unwrap();
    }
    let requests = provider.state.requests.load(Ordering::SeqCst);
    rig.reopen(provider.origin.clone()).await;
    assert!(matches!(
        rig.service.account().await.state,
        CanopyAccountState::SignedOut { reason: None }
    ));
    assert_eq!(provider.state.requests.load(Ordering::SeqCst), requests);
    assert!(rig.vault.get(&vault_id).unwrap().is_some());
    assert!(
        rig.db
            .read(move |conn| fleet_store::kv::get(conn, &account_id))
            .await
            .unwrap()
            .is_some()
    );
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn restore_rejects_mismatched_vault_key_id() {
    restore_rejects_mismatched_records(false).await;
}

#[tokio::test]
async fn restore_rejects_mismatched_account_origin() {
    restore_rejects_mismatched_records(true).await;
}

#[tokio::test]
async fn logout_finishes_and_revokes_when_public_row_delete_fails() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    tokio::time::sleep(Duration::from_millis(1)).await;
    while let Some(Some(_)) = rig.events.next().now_or_never() {}
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("CREATE TRIGGER refuse_canopy_delete BEFORE DELETE ON kv WHEN OLD.key LIKE 'canopy.account/%' BEGIN SELECT RAISE(FAIL, 'synthetic storage failure'); END;").unwrap();
    let result = rig.service.sign_out(false).await.unwrap();
    rig.record(&result);
    assert!(result.revoked);
    assert!(provider.revoked(&provider.tokens()[0]));
    assert!(matches!(
        rig.service.account().await.state,
        CanopyAccountState::SignedOut { reason: None }
    ));
    tokio::time::sleep(Duration::from_millis(1)).await;
    let mut announced = false;
    while let Some(Some(Delivery::Event(event))) = rig.events.next().now_or_never() {
        rig.record(&event.body);
        announced |= matches!(
            *event.body,
            fleet_protocol::event::EventBody::CatalogChanged(fleet_protocol::Catalog::Canopy)
        );
    }
    assert!(announced, "logout publishes its committed account state");
    rig.saw_event |= announced;
    assert!(
        rig.vault
            .get(&format!("canopy/{}/api-key", provider.origin.key()))
            .unwrap()
            .is_none()
    );
    let account_id = format!("canopy.account/{}", provider.origin.key());
    assert!(
        rig.db
            .read(move |conn| fleet_store::kv::get(conn, &account_id))
            .await
            .unwrap()
            .is_some()
    );
    rig.reopen(provider.origin.clone()).await;
    assert!(matches!(
        rig.service.account().await.state,
        CanopyAccountState::SignedOut { reason: None }
    ));
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn resign_in_revokes_stored_keys_that_boot_did_not_restore() {
    for unrestored in ["one_sided", "key_id", "origin"] {
        let provider = Provider::new().await;
        let mut rig = Rig::new(provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        let account_id = format!("canopy.account/{}", provider.origin.key());
        if unrestored == "one_sided" {
            rig.db
                .write(fleet_store::WriteCmd::DeleteKv(account_id))
                .await
                .unwrap();
        } else {
            let read_id = account_id.clone();
            let row = rig
                .db
                .read(move |conn| fleet_store::kv::get(conn, &read_id))
                .await
                .unwrap()
                .unwrap();
            let mut row: Value = serde_json::from_slice(&row).unwrap();
            if unrestored == "key_id" {
                row["key_id"] = json!("mismatched-public-key-id");
            } else {
                row["origin"] = json!("https://different.example");
            }
            rig.db
                .write(fleet_store::WriteCmd::PutKv {
                    key: account_id,
                    value: serde_json::to_vec(&row).unwrap(),
                })
                .await
                .unwrap();
        }
        rig.reopen(provider.origin.clone()).await;
        assert!(matches!(
            rig.service.account().await.state,
            CanopyAccountState::SignedOut { reason: None }
        ));
        signed_in(&rig.sign_in(&provider).await);
        provider.wait_revoked(&provider.tokens()[0]).await;
        assert!(!provider.revoked(&provider.tokens()[1]));
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn previous_vault_read_failure_preserves_sign_in_and_revokes_new_key() {
    for mode in [6, 7] {
        let provider = Provider::new().await;
        let temp = tempfile::tempdir().unwrap();
        let keys = Arc::new(MemoryKeyStore::default());
        let sealed = Arc::new(SealedVault::new(
            FileVault::open(temp.path().join("vault")).unwrap(),
            keys.clone(),
        ));
        let vault = Arc::new(FailWrites {
            vault: sealed,
            mode: AtomicUsize::new(0),
            writes: AtomicUsize::new(0),
            delete_failures: AtomicUsize::new(0),
        });
        let mut rig = Rig::with_vault(temp, keys, vault.clone(), provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        let before = rig.service.account().await;
        vault.mode.store(mode, Ordering::SeqCst);
        let result = rig.sign_in(&provider).await;
        assert!(if mode == 6 {
            matches!(result, CanopySignInResult::StorageUnavailable { .. })
        } else {
            matches!(result, CanopySignInResult::StorageFailed { .. })
        });
        assert!(provider.revoked(&provider.tokens()[1]));
        assert!(!provider.revoked(&provider.tokens()[0]));
        assert_eq!(rig.service.account().await, before);
        vault.mode.store(0, Ordering::SeqCst);
        rig.reopen(provider.origin.clone()).await;
        assert_restored_account(&rig.service.account().await, &before);
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn failed_save_restores_unparseable_previous_vault_record() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    let vault_id = format!("canopy/{}/api-key", provider.origin.key());
    let opaque = Secret::new(format!("opaque-record:{}", provider.tokens()[0]));
    rig.vault.put(&vault_id, &opaque).unwrap();
    rig.reopen(provider.origin.clone()).await;
    assert!(matches!(
        rig.service.account().await.state,
        CanopyAccountState::SignedOut { reason: None }
    ));
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("CREATE TRIGGER refuse_canopy BEFORE INSERT ON kv WHEN NEW.key LIKE 'canopy.account/%' BEGIN SELECT RAISE(FAIL, 'synthetic storage failure'); END;").unwrap();
    assert!(matches!(
        rig.sign_in(&provider).await,
        CanopySignInResult::StorageFailed { .. }
    ));
    assert!(provider.revoked(&provider.tokens()[1]));
    let restored = rig
        .vault
        .get(&vault_id)
        .unwrap()
        .expect("previous opaque record retained");
    let identical = restored.expose() == opaque.expose();
    assert!(identical, "rollback preserves the complete previous record");
    rig.reopen(provider.origin.clone()).await;
    let restored = rig.vault.get(&vault_id).unwrap().unwrap();
    let identical = restored.expose() == opaque.expose();
    assert!(identical, "opaque previous record survives restart");
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn logout_finishes_when_vault_delete_fails_and_preserves_revoke_error() {
    for revoke_status in [204, 500] {
        let provider = Provider::new().await;
        let temp = tempfile::tempdir().unwrap();
        let keys = Arc::new(MemoryKeyStore::default());
        let sealed = Arc::new(SealedVault::new(
            FileVault::open(temp.path().join("vault")).unwrap(),
            keys.clone(),
        ));
        let vault = Arc::new(FailWrites {
            vault: sealed,
            mode: AtomicUsize::new(0),
            writes: AtomicUsize::new(0),
            delete_failures: AtomicUsize::new(0),
        });
        let mut rig = Rig::with_vault(temp, keys, vault.clone(), provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        vault.mode.store(8, Ordering::SeqCst);
        provider
            .state
            .revoke_status
            .store(revoke_status, Ordering::SeqCst);
        let result = rig.service.sign_out(false).await.unwrap();
        rig.record(&result);
        assert_eq!(result.revoked, revoke_status == 204);
        assert_eq!(
            result.error.as_deref(),
            if revoke_status == 204 {
                None
            } else {
                Some("status_500")
            }
        );
        assert!(provider.revoked(&provider.tokens()[0]));
        assert!(matches!(
            rig.service.account().await.state,
            CanopyAccountState::SignedOut { reason: None }
        ));
        let account_id = format!("canopy.account/{}", provider.origin.key());
        assert!(
            rig.db
                .read(move |conn| fleet_store::kv::get(conn, &account_id))
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            vault
                .get(&format!("canopy/{}/api-key", provider.origin.key()))
                .unwrap()
                .is_some()
        );
        rig.reopen(provider.origin.clone()).await;
        assert!(matches!(
            rig.service.account().await.state,
            CanopyAccountState::SignedOut { reason: None }
        ));
        provider.state.revoke_status.store(204, Ordering::SeqCst);
        let revokes = provider.state.revoked.lock().len();
        signed_in(&rig.sign_in(&provider).await);
        until(|| provider.state.revoked.lock().len() > revokes).await;
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn resign_in_keeps_cached_key_cleanup_when_vault_record_is_unusable() {
    for missing in [true, false] {
        let provider = Provider::new().await;
        let mut rig = Rig::new(provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        let id = format!("canopy/{}/api-key", provider.origin.key());
        if missing {
            rig.vault.delete(&id).unwrap();
        } else {
            rig.vault
                .put(&id, &Secret::new("malformed-record"))
                .unwrap();
        }
        signed_in(&rig.sign_in(&provider).await);
        provider.wait_revoked(&provider.tokens()[0]).await;
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn successful_exchange_does_not_revoke_an_unchanged_key() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    provider.state.reuse_token.store(true, Ordering::SeqCst);
    signed_in(&rig.sign_in(&provider).await);
    rig.service.shutdown().await;
    assert!(
        provider.state.revoked.lock().is_empty(),
        "the currently tracked credential must remain usable"
    );
    rig.scan(&provider).await;
}

#[tokio::test]
async fn failed_save_does_not_revoke_an_unchanged_previous_key() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    let before = rig.service.account().await;
    provider.state.reuse_token.store(true, Ordering::SeqCst);
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("CREATE TRIGGER refuse_canopy BEFORE INSERT ON kv WHEN NEW.key LIKE 'canopy.account/%' BEGIN SELECT RAISE(FAIL, 'synthetic storage failure'); END;").unwrap();
    assert!(matches!(
        rig.sign_in(&provider).await,
        CanopySignInResult::StorageFailed { .. }
    ));
    assert!(
        provider.state.revoked.lock().is_empty(),
        "a restored credential is still tracked"
    );
    rig.reopen(provider.origin.clone()).await;
    assert_restored_account(&rig.service.account().await, &before);
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn logout_reports_both_delete_failures_and_maintenance_retries_cleanup() {
    for revoke_status in [204, 500] {
        let provider = Provider::new().await;
        let temp = tempfile::tempdir().unwrap();
        let keys = Arc::new(MemoryKeyStore::default());
        let vault = Arc::new(FailWrites {
            vault: Arc::new(SealedVault::new(
                FileVault::open(temp.path().join("vault")).unwrap(),
                keys.clone(),
            )),
            mode: AtomicUsize::new(0),
            writes: AtomicUsize::new(0),
            delete_failures: AtomicUsize::new(0),
        });
        let mut rig = Rig::with_vault(temp, keys, vault.clone(), provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        let vault_id = format!("canopy/{}/api-key", provider.origin.key());
        let account_id = format!("canopy.account/{}", provider.origin.key());
        let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
        conn.execute_batch("CREATE TRIGGER refuse_canopy_delete BEFORE DELETE ON kv WHEN OLD.key LIKE 'canopy.account/%' BEGIN SELECT RAISE(FAIL, 'synthetic storage failure'); END;").unwrap();
        vault.mode.store(8, Ordering::SeqCst);
        provider
            .state
            .revoke_status
            .store(revoke_status, Ordering::SeqCst);
        let error = rig
            .service
            .sign_out(false)
            .await
            .expect_err("both deletes failed; logout must report incomplete durable cleanup");
        assert_eq!(error.code, ErrorCode::Internal);
        assert!(error.message.contains("run `fleet canopy logout` again"));
        assert!(error.message.contains(if revoke_status == 204 {
            "the key was revoked"
        } else {
            "Canopy did not revoke the key"
        }));
        rig.public
            .lock()
            .extend_from_slice(error.to_string().as_bytes());
        assert!(provider.revoked(&provider.tokens()[0]));
        assert!(matches!(
            rig.service.account().await.state,
            CanopyAccountState::SignedOut { reason: None }
        ));
        // Wait for an actual failed retry before checking the stored records.
        let failures = vault.delete_failures.load(Ordering::SeqCst);
        advance_maintenance_until(
            async || vault.delete_failures.load(Ordering::SeqCst) > failures,
            "maintenance attempts cleanup while the faults remain active",
        )
        .await;
        assert!(vault.get(&vault_id).unwrap().is_some());
        let read_id = account_id.clone();
        assert!(
            rig.db
                .read(move |conn| fleet_store::kv::get(conn, &read_id))
                .await
                .unwrap()
                .is_some()
        );
        vault.mode.store(0, Ordering::SeqCst);
        conn.execute_batch("DROP TRIGGER refuse_canopy_delete")
            .unwrap();
        advance_maintenance_until(
            async || {
                let read_id = account_id.clone();
                rig.db
                    .read(move |conn| fleet_store::kv::get(conn, &read_id))
                    .await
                    .unwrap()
                    .is_none()
                    && vault.get(&vault_id).unwrap().is_none()
            },
            "maintenance removes both stored records once faults clear",
        )
        .await;
        rig.reopen(provider.origin.clone()).await;
        assert!(matches!(
            rig.service.account().await.state,
            CanopyAccountState::SignedOut { reason: None }
        ));
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

fn signed_in_account(account: &CanopyAccount) -> &CanopySignedIn {
    let CanopyAccountState::SignedIn(account) = &account.state else {
        panic!("expected a committed Canopy account")
    };
    account
}

fn assert_restored_account(actual: &CanopyAccount, expected: &CanopyAccount) {
    assert_eq!(actual.origin, expected.origin);
    assert_eq!(actual.state, expected.state);
    assert!(
        actual.last_change.is_none(),
        "account-change history starts fresh with a daemon run"
    );
}

#[tokio::test]
async fn open_canopy_web_mints_once_and_keeps_link_out_of_public_surfaces() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    let before = rig.service.account().await;
    rig.canopy_events().await;
    let link = rig
        .service
        .open_web("/settings?tab=keys".into())
        .await
        .unwrap();
    assert_eq!(
        provider.state.web_paths.lock().as_slice(),
        ["/settings?tab=keys"]
    );
    assert!(
        provider.state.web_links.lock().as_slice() == [link.url.clone()],
        "minted link returned only to its caller"
    );
    assert_eq!(rig.service.account().await, before);
    assert_eq!(
        rig.canopy_events().await,
        0,
        "a link is not a catalog change"
    );
    let response = S::CanopyWebLink(link.clone());
    // Exercise the same nested Debug formatting that structured TRACE uses.
    tracing::trace!(?response, "web link returned to its caller");
    for debug in [
        format!("{link:?}"),
        format!("{response:?}"),
        format!("{:?}", Ok::<_, fleet_daemon::error::ServiceError>(response)),
    ] {
        assert_lacks(debug.as_bytes(), &link.url);
        rig.public.lock().extend_from_slice(debug.as_bytes());
    }
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn open_canopy_web_refuses_paths_signed_out_and_expired_without_minting() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    for path in [
        "",
        "settings",
        " /settings",
        "/\\other.example/",
        "//other.example/",
        "https://other.example/",
    ] {
        let error = rig.service.open_web(path.into()).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidRequest);
        rig.public
            .lock()
            .extend_from_slice(error.to_string().as_bytes());
    }
    let error = rig.service.open_web("/".into()).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidRequest);
    assert_eq!(provider.state.requests.load(Ordering::SeqCst), 0);
    signed_in(&rig.sign_in(&provider).await);
    for path in [
        "",
        "settings",
        " /settings",
        "/\\other.example/",
        "//other.example/",
        "https://other.example/",
    ] {
        assert_eq!(
            rig.service.open_web(path.into()).await.unwrap_err().code,
            ErrorCode::InvalidRequest
        );
    }
    let pending = rig.service.start().await.unwrap();
    assert_eq!(
        rig.service.open_web("/".into()).await.unwrap_err().code,
        ErrorCode::InvalidRequest
    );
    rig.service.cancel(pending.attempt).await.unwrap();
    provider.state.account_status.store(401, Ordering::SeqCst);
    rig.service.refresh().await.unwrap();
    let error = rig.service.open_web("/".into()).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidRequest);
    assert!(error.message.contains("expired"));
    assert!(provider.state.web_paths.lock().is_empty());
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn open_canopy_web_rejection_expires_only_canopy_401_and_survives_restart() {
    for (status, bare) in [(401, false), (401, true), (500, false)] {
        let provider = Provider::new().await;
        let mut rig = Rig::new(provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        let tap = attach_signal_tap(&rig);
        rig.service.set_ingest(true).await.unwrap();
        let ingest = attach_ingest_tap(&rig);
        assert!(ingest.is_enabled());
        let before = rig.service.account().await.last_change;
        rig.canopy_events().await;
        provider.state.web_status.store(status, Ordering::SeqCst);
        provider.state.bare_401.store(bare, Ordering::SeqCst);
        let error = rig.service.open_web("/".into()).await.unwrap_err();
        rig.public
            .lock()
            .extend_from_slice(format!("{error:?}: {error}").as_bytes());
        let expired = status == 401 && !bare;
        assert_eq!(
            signed_in_account(&rig.service.account().await).expired,
            expired
        );
        assert_eq!(tap.is_enabled(), !expired);
        assert_eq!(
            ingest.is_enabled(),
            !expired,
            "a Canopy 401 closes the ingest stream too"
        );
        let after = rig.service.account().await.last_change;
        if expired {
            let change = after.expect("an expiry is an account change");
            assert_eq!(change.kind, CanopyChangeKind::SignedOut);
            assert!(before.is_none_or(|before| change.seq > before.seq));
        } else {
            assert_eq!(after, before);
        }
        assert_eq!(rig.canopy_events().await, usize::from(expired));
        assert_eq!(
            provider.state.web_paths.lock().len(),
            1,
            "mint POST is not retried"
        );
        rig.reopen(provider.origin.clone()).await;
        assert_eq!(
            signed_in_account(&rig.service.account().await).expired,
            expired
        );
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn open_canopy_web_stale_success_and_401_cannot_cross_logout_or_replacement() {
    for replace in [false, true] {
        for status in [200, 401] {
            let provider = Provider::new().await;
            let mut rig = Rig::new(provider.origin.clone()).await;
            signed_in(&rig.sign_in(&provider).await);
            provider.state.web_status.store(status, Ordering::SeqCst);
            provider.state.hold_web.store(true, Ordering::SeqCst);
            let service = Arc::clone(&rig.service);
            let request = tokio::spawn(async move { service.open_web("/".into()).await });
            tokio::time::timeout(
                Duration::from_secs(5),
                provider.state.web_entered.notified(),
            )
            .await
            .unwrap();
            if replace {
                signed_in(&rig.sign_in(&provider).await);
            } else {
                rig.service.sign_out(false).await.unwrap();
            }
            let after = rig.service.account().await;
            rig.canopy_events().await;
            provider.state.web_release.notify_one();
            let error = request.await.unwrap().unwrap_err();
            assert_eq!(error.code, ErrorCode::Conflict);
            rig.public
                .lock()
                .extend_from_slice(format!("{error:?}: {error}").as_bytes());
            assert_eq!(rig.service.account().await, after);
            assert_eq!(rig.canopy_events().await, 0);
            rig.scan(&provider).await;
            rig.service.shutdown().await;
        }
    }
}

#[tokio::test]
async fn refresh_rejection_expiry_survives_restart_and_accepted_refresh_clears_it() {
    for rejected_endpoint in ["account", "entitlements"] {
        let provider = Provider::new().await;
        let mut rig = Rig::new(provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        rig.canopy_events().await;
        let vault_id = format!("canopy/{}/api-key", provider.origin.key());
        let key = rig.vault.get(&vault_id).unwrap();
        let status = if rejected_endpoint == "account" {
            &provider.state.account_status
        } else {
            &provider.state.entitlements_status
        };
        status.store(401, Ordering::SeqCst);
        let expired = rig.service.refresh().await.unwrap();
        rig.record(&expired);
        assert!(signed_in_account(&expired).expired);
        let change = expired.last_change.as_ref().unwrap();
        assert_eq!(change.seq, 2);
        assert_eq!(change.kind, CanopyChangeKind::SignedOut);
        assert_eq!(change.account, None);
        assert_eq!(
            change.previous,
            Some(CanopyIdentity {
                email: "user@example.com".into(),
                organization: Some("Example Org".into()),
            })
        );
        assert_eq!(rig.vault.get(&vault_id).unwrap(), key);
        assert_eq!(rig.canopy_events().await, 1);
        assert_eq!(rig.service.refresh().await.unwrap(), expired);
        assert_eq!(rig.canopy_events().await, 0, "expiry is announced once");
        let calls = provider.state.requests.load(Ordering::SeqCst);
        rig.reopen(provider.origin.clone()).await;
        assert_restored_account(&rig.service.account().await, &expired);
        assert_eq!(provider.state.requests.load(Ordering::SeqCst), calls);
        assert_eq!(rig.vault.get(&vault_id).unwrap(), key);
        status.store(200, Ordering::SeqCst);
        let accepted = rig.service.refresh().await.unwrap();
        rig.record(&accepted);
        assert!(!signed_in_account(&accepted).expired);
        let entitlements = signed_in_account(&accepted).entitlements.as_ref().unwrap();
        assert!(entitlements.remote_control);
        assert!(entitlements.data_sync_control);
        assert_eq!(rig.canopy_events().await, 1);
        let calls = provider.state.requests.load(Ordering::SeqCst);
        rig.reopen(provider.origin.clone()).await;
        assert_restored_account(&rig.service.account().await, &accepted);
        assert_eq!(provider.state.requests.load(Ordering::SeqCst), calls);
        assert!(
            provider.state.revoked.lock().is_empty(),
            "expiry keeps the key"
        );
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn refresh_proxy_401_changes_nothing_even_when_the_other_probe_succeeds() {
    for failed_endpoint in ["account", "entitlements"] {
        let provider = Provider::new().await;
        let mut rig = Rig::new(provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        let before = rig.service.refresh().await.unwrap();
        rig.canopy_events().await;
        provider.state.bare_401.store(true, Ordering::SeqCst);
        if failed_endpoint == "account" {
            provider.state.account_status.store(401, Ordering::SeqCst);
            provider.state.entitlements_body.lock()["plan"]["displayName"] = json!("Changed plan");
        } else {
            provider
                .state
                .entitlements_status
                .store(401, Ordering::SeqCst);
            provider.state.account_body.lock()["account"]["name"] = json!("Changed User");
        }
        let error = rig.service.refresh().await.unwrap_err();
        rig.public
            .lock()
            .extend_from_slice(error.to_string().as_bytes());
        assert!(error.message.contains("status_401"));
        assert_eq!(rig.service.account().await, before);
        assert_eq!(rig.canopy_events().await, 0);
        rig.reopen(provider.origin.clone()).await;
        assert_restored_account(&rig.service.account().await, &before);
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn refresh_announces_changes_including_org_policies_and_is_silent_when_unchanged() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    let before = rig.service.refresh().await.unwrap();
    rig.canopy_events().await;
    assert_eq!(rig.service.refresh().await.unwrap(), before);
    assert_eq!(rig.canopy_events().await, 0);
    provider.state.account_body.lock()["enforcedSettings"] = json!([{
        "organizationId":"org-1", "organizationName":"Example Org",
        "policies":[{"kind":"usage-data", "prohibited":{"activeUseSignal":true}}]
    }]);
    let policies = rig.service.refresh().await.unwrap();
    rig.record(&policies);
    assert!(
        signed_in_account(&policies)
            .telemetry
            .turn_signal_prohibited()
    );
    assert_eq!(
        signed_in_account(&policies).account,
        signed_in_account(&before).account
    );
    assert_eq!(rig.canopy_events().await, 1);
    assert_eq!(rig.service.refresh().await.unwrap(), policies);
    assert_eq!(rig.canopy_events().await, 0);
    {
        let mut body = provider.state.account_body.lock();
        body["account"] = json!({"id":"account-2", "name":"Refreshed User", "email":"new@example.com", "role":"ADMIN"});
        body["organizations"] = json!([{"id":"org-2", "name":"New Org"}]);
        body["personalOrganizationId"] = json!("org-2");
        body["teams"] = json!([{"id":"team-2", "name":"New Team", "organization":{"id":"org-2"}}]);
        body["capabilities"] = json!(["portal-v1"]);
    }
    let updated = rig.service.refresh().await.unwrap();
    rig.record(&updated);
    let account = signed_in_account(&updated);
    assert_eq!(account.account.name, "Refreshed User");
    assert_eq!(account.account.email, "new@example.com");
    assert_eq!(account.organizations[0].name, "New Org");
    assert_eq!(account.personal_organization.as_deref(), Some("org-2"));
    assert_eq!(account.teams[0].name, "New Team");
    assert_eq!(account.capabilities, ["portal-v1"]);
    assert_eq!(account.key_id, signed_in_account(&before).key_id);
    assert_eq!(
        account.signed_in_at,
        signed_in_account(&before).signed_in_at
    );
    assert_eq!(rig.canopy_events().await, 1);
    rig.reopen(provider.origin.clone()).await;
    assert_restored_account(&rig.service.account().await, &updated);
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn refresh_partial_failure_keeps_the_previous_failed_part_without_expiry() {
    for failed_endpoint in ["account", "entitlements"] {
        let provider = Provider::new().await;
        let mut rig = Rig::new(provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        let before = rig.service.refresh().await.unwrap();
        rig.canopy_events().await;
        provider.state.account_body.lock()["account"]["name"] = json!("Refreshed User");
        provider.state.entitlements_body.lock()["plan"]["displayName"] = json!("Updated plan");
        if failed_endpoint == "account" {
            provider.state.account_status.store(400, Ordering::SeqCst);
        } else {
            provider
                .state
                .entitlements_status
                .store(400, Ordering::SeqCst);
        }
        let updated = rig.service.refresh().await.unwrap();
        rig.record(&updated);
        let account = signed_in_account(&updated);
        assert!(!account.expired);
        if failed_endpoint == "account" {
            assert_eq!(account.account, signed_in_account(&before).account);
            assert_eq!(
                account
                    .entitlements
                    .as_ref()
                    .unwrap()
                    .plan
                    .as_ref()
                    .unwrap()
                    .display_name,
                "Updated plan"
            );
        } else {
            assert_eq!(account.account.name, "Refreshed User");
            assert_eq!(
                account.entitlements,
                signed_in_account(&before).entitlements
            );
        }
        assert_eq!(rig.canopy_events().await, 1);
        rig.reopen(provider.origin.clone()).await;
        assert_restored_account(&rig.service.account().await, &updated);
        provider.state.account_status.store(400, Ordering::SeqCst);
        provider
            .state
            .entitlements_status
            .store(400, Ordering::SeqCst);
        let error = rig.service.refresh().await.unwrap_err();
        rig.public
            .lock()
            .extend_from_slice(error.to_string().as_bytes());
        assert_restored_account(&rig.service.account().await, &updated);
        assert_eq!(rig.canopy_events().await, 0);
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn refresh_failed_store_keeps_the_previous_snapshot_and_durable_expiry() {
    for status in [200, 401] {
        let provider = Provider::new().await;
        let mut rig = Rig::new(provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        let before = rig.service.refresh().await.unwrap();
        rig.canopy_events().await;
        provider.state.account_body.lock()["account"]["name"] = json!("Unsaved User");
        provider
            .state
            .account_status
            .store(status, Ordering::SeqCst);
        let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
        conn.execute_batch("CREATE TRIGGER refuse_canopy BEFORE INSERT ON kv WHEN NEW.key LIKE 'canopy.account/%' BEGIN SELECT RAISE(FAIL, 'synthetic storage failure'); END;").unwrap();
        let error = rig.service.refresh().await.unwrap_err();
        rig.public
            .lock()
            .extend_from_slice(error.to_string().as_bytes());
        assert_eq!(error.code, ErrorCode::Internal);
        assert_eq!(rig.service.account().await, before);
        assert_eq!(rig.canopy_events().await, 0);
        conn.execute_batch("DROP TRIGGER refuse_canopy").unwrap();
        rig.reopen(provider.origin.clone()).await;
        assert_restored_account(&rig.service.account().await, &before);
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn refresh_racing_logout_or_replacing_sign_in_drops_success_and_rejection() {
    for outcome in ["logout", "sign_in"] {
        for status in [200, 401] {
            let provider = Provider::new().await;
            let mut rig = Rig::new(provider.origin.clone()).await;
            signed_in(&rig.sign_in(&provider).await);
            rig.canopy_events().await;
            provider
                .state
                .account_status
                .store(status, Ordering::SeqCst);
            provider.state.hold_account.store(true, Ordering::SeqCst);
            let service = Arc::clone(&rig.service);
            let refresh = tokio::spawn(async move { service.refresh().await });
            tokio::time::timeout(
                Duration::from_secs(5),
                provider.state.account_entered.notified(),
            )
            .await
            .unwrap();
            // Queue a second refresh before changing the session it belongs to.
            let queued_service = Arc::clone(&rig.service);
            let queued = queued_service.refresh();
            tokio::pin!(queued);
            assert!(queued.as_mut().now_or_never().is_none());
            // The stub captured this response, so the old key's status cannot change.
            provider.state.account_status.store(200, Ordering::SeqCst);
            if outcome == "logout" {
                let signed_out = rig.service.sign_out(false).await.unwrap();
                assert!(signed_out.revoked);
                rig.record(&signed_out);
            } else {
                signed_in(&rig.sign_in(&provider).await);
            }
            let current = rig.service.account().await;
            rig.canopy_events().await;
            provider.state.account_release.notify_one();
            let stale_result = refresh.await.unwrap().unwrap();
            rig.record(&stale_result);
            assert_eq!(stale_result, current);
            let queued_result = queued.await.unwrap();
            rig.record(&queued_result);
            assert_eq!(queued_result, current);
            assert_eq!(
                provider.state.account_reads.load(Ordering::SeqCst),
                1,
                "an obsolete queued refresh never probes the new sign-in"
            );
            assert_eq!(rig.service.account().await, current);
            assert_eq!(rig.canopy_events().await, 0, "stale results never announce");
            rig.reopen(provider.origin.clone()).await;
            assert_restored_account(&rig.service.account().await, &current);
            rig.scan(&provider).await;
            rig.service.shutdown().await;
        }
    }
}

#[tokio::test]
async fn concurrent_refreshes_serialize_their_network_reads() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    provider.state.hold_account.store(true, Ordering::SeqCst);
    let service = Arc::clone(&rig.service);
    let first = tokio::spawn(async move { service.refresh().await });
    tokio::time::timeout(
        Duration::from_secs(5),
        provider.state.account_entered.notified(),
    )
    .await
    .unwrap();
    let service = Arc::clone(&rig.service);
    let second = tokio::spawn(async move { service.refresh().await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(provider.state.account_reads.load(Ordering::SeqCst), 1);
    provider.state.account_release.notify_one();
    rig.record(&first.await.unwrap().unwrap());
    rig.record(&second.await.unwrap().unwrap());
    assert_eq!(provider.state.account_reads.load(Ordering::SeqCst), 2);
    assert_eq!(provider.state.entitlements_reads.load(Ordering::SeqCst), 2);
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn refresh_signed_out_is_local_and_shutdown_cancels_in_flight_reads() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    let account = rig.service.refresh().await.unwrap();
    assert!(matches!(
        account.state,
        CanopyAccountState::SignedOut { .. }
    ));
    assert_eq!(provider.state.requests.load(Ordering::SeqCst), 0);
    signed_in(&rig.sign_in(&provider).await);
    provider.state.hold_account.store(true, Ordering::SeqCst);
    let service = Arc::clone(&rig.service);
    let refresh = tokio::spawn(async move { service.refresh().await });
    tokio::time::timeout(
        Duration::from_secs(5),
        provider.state.account_entered.notified(),
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), rig.service.shutdown())
        .await
        .unwrap();
    let error = refresh.await.unwrap().unwrap_err();
    rig.public
        .lock()
        .extend_from_slice(error.to_string().as_bytes());
    assert_eq!(error.code, ErrorCode::Unavailable);
    provider.state.account_release.notify_one();
    rig.scan(&provider).await;
}

#[tokio::test]
async fn unreadable_account_facts_revoke_the_issued_key() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    provider.state.invalid_account.store(true, Ordering::SeqCst);
    let result = rig.sign_in(&provider).await;
    let CanopySignInResult::ExchangeFailed { status: None, .. } = &result else {
        panic!("unreadable account facts fail the exchange: {result:?}");
    };
    assert!(provider.revoked(&provider.tokens()[0]));
    assert!(cleanup(&result).is_some_and(|cleanup| cleanup.revoked));
    assert!(matches!(
        rig.service.account().await.state,
        CanopyAccountState::SignedOut { .. }
    ));
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn failed_cleanup_revokes_report_unrevoked_key_ids() {
    let provider = Provider::new().await;
    let temp = tempfile::tempdir().unwrap();
    let keys = Arc::new(MemoryKeyStore::default());
    let sealed = Arc::new(SealedVault::new(
        FileVault::open(temp.path().join("vault")).unwrap(),
        keys.clone(),
    ));
    let vault = Arc::new(FailWrites {
        vault: sealed,
        mode: AtomicUsize::new(0),
        writes: AtomicUsize::new(0),
        delete_failures: AtomicUsize::new(0),
    });
    let mut rig = Rig::with_vault(temp, keys, vault.clone(), provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    provider.state.revoke_status.store(500, Ordering::SeqCst);

    // A replacement whose revoke of the old key fails still signs in, and says so.
    let replaced = rig.sign_in(&provider).await;
    signed_in(&replaced);
    assert!(provider.revoked(&provider.tokens()[0]));
    let report = cleanup(&replaced).expect("a replacement reports its cleanup");
    assert!(!report.revoked);
    assert_eq!(report.error.as_deref(), Some("status_500"));
    assert_eq!(report.unrevoked_key_ids, ["public-key-1"]);
    assert!(report.key_name.starts_with("Fleet ("));

    // A failed save whose revoke of the new key fails reports that key.
    vault.mode.store(2, Ordering::SeqCst);
    let failed = rig.sign_in(&provider).await;
    assert!(matches!(failed, CanopySignInResult::StorageFailed { .. }));
    assert!(provider.revoked(&provider.tokens()[2]));
    let report = cleanup(&failed).expect("a failed save reports its cleanup");
    assert!(!report.revoked);
    assert_eq!(report.unrevoked_key_ids, ["public-key-3"]);

    let logs = String::from_utf8_lossy(&rig.capture.0.lock()).into_owned();
    assert!(logs.contains("public-key-1") && logs.contains("public-key-3"));
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

fn attach_signal_tap(rig: &Rig) -> fleet_daemon::sessions::TurnSignalTap {
    let tap = fleet_daemon::sessions::TurnSignalTap::default();
    rig.service.attach_turn_signal_tap(tap.clone());
    tap
}

async fn signal_count(provider: &Provider, count: usize) {
    until(|| provider.state.signals.lock().len() == count).await;
}

fn attach_ingest_tap(rig: &Rig) -> fleet_daemon::sessions::IngestTap {
    let tap = fleet_daemon::sessions::IngestTap::default();
    rig.service.attach_ingest_tap(tap.clone());
    tap
}

fn ended_turn(
    provider: Option<fleet_daemon::sessions::IngestProvider>,
) -> fleet_daemon::sessions::EndedTurn {
    let ended_at = fleet_core::Timestamp::now();
    fleet_daemon::sessions::EndedTurn {
        turn: fleet_core::TurnId::new(),
        project: None,
        worktree: None,
        provider,
        model: Some("claude-sonnet".into()),
        started_at: fleet_core::Timestamp(ended_at.as_millis().saturating_sub(1_000)),
        ended_at,
        status: fleet_daemon::sessions::IngestStatus::Success,
        usage: Some(fleet_core::event::Usage {
            input_tokens: 17,
            output_tokens: 23,
            cost_usd: Some(0.25),
            ..fleet_core::event::Usage::default()
        }),
        delegations: 2,
    }
}

fn telemetry_sync_policy(prohibited_metadata: bool) -> Value {
    json!([{
        "organizationId":"org-1",
        "organizationName":"Example Org",
        "policies":[{
            "kind":"telemetry-sync",
            "scopes":{"transcripts":false,"plans":false,"metadata":false},
            "prohibitedScopes":{"transcripts":false,"plans":false,"metadata":prohibited_metadata}
        }]
    }])
}

async fn ingest_count(provider: &Provider, count: usize) {
    until(|| provider.state.ingests.lock().len() == count).await;
}

async fn outbox_count(rig: &Rig, origin: &str) -> u64 {
    let origin = origin.to_owned();
    rig.db
        .read(move |conn| fleet_store::canopy_outbox::count(conn, &origin))
        .await
        .unwrap()
}

async fn outbox_turns(rig: &Rig, origin: &str) -> i64 {
    let origin = origin.to_owned();
    rig.db
        .read(move |conn| {
            conn.query_row(
                "SELECT COALESCE(sum(turns), 0) FROM canopy_outbox WHERE origin = ?1",
                [origin],
                |row| row.get(0),
            )
            .map_err(Into::into)
        })
        .await
        .unwrap()
}

async fn wait_outbox_turns(rig: &Rig, origin: &str, turns: i64) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while outbox_turns(rig, origin).await != turns {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("outbox turn count completed");
}

async fn wait_outbox_count(rig: &Rig, origin: &str, count: u64) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while outbox_count(rig, origin).await != count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("outbox row count completed");
}

async fn seed_outbox(
    rig: &Rig,
    origin: &str,
    account: &str,
    turns: u32,
    not_before: fleet_core::Timestamp,
    body: Value,
) -> [u8; 16] {
    let id = *fleet_core::TurnId::new().as_bytes();
    let now = fleet_core::Timestamp::now();
    rig.db
        .write(fleet_store::WriteCmd::PutCanopyOutbox(Box::new(
            fleet_store::canopy_outbox::CanopyOutboxRow {
                id,
                origin: origin.to_owned(),
                account: account.to_owned(),
                turns,
                rejections: 0,
                not_before,
                created_at: now,
                body: body.to_string(),
            },
        )))
        .await
        .unwrap();
    id
}

async fn outbox_row(rig: &Rig, id: [u8; 16]) -> Option<(u32, fleet_core::Timestamp, u32)> {
    rig.db
        .read(move |conn| {
            conn.query_row(
                "SELECT turns, not_before, rejections FROM canopy_outbox WHERE id = ?1",
                [id.as_slice()],
                |row| Ok((row.get(0)?, fleet_core::Timestamp(row.get(1)?), row.get(2)?)),
            )
            .optional()
            .map_err(Into::into)
        })
        .await
        .unwrap()
}

async fn wait_outbox_rejections(rig: &Rig, id: [u8; 16], rejections: u32) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if outbox_row(rig, id)
                .await
                .is_some_and(|(_, _, current)| current == rejections)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("outbox rejection count completed");
}

async fn force_outbox_retry_due(rig: &Rig, id: [u8; 16], rejections: u32) {
    rig.db
        .write(fleet_store::WriteCmd::RetryCanopyOutbox {
            id,
            rejections,
            not_before: fleet_core::Timestamp::now(),
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn canopy_turn_signal_switch_policy_and_preference_overlay_fail_closed() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    let tap = attach_signal_tap(&rig);
    assert!(!tap.is_enabled());
    signed_in(&rig.sign_in(&provider).await);
    assert!(tap.is_enabled());
    let idle = provider.state.connections.load(Ordering::SeqCst);
    advance_maintenance_until(async || true, "idle maintenance tick").await;
    advance_maintenance_until(async || true, "another idle maintenance tick").await;
    assert_eq!(
        provider.state.connections.load(Ordering::SeqCst),
        idle,
        "no idle connections across maintenance ticks"
    );
    let turn = fleet_core::TurnId::new();
    tap.record(turn);
    signal_count(&provider, 1).await;
    assert_eq!(
        provider.state.signals.lock()[0],
        json!({"turnKey":data_encoding::HEXLOWER.encode(&Sha256::digest(turn.to_string().as_bytes()))})
    );
    let account = rig.service.set_telemetry(false).await.unwrap();
    assert_eq!(
        signed_in_account(&account).telemetry.turn_signal,
        Some(false)
    );
    assert!(!tap.is_enabled());
    tap.record(fleet_core::TurnId::new());
    rig.record(&rig.service.refresh().await.unwrap());
    assert!(
        !tap.is_enabled(),
        "refresh overlays the authoritative off preference"
    );
    signed_in(&rig.sign_in(&provider).await);
    assert!(!tap.is_enabled(), "replacement overlays the off preference");
    let other = Provider::new().await;
    rig.reopen(other.origin.clone()).await;
    let other_tap = attach_signal_tap(&rig);
    assert!(!other_tap.is_enabled());
    signed_in(&rig.sign_in(&other).await);
    assert!(
        other_tap.is_enabled(),
        "the preference belongs to its origin"
    );
    rig.scan(&other).await;
    rig.reopen(provider.origin.clone()).await;
    let tap = attach_signal_tap(&rig);
    assert!(!tap.is_enabled(), "restart overlays the off preference");
    rig.record(&rig.service.set_telemetry(true).await.unwrap());
    assert!(tap.is_enabled());
    for policy in [
        json!([{"organizationId":"org-1","organizationName":"Example Org","policies":[{"kind":"usage-data","prohibited":{"activeUseSignal":true}}]}]),
        json!([{"organizationId":"org-1","organizationName":"Example Org","policies":[{"kind":"usage-data","prohibited":{"activeUseSignal":false}},{"kind":"usage-data","prohibited":{"activeUseSignal":false}}]}]),
        json!({"unreadable":true}),
    ] {
        provider.state.account_body.lock()["enforcedSettings"] = policy;
        rig.record(&rig.service.refresh().await.unwrap());
        assert!(!tap.is_enabled());
        tap.record(fleet_core::TurnId::new());
        provider.state.account_body.lock()["enforcedSettings"] = json!([]);
        rig.record(&rig.service.refresh().await.unwrap());
        assert!(tap.is_enabled());
    }
    provider.state.account_body.lock()["telemetryEnforcementUnavailable"] = json!(true);
    rig.record(&rig.service.refresh().await.unwrap());
    assert!(!tap.is_enabled());
    provider.state.account_body.lock()["telemetryEnforcementUnavailable"] = json!(false);
    rig.record(&rig.service.refresh().await.unwrap());
    tap.record(fleet_core::TurnId::new());
    signal_count(&provider, 2).await;
    let attempt = rig.service.start().await.unwrap();
    assert!(
        !tap.is_enabled(),
        "signing in is not an explicit signed-in state"
    );
    rig.service.cancel(attempt.attempt).await.unwrap();
    assert!(tap.is_enabled());
    rig.service.sign_out(false).await.unwrap();
    assert!(!tap.is_enabled());
    assert_eq!(provider.state.signals.lock().len(), 2);
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_is_opt_in_batches_one_hundred_and_skips_unsupported_providers() {
    use fleet_daemon::sessions::IngestProvider;

    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    let tap = attach_ingest_tap(&rig);
    assert!(!tap.is_enabled());

    tap.record(ended_turn(Some(IngestProvider::Claude)));
    assert!(provider.state.ingests.lock().is_empty());
    assert_eq!(outbox_count(&rig, provider.origin.key()).await, 0);

    signed_in(&rig.sign_in(&provider).await);
    assert!(!tap.is_enabled(), "ingest defaults off after sign-in");
    rig.reopen(provider.origin.clone()).await;
    let tap = attach_ingest_tap(&rig);
    assert!(
        !tap.is_enabled(),
        "a restored, otherwise eligible sign-in also defaults off"
    );
    tap.record(ended_turn(Some(IngestProvider::Claude)));
    advance_maintenance_until(async || true, "idle ingest maintenance tick").await;
    assert!(provider.state.ingests.lock().is_empty());
    assert_eq!(outbox_count(&rig, provider.origin.key()).await, 0);
    assert_eq!(rig.service.ingest_counters().dropped, 0);

    let account = rig.service.set_ingest(true).await.unwrap();
    assert_eq!(signed_in_account(&account).telemetry.ingest, Some(true));
    assert!(tap.is_enabled());
    tap.record(ended_turn(None));
    for index in 0..100 {
        tap.record(ended_turn(Some(if index % 2 == 0 {
            IngestProvider::Claude
        } else {
            IngestProvider::Codex
        })));
    }

    ingest_count(&provider, 1).await;
    until(|| rig.service.ingest_counters().sent == 100).await;
    let requests = provider.ingests();
    assert_eq!(requests.len(), 1);
    assert!(
        provider
            .tokens()
            .iter()
            .any(|token| token == &requests[0].bearer)
    );
    let turns = requests[0].body["workspace"]["worktrees"][0]["turns"]
        .as_array()
        .unwrap();
    assert_eq!(turns.len(), 100);
    assert!(
        turns
            .iter()
            .all(|turn| { matches!(turn["provider"].as_str(), Some("claude" | "codex")) })
    );
    assert_eq!(requests[0].body["shareScope"], "private");
    assert_eq!(requests[0].body["workspace"]["clientLocalId"], "fleet-cwd");
    assert_eq!(
        requests[0].body["workspace"]["worktrees"][0]["clientLocalId"],
        "cwd"
    );
    wait_outbox_count(&rig, provider.origin.key(), 0).await;
    assert_eq!(outbox_count(&rig, provider.origin.key()).await, 0);
    let idle_requests = provider.state.ingests.lock().len();
    advance_maintenance_until(async || true, "idle ingest maintenance tick").await;
    assert_eq!(provider.state.ingests.lock().len(), idle_requests);
    let counters = rig.service.ingest_counters();
    assert_eq!(counters.sent, 100);
    assert_eq!(counters.dropped, 0);
    assert_eq!(counters.failed, 0);
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_shutdown_persists_all_queued_turns_before_replay() {
    use fleet_daemon::sessions::IngestProvider;

    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    let tap = attach_ingest_tap(&rig);
    signed_in(&rig.sign_in(&provider).await);
    rig.service.set_ingest(true).await.unwrap();

    // No await between the records and shutdown: all 150 are still queued for
    // the receiver to drain, including the batch returned at exactly 100.
    for _ in 0..150 {
        tap.record(ended_turn(Some(IngestProvider::Claude)));
    }
    rig.service.shutdown().await;

    assert!(
        provider.state.ingests.lock().is_empty(),
        "shutdown does not POST"
    );
    assert_eq!(outbox_turns(&rig, provider.origin.key()).await, 150);
    assert_eq!(outbox_count(&rig, provider.origin.key()).await, 2);

    rig.reopen(provider.origin.clone()).await;
    let replay_tap = attach_ingest_tap(&rig);
    assert!(replay_tap.is_enabled());
    ingest_count(&provider, 2).await;
    wait_outbox_count(&rig, provider.origin.key(), 0).await;

    let requests = provider.ingests();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests
            .iter()
            .map(|request| request.body["workspace"]["worktrees"][0]["turns"]
                .as_array()
                .unwrap()
                .len())
            .sum::<usize>(),
        150
    );
    until(|| rig.service.ingest_counters().sent == 150).await;
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

/// Holds one `record_with` inside the tap's read lock until released, the way
/// a session's turn end can be mid-record when shutdown closes the gate.
fn hold_a_record(
    tap: &fleet_daemon::sessions::IngestTap,
    turn: fleet_daemon::sessions::EndedTurn,
) -> (std::thread::JoinHandle<()>, std::sync::mpsc::Sender<()>) {
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let tap = tap.clone();
    let holder = std::thread::spawn(move || {
        tap.record_with(|| {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            turn
        });
    });
    entered_rx.recv().unwrap();
    (holder, release_tx)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canopy_ingest_shutdown_persists_open_batches_when_the_gate_closes_before_the_token() {
    use fleet_daemon::sessions::IngestProvider;

    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    let tap = attach_ingest_tap(&rig);
    signed_in(&rig.sign_in(&provider).await);
    rig.service.set_ingest(true).await.unwrap();
    // Ready: a capped batch is saved and sent, so the ingest task runs its
    // generation (and no longer needs the gate lock) before a record is held.
    for _ in 0..100 {
        tap.record(ended_turn(Some(IngestProvider::Claude)));
    }
    ingest_count(&provider, 1).await;
    wait_outbox_count(&rig, provider.origin.key(), 0).await;
    for _ in 0..50 {
        tap.record(ended_turn(Some(IngestProvider::Claude)));
    }
    let (holder, release) = hold_a_record(&tap, ended_turn(None));
    // `CanopyService::shutdown` closes the gate first and blocks in it on the
    // held record, so its own token is still live while the task replays.
    let shutdown = {
        let service = Arc::clone(&rig.service);
        let handle = tokio::runtime::Handle::current();
        std::thread::spawn(move || handle.block_on(async move { service.shutdown().await }))
    };
    let saved = tokio::time::timeout(Duration::from_secs(5), async {
        while outbox_turns(&rig, provider.origin.key()).await != 50 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    release.send(()).unwrap();
    tokio::task::spawn_blocking(move || {
        holder.join().unwrap();
        shutdown.join().unwrap();
    })
    .await
    .unwrap();

    assert!(
        saved.is_ok(),
        "the open batch is saved while the shutdown token is still live"
    );
    assert_eq!(provider.ingests().len(), 1, "shutdown does not POST");
    assert_eq!(outbox_turns(&rig, provider.origin.key()).await, 50);
    assert_eq!(outbox_count(&rig, provider.origin.key()).await, 1);
    assert_eq!(rig.service.ingest_counters().dropped, 0);

    rig.reopen(provider.origin.clone()).await;
    let _tap = attach_ingest_tap(&rig);
    ingest_count(&provider, 2).await;
    wait_outbox_count(&rig, provider.origin.key(), 0).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(provider.ingests().len(), 2);
    until(|| rig.service.ingest_counters().sent == 50).await;
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canopy_ingest_shutdown_saves_a_turn_that_ends_before_the_gate_closes() {
    use fleet_daemon::sessions::IngestProvider;

    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    let tap = attach_ingest_tap(&rig);
    signed_in(&rig.sign_in(&provider).await);
    rig.service.set_ingest(true).await.unwrap();
    // Ready: a capped batch is saved and sent, so the ingest task runs its
    // generation (and no longer needs the gate lock) before a record is held.
    for _ in 0..100 {
        tap.record(ended_turn(Some(IngestProvider::Claude)));
    }
    ingest_count(&provider, 1).await;
    wait_outbox_count(&rig, provider.origin.key(), 0).await;
    for _ in 0..50 {
        tap.record(ended_turn(Some(IngestProvider::Claude)));
    }
    let (holder, release) = hold_a_record(&tap, ended_turn(Some(IngestProvider::Claude)));
    // The kernel's order: the shared token first, while sessions still run;
    // Canopy's own shutdown comes later.
    rig.shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_millis(500), async {
        while outbox_turns(&rig, provider.origin.key()).await != 50 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    release.send(()).unwrap();
    tokio::task::spawn_blocking(move || holder.join().unwrap())
        .await
        .unwrap();
    rig.service.shutdown().await;

    let saved = u64::try_from(outbox_turns(&rig, provider.origin.key()).await).unwrap();
    assert_eq!(
        saved + rig.service.ingest_counters().dropped,
        51,
        "every captured turn is saved or counted"
    );
    assert_eq!(
        saved, 51,
        "a turn that ends before the gate closes is saved"
    );
    assert_eq!(provider.ingests().len(), 1, "shutdown does not POST");
    rig.scan(&provider).await;
}

#[tokio::test]
async fn canopy_ingest_receives_turns_while_a_post_is_held() {
    use fleet_daemon::sessions::IngestProvider;

    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    let tap = attach_ingest_tap(&rig);
    signed_in(&rig.sign_in(&provider).await);
    rig.service.set_ingest(true).await.unwrap();
    provider.state.hold_ingest.store(true, Ordering::SeqCst);

    for _ in 0..100 {
        tap.record(ended_turn(Some(IngestProvider::Claude)));
    }
    tokio::time::timeout(
        Duration::from_secs(5),
        provider.state.ingest_entered.notified(),
    )
    .await
    .expect("first ingest POST entered the stub");

    for _ in 0..100 {
        tap.record(ended_turn(Some(IngestProvider::Codex)));
    }
    wait_outbox_turns(&rig, provider.origin.key(), 200).await;
    assert_eq!(outbox_count(&rig, provider.origin.key()).await, 2);
    assert_eq!(provider.state.ingests.lock().len(), 1);

    provider.state.ingest_release.notify_one();
    ingest_count(&provider, 2).await;
    wait_outbox_count(&rig, provider.origin.key(), 0).await;
    until(|| rig.service.ingest_counters().sent == 200).await;
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_401_from_either_stream_expires_the_account_and_disables_both() {
    use fleet_daemon::sessions::IngestProvider;

    for stream in ["signal", "ingest"] {
        let provider = Provider::new().await;
        let mut rig = Rig::new(provider.origin.clone()).await;
        let signal = attach_signal_tap(&rig);
        let ingest = attach_ingest_tap(&rig);
        signed_in(&rig.sign_in(&provider).await);
        rig.service.set_ingest(true).await.unwrap();
        let used_key = provider.tokens()[0].clone();

        if stream == "signal" {
            provider.state.signal_status.store(401, Ordering::SeqCst);
            signal.record(fleet_core::TurnId::new());
            signal_count(&provider, 1).await;
        } else {
            provider.reply_to_next_ingest(401, None);
            for _ in 0..100 {
                ingest.record(ended_turn(Some(IngestProvider::Claude)));
            }
            ingest_count(&provider, 1).await;
        }

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if signed_in_account(&rig.service.account().await).expired
                    && !signal.is_enabled()
                    && !ingest.is_enabled()
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("401 expires the active key and closes both telemetry streams");
        assert_eq!(provider.tokens(), [used_key]);

        rig.reopen(provider.origin.clone()).await;
        assert!(signed_in_account(&rig.service.account().await).expired);
        let signal = attach_signal_tap(&rig);
        let ingest = attach_ingest_tap(&rig);
        assert!(!signal.is_enabled());
        assert!(!ingest.is_enabled());
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn canopy_ingest_stale_401_after_account_replacement_does_not_expire_new_key() {
    use fleet_daemon::sessions::IngestProvider;

    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    let signal = attach_signal_tap(&rig);
    let ingest = attach_ingest_tap(&rig);
    signed_in(&rig.sign_in(&provider).await);
    rig.service.set_ingest(true).await.unwrap();
    let old_key = provider.tokens()[0].clone();
    provider.reply_to_next_ingest(401, None);
    provider.state.hold_ingest.store(true, Ordering::SeqCst);
    for _ in 0..100 {
        ingest.record(ended_turn(Some(IngestProvider::Claude)));
    }
    tokio::time::timeout(
        Duration::from_secs(5),
        provider.state.ingest_entered.notified(),
    )
    .await
    .expect("old-key POST is held before its 401 response");

    provider.state.account_body.lock()["account"]["id"] = json!("account-2");
    signed_in(&rig.sign_in(&provider).await);
    let new_key = provider.tokens()[1].clone();
    assert_ne!(old_key, new_key);
    assert!(!signed_in_account(&rig.service.account().await).expired);
    assert!(signal.is_enabled());
    assert!(ingest.is_enabled());
    provider.state.ingest_release.notify_one();
    assert!(!signed_in_account(&rig.service.account().await).expired);
    assert_eq!(provider.tokens().len(), 2);
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_scope_prohibition_closes_the_gate_and_refreshes_once() {
    use fleet_daemon::sessions::IngestProvider;

    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    let tap = attach_ingest_tap(&rig);
    signed_in(&rig.sign_in(&provider).await);
    rig.service.set_ingest(true).await.unwrap();
    let account_reads = provider.state.account_reads.load(Ordering::SeqCst);
    provider.reply_to_next_ingest(403, Some("telemetry_scope_prohibited"));
    provider.state.hold_account.store(true, Ordering::SeqCst);
    for _ in 0..100 {
        tap.record(ended_turn(Some(IngestProvider::Claude)));
    }
    ingest_count(&provider, 1).await;
    tokio::time::timeout(
        Duration::from_secs(5),
        provider.state.account_entered.notified(),
    )
    .await
    .expect("scope rejection starts one account refresh");

    assert!(
        !tap.is_enabled(),
        "scope rejection closes ingest immediately"
    );
    assert_eq!(
        provider.state.account_reads.load(Ordering::SeqCst),
        account_reads + 1
    );
    until(|| rig.service.ingest_counters().failed == 100).await;
    wait_outbox_count(&rig, provider.origin.key(), 0).await;
    provider.state.account_release.notify_one();
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_permanent_rejections_log_only_status_and_code() {
    for status in [400, 409, 413, 422] {
        let provider = Provider::new().await;
        let mut rig = Rig::new(provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        rig.service.set_ingest(true).await.unwrap();
        provider.reply_to_next_ingest(status, Some("invalid_batch"));
        let id = seed_outbox(
            &rig,
            provider.origin.key(),
            "account-1",
            3,
            fleet_core::Timestamp::now(),
            json!({"privateBodyMarker":"must-not-be-logged"}),
        )
        .await;
        let tap = attach_ingest_tap(&rig);
        assert!(tap.is_enabled());

        ingest_count(&provider, 1).await;
        wait_outbox_count(&rig, provider.origin.key(), 0).await;
        until(|| rig.service.ingest_counters().failed == 3).await;
        assert_eq!(outbox_row(&rig, id).await, None);
        let logs = String::from_utf8_lossy(&rig.capture.0.lock()).into_owned();
        assert!(logs.contains(&format!("status={status}")));
        assert!(logs.contains("invalid_batch"));
        assert!(!logs.contains("must-not-be-logged"));
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn canopy_ingest_5xx_retry_does_not_starve_a_due_batch_or_need_a_new_turn() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    rig.service.set_ingest(true).await.unwrap();
    let row_a = seed_outbox(
        &rig,
        provider.origin.key(),
        "account-1",
        1,
        fleet_core::Timestamp::now(),
        json!({"batch":"A"}),
    )
    .await;
    let row_b = seed_outbox(
        &rig,
        provider.origin.key(),
        "account-1",
        1,
        fleet_core::Timestamp::now(),
        json!({"batch":"B"}),
    )
    .await;
    provider.reply_to_next_ingest(500, Some("temporary"));
    provider.reply_to_next_ingest(202, None);
    let tap = attach_ingest_tap(&rig);
    assert!(tap.is_enabled());

    ingest_count(&provider, 2).await;
    wait_outbox_rejections(&rig, row_a, 1).await;
    until(|| rig.service.ingest_counters().sent == 1).await;
    assert_eq!(outbox_row(&rig, row_b).await, None);
    assert_eq!(outbox_count(&rig, provider.origin.key()).await, 1);
    assert_eq!(
        provider
            .ingests()
            .iter()
            .map(|request| request.body["batch"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["A", "B"]
    );

    force_outbox_retry_due(&rig, row_a, 1).await;
    let retry_tap = attach_ingest_tap(&rig);
    assert!(retry_tap.is_enabled());
    ingest_count(&provider, 3).await;
    wait_outbox_count(&rig, provider.origin.key(), 0).await;
    let requests = provider.ingests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[2].body, json!({"batch":"A"}));
    until(|| rig.service.ingest_counters().sent == 2).await;
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_delivers_a_seeded_row_when_its_retry_deadline_arrives() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    rig.service.set_ingest(true).await.unwrap();
    let due_at =
        fleet_core::Timestamp(fleet_core::Timestamp::now().as_millis().saturating_add(100));
    seed_outbox(
        &rig,
        provider.origin.key(),
        "account-1",
        4,
        due_at,
        json!({"batch":"scheduled-retry"}),
    )
    .await;
    let tap = attach_ingest_tap(&rig);
    assert!(tap.is_enabled());

    // No turn is recorded after attachment. The persisted due timestamp alone
    // must wake the worker and cause the retry.
    ingest_count(&provider, 1).await;
    wait_outbox_count(&rig, provider.origin.key(), 0).await;
    until(|| rig.service.ingest_counters().sent == 4).await;
    assert_eq!(
        provider.ingests()[0].body,
        json!({"batch":"scheduled-retry"})
    );
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_5xx_retry_timer_fires_after_the_row_is_made_due() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    rig.service.set_ingest(true).await.unwrap();
    provider.reply_to_next_ingest(500, Some("temporary"));
    provider.reply_to_next_ingest(202, None);
    let row = seed_outbox(
        &rig,
        provider.origin.key(),
        "account-1",
        4,
        fleet_core::Timestamp::now(),
        json!({"batch":"retry-on-timer"}),
    )
    .await;
    let tap = attach_ingest_tap(&rig);
    assert!(tap.is_enabled());

    ingest_count(&provider, 1).await;
    wait_outbox_rejections(&rig, row, 1).await;
    // Make the row due only once the worker has read the retry schedule and
    // is asleep; earlier, its own pass would rightly see the row due.
    until(|| rig.service.ingest_outbox_sleeps() == 1).await;
    force_outbox_retry_due(&rig, row, 1).await;

    // Keep the original generation asleep until its old retry deadline. The
    // row is now due, but no new turn or tap attachment can wake the worker.
    assert!(
        tokio::time::timeout(Duration::from_millis(100), ingest_count(&provider, 2))
            .await
            .is_err(),
        "making the persisted row due must not bypass the already scheduled timer"
    );
    advance_maintenance_until(
        async || provider.state.ingests.lock().len() == 2,
        "the persisted due-row timer retries without a new turn",
    )
    .await;
    wait_outbox_count(&rig, provider.origin.key(), 0).await;
    let requests = provider.ingests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].body, requests[1].body);
    until(|| rig.service.ingest_counters().sent == 4).await;
    assert_eq!(rig.service.ingest_counters().failed, 0);
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_abandons_after_ten_server_errors() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    rig.service.set_ingest(true).await.unwrap();
    let row = seed_outbox(
        &rig,
        provider.origin.key(),
        "account-1",
        2,
        fleet_core::Timestamp::now(),
        json!({"batch":"rejected"}),
    )
    .await;

    for attempt in 1..=10 {
        provider.reply_to_next_ingest(500, Some("temporary"));
        let tap = attach_ingest_tap(&rig);
        assert!(tap.is_enabled());
        ingest_count(&provider, attempt).await;
        if attempt < 10 {
            let rejections = u32::try_from(attempt).unwrap();
            wait_outbox_rejections(&rig, row, rejections).await;
            force_outbox_retry_due(&rig, row, rejections).await;
        }
    }

    wait_outbox_count(&rig, provider.origin.key(), 0).await;
    until(|| rig.service.ingest_counters().failed == 2).await;
    assert_eq!(provider.state.ingests.lock().len(), 10);
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_keeps_a_row_after_more_than_ten_network_errors() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    rig.service.set_ingest(true).await.unwrap();
    let row = seed_outbox(
        &rig,
        provider.origin.key(),
        "account-1",
        2,
        fleet_core::Timestamp::now(),
        json!({"batch":"offline"}),
    )
    .await;

    for attempt in 1..=11 {
        provider.close_next_ingest();
        let tap = attach_ingest_tap(&rig);
        assert!(tap.is_enabled());
        ingest_count(&provider, attempt).await;
        // The pause must prevent a hot retry. This short bounded observation
        // catches an immediate-loop regression without waiting for its ladder.
        assert!(
            tokio::time::timeout(
                Duration::from_millis(100),
                ingest_count(&provider, attempt + 1)
            )
            .await
            .is_err(),
            "a network error must pause before another attempt"
        );
        assert_eq!(outbox_count(&rig, provider.origin.key()).await, 1);
        assert_eq!(outbox_row(&rig, row).await.unwrap().2, 0);
        if attempt < 11 {
            // A fresh service resets the process-local pause so the persisted
            // row can be retried without waiting for the real interval.
            rig.reopen(provider.origin.clone()).await;
        }
    }

    assert_eq!(outbox_count(&rig, provider.origin.key()).await, 1);
    assert_eq!(outbox_row(&rig, row).await.unwrap().2, 0);
    assert_eq!(provider.state.ingests.lock().len(), 11);
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_429_defers_the_row_without_retrying_immediately() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    rig.service.set_ingest(true).await.unwrap();
    provider.reply_to_next_ingest(429, None);
    let row = seed_outbox(
        &rig,
        provider.origin.key(),
        "account-1",
        1,
        fleet_core::Timestamp::now(),
        json!({"batch":"rate-limited"}),
    )
    .await;
    let tap = attach_ingest_tap(&rig);
    assert!(tap.is_enabled());
    ingest_count(&provider, 1).await;
    tokio::task::yield_now().await;
    assert!(
        tokio::time::timeout(Duration::from_millis(100), ingest_count(&provider, 2))
            .await
            .is_err(),
        "a 429 must pause before another attempt"
    );
    assert_eq!(outbox_row(&rig, row).await.unwrap().2, 0);
    assert_eq!(provider.state.ingests.lock().len(), 1);
    assert_eq!(outbox_count(&rig, provider.origin.key()).await, 1);
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_account_replacement_clears_only_other_account_rows() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    let tap = attach_ingest_tap(&rig);
    signed_in(&rig.sign_in(&provider).await);
    rig.service.set_ingest(true).await.unwrap();
    let tomorrow = fleet_core::Timestamp(fleet_core::Timestamp::now().as_millis() + 86_400_000);
    seed_outbox(
        &rig,
        provider.origin.key(),
        "account-1",
        5,
        tomorrow,
        json!({"batch":"old-account"}),
    )
    .await;
    assert_eq!(outbox_count(&rig, provider.origin.key()).await, 1);

    provider.state.account_body.lock()["account"]["id"] = json!("account-2");
    signed_in(&rig.sign_in(&provider).await);
    assert!(tap.is_enabled());
    wait_outbox_count(&rig, provider.origin.key(), 0).await;
    assert!(provider.state.ingests.lock().is_empty());

    seed_outbox(
        &rig,
        provider.origin.key(),
        "account-2",
        3,
        tomorrow,
        json!({"batch":"new-account"}),
    )
    .await;
    assert_eq!(outbox_turns(&rig, provider.origin.key()).await, 3);
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_replacement_by_an_account_that_cannot_ingest_clears_old_rows() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    let tap = attach_ingest_tap(&rig);
    signed_in(&rig.sign_in(&provider).await);
    rig.service.set_ingest(true).await.unwrap();
    let tomorrow = fleet_core::Timestamp(fleet_core::Timestamp::now().as_millis() + 86_400_000);
    seed_outbox(
        &rig,
        provider.origin.key(),
        "account-1",
        5,
        tomorrow,
        json!({"batch":"old-account"}),
    )
    .await;
    assert_eq!(outbox_count(&rig, provider.origin.key()).await, 1);

    // The new account's organization prohibits metadata, so no ingest
    // generation starts for it; the old account's rows must still go.
    {
        let mut body = provider.state.account_body.lock();
        body["account"]["id"] = json!("account-2");
        body["enforcedSettings"] = telemetry_sync_policy(true);
    }
    signed_in(&rig.sign_in(&provider).await);
    assert!(!tap.is_enabled());
    wait_outbox_count(&rig, provider.origin.key(), 0).await;
    assert!(provider.state.ingests.lock().is_empty());
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_restore_clears_rows_of_other_accounts() {
    // A replacement's failed delete is only in memory; the next restore must
    // still remove the other account's rows, even with ingest off.
    let provider = Provider::new().await;
    provider.state.account_body.lock()["account"]["id"] = json!("account-2");
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    let tomorrow = fleet_core::Timestamp(fleet_core::Timestamp::now().as_millis() + 86_400_000);
    for (account, batch) in [("account-1", "old-account"), ("account-2", "own-account")] {
        seed_outbox(
            &rig,
            provider.origin.key(),
            account,
            1,
            tomorrow,
            json!({ "batch": batch }),
        )
        .await;
    }
    assert_eq!(outbox_count(&rig, provider.origin.key()).await, 2);

    rig.reopen(provider.origin.clone()).await;
    let tap = attach_ingest_tap(&rig);
    assert!(!tap.is_enabled(), "ingest stays off by default");
    wait_outbox_count(&rig, provider.origin.key(), 1).await;
    assert!(provider.state.ingests.lock().is_empty());
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_fails_closed_for_policy_evidence_and_reopens_after_refresh() {
    use fleet_daemon::sessions::IngestProvider;

    let duplicate = json!({
        "kind":"telemetry-sync",
        "scopes":{"transcripts":false,"plans":false,"metadata":false}
    });
    let cases = [
        ("metadata prohibition", telemetry_sync_policy(true), false),
        (
            "corrupt policy",
            json!([{
                "organizationId":"org-1",
                "organizationName":"Example Org",
                "policies":[{"kind":"telemetry-sync","scopes":{"metadata":"bad"}}]
            }]),
            false,
        ),
        (
            "duplicate policy",
            json!([{
                "organizationId":"org-1",
                "organizationName":"Example Org",
                "policies":[duplicate.clone(), duplicate.clone()]
            }]),
            false,
        ),
        ("enforcement unavailable", json!([]), true),
    ];

    for (case, policy, enforcement_unavailable) in cases {
        let provider = Provider::new().await;
        provider.state.account_body.lock()["enforcedSettings"] = policy;
        provider.state.account_body.lock()["telemetryEnforcementUnavailable"] =
            json!(enforcement_unavailable);
        let mut rig = Rig::new(provider.origin.clone()).await;
        let tap = attach_ingest_tap(&rig);
        signed_in(&rig.sign_in(&provider).await);
        assert!(
            !tap.is_enabled(),
            "{case} starts with the ingest gate closed"
        );
        let error = rig.service.set_ingest(true).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidRequest, "{case}");
        assert_eq!(
            error.message,
            "telemetry ingest is prohibited by an organization policy of this Canopy account",
            "{case}"
        );
        for _ in 0..100 {
            tap.record(ended_turn(Some(IngestProvider::Claude)));
        }
        assert_eq!(outbox_count(&rig, provider.origin.key()).await, 0);
        assert_eq!(provider.ingests().len(), 0);

        provider.state.account_body.lock()["enforcedSettings"] = json!([]);
        provider.state.account_body.lock()["telemetryEnforcementUnavailable"] = json!(false);
        rig.service.refresh().await.unwrap();
        rig.service.set_ingest(true).await.unwrap();
        assert!(
            tap.is_enabled(),
            "a saved permissive refresh opens ingest ({case})"
        );
        for _ in 0..100 {
            tap.record(ended_turn(Some(IngestProvider::Claude)));
        }
        ingest_count(&provider, 1).await;
        until(|| rig.service.ingest_counters().sent == 100).await;
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }

    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    rig.service.set_ingest(true).await.unwrap();
    let id = format!("canopy.account/{}", provider.origin.key());
    let read_id = id.clone();
    let bytes = rig
        .db
        .read(move |conn| fleet_store::kv::get(conn, &read_id))
        .await
        .unwrap()
        .unwrap();
    let mut row: Value = serde_json::from_slice(&bytes).unwrap();
    row["telemetry"]
        .as_object_mut()
        .unwrap()
        .remove("organizations");
    rig.db
        .write(fleet_store::WriteCmd::PutKv {
            key: id,
            value: serde_json::to_vec(&row).unwrap(),
        })
        .await
        .unwrap();
    rig.reopen(provider.origin.clone()).await;
    let tap = attach_ingest_tap(&rig);
    let error = rig.service.set_ingest(true).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidRequest);
    assert_eq!(
        error.message,
        "telemetry ingest is prohibited by an organization policy of this Canopy account"
    );
    assert!(
        !tap.is_enabled(),
        "missing stored policy evidence fails closed"
    );
    for _ in 0..100 {
        tap.record(ended_turn(Some(IngestProvider::Claude)));
    }
    assert_eq!(outbox_count(&rig, provider.origin.key()).await, 0);
    assert_eq!(provider.ingests().len(), 0);
    provider.state.account_body.lock()["enforcedSettings"] = json!([]);
    rig.service.refresh().await.unwrap();
    rig.service.set_ingest(true).await.unwrap();
    assert!(
        tap.is_enabled(),
        "a full saved refresh restores policy evidence"
    );
    for _ in 0..100 {
        tap.record(ended_turn(Some(IngestProvider::Claude)));
    }
    ingest_count(&provider, 1).await;
    until(|| rig.service.ingest_counters().sent == 100).await;
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_saved_on_reopens_at_sign_in_without_a_maintenance_tick() {
    use fleet_daemon::sessions::IngestProvider;

    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    rig.service.set_ingest(true).await.unwrap();
    rig.service.sign_out(false).await.unwrap();
    rig.reopen(provider.origin.clone()).await;
    let tap = attach_ingest_tap(&rig);
    assert!(!tap.is_enabled());

    signed_in(&rig.sign_in(&provider).await);
    assert!(
        tap.is_enabled(),
        "a saved On choice takes effect before sign-in returns"
    );
    for _ in 0..100 {
        tap.record(ended_turn(Some(IngestProvider::Claude)));
    }
    ingest_count(&provider, 1).await;
    until(|| rig.service.ingest_counters().sent == 100).await;
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_corrupt_preference_restores_off_with_an_on_positive_control() {
    use fleet_daemon::sessions::IngestProvider;

    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    rig.service.set_ingest(true).await.unwrap();
    rig.db
        .write(fleet_store::WriteCmd::PutKv {
            key: format!("canopy.ingest/{}", provider.origin.key()),
            value: b"unreadable".to_vec(),
        })
        .await
        .unwrap();
    rig.reopen(provider.origin.clone()).await;
    let tap = attach_ingest_tap(&rig);
    assert_eq!(
        signed_in_account(&rig.service.account().await)
            .telemetry
            .ingest,
        Some(false)
    );
    assert!(!tap.is_enabled());
    for _ in 0..100 {
        tap.record(ended_turn(Some(IngestProvider::Claude)));
    }
    assert_eq!(outbox_count(&rig, provider.origin.key()).await, 0);
    assert_eq!(provider.ingests().len(), 0);

    rig.service.set_ingest(true).await.unwrap();
    for _ in 0..100 {
        tap.record(ended_turn(Some(IngestProvider::Claude)));
    }
    ingest_count(&provider, 1).await;
    until(|| rig.service.ingest_counters().sent == 100).await;
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_and_turn_signal_obey_independent_policies() {
    use fleet_daemon::sessions::IngestProvider;

    let provider = Provider::new().await;
    provider.state.account_body.lock()["enforcedSettings"] = json!([{
        "organizationId":"org-1",
        "organizationName":"Example Org",
        "policies":[{"kind":"usage-data","prohibited":{"activeUseSignal":true}}]
    }]);
    let rig = Rig::new(provider.origin.clone()).await;
    let ingest = attach_ingest_tap(&rig);
    let signal = attach_signal_tap(&rig);
    signed_in(&rig.sign_in(&provider).await);
    assert!(!signal.is_enabled(), "usage-data blocks only turn signals");
    rig.service.set_ingest(true).await.unwrap();
    assert!(
        ingest.is_enabled(),
        "usage-data does not prohibit metadata ingest"
    );
    for _ in 0..100 {
        ingest.record(ended_turn(Some(IngestProvider::Claude)));
    }
    ingest_count(&provider, 1).await;

    rig.service.sign_out(false).await.unwrap();
    rig.service.shutdown().await;

    let provider = Provider::new().await;
    provider.state.account_body.lock()["enforcedSettings"] = telemetry_sync_policy(true);
    let mut rig = Rig::new(provider.origin.clone()).await;
    let ingest = attach_ingest_tap(&rig);
    let signal = attach_signal_tap(&rig);
    signed_in(&rig.sign_in(&provider).await);
    assert!(!ingest.is_enabled(), "metadata prohibition blocks ingest");
    assert!(
        signal.is_enabled(),
        "telemetry-sync does not prohibit turn signals"
    );
    assert!(rig.service.set_ingest(true).await.is_err());
    signal.record(fleet_core::TurnId::new());
    signal_count(&provider, 1).await;
    ingest.record(ended_turn(Some(IngestProvider::Claude)));
    assert!(provider.state.ingests.lock().is_empty());
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_failed_restriction_save_needs_a_full_saved_refresh_to_relax() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    let ingest = attach_ingest_tap(&rig);
    let signal = attach_signal_tap(&rig);
    signed_in(&rig.sign_in(&provider).await);
    rig.service.set_ingest(true).await.unwrap();
    assert!(ingest.is_enabled());

    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("CREATE TRIGGER refuse_canopy BEFORE INSERT ON kv WHEN NEW.key LIKE 'canopy.account/%' BEGIN SELECT RAISE(FAIL, 'synthetic storage failure'); END;").unwrap();
    provider.state.account_body.lock()["enforcedSettings"] = telemetry_sync_policy(true);
    assert!(rig.service.refresh().await.is_err());
    assert!(
        !ingest.is_enabled(),
        "observed restriction closes ingest immediately"
    );
    assert!(
        signal.is_enabled(),
        "ingest policy leaves the turn signal gate open"
    );
    conn.execute_batch("DROP TRIGGER refuse_canopy").unwrap();

    provider.state.account_status.store(400, Ordering::SeqCst);
    provider.state.entitlements_body.lock()["plan"]["displayName"] = json!("Changed plan");
    rig.service.refresh().await.unwrap();
    assert!(
        !ingest.is_enabled(),
        "a partial refresh cannot relax the restriction"
    );

    provider.state.account_status.store(200, Ordering::SeqCst);
    provider.state.account_body.lock()["enforcedSettings"] = json!([]);
    conn.execute_batch("CREATE TRIGGER refuse_canopy BEFORE INSERT ON kv WHEN NEW.key LIKE 'canopy.account/%' BEGIN SELECT RAISE(FAIL, 'synthetic storage failure'); END;").unwrap();
    assert!(rig.service.refresh().await.is_err());
    assert!(
        !ingest.is_enabled(),
        "an unsaved permissive policy cannot relax the gate"
    );
    conn.execute_batch("DROP TRIGGER refuse_canopy").unwrap();
    rig.service.refresh().await.unwrap();
    assert!(
        ingest.is_enabled(),
        "saved account and policy evidence reopen ingest"
    );
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_failed_off_save_survives_refresh_replacement_and_key_restore() {
    for locked in [false, true] {
        let provider = Provider::new().await;
        let mut rig = Rig::new(provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        rig.service.set_ingest(true).await.unwrap();
        let vault = Arc::new(FailWrites {
            vault: Arc::clone(&rig.vault),
            mode: AtomicUsize::new(0),
            writes: AtomicUsize::new(0),
            delete_failures: AtomicUsize::new(0),
        });
        if locked {
            rig.service.shutdown().await;
            vault.mode.store(6, Ordering::SeqCst);
            rig.vault = vault.clone();
            rig.shutdown = CancellationToken::new();
            rig.service = CanopyService::open(
                rig.db.clone(),
                Arc::clone(&rig.vault),
                provider.origin.clone(),
                "daemon-test-build",
                CatalogEvents::new(rig.bus.clone(), Duration::ZERO, Duration::ZERO),
                rig.shutdown.clone(),
            )
            .await
            .unwrap();
        }
        let tap = attach_ingest_tap(&rig);
        let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
        conn.execute_batch("CREATE TRIGGER refuse_preference BEFORE INSERT ON kv WHEN NEW.key LIKE 'canopy.ingest/%' BEGIN SELECT RAISE(FAIL, 'synthetic storage failure'); END;").unwrap();
        assert!(rig.service.set_ingest(false).await.is_err());
        assert!(
            !tap.is_enabled(),
            "a failed off save still closes the ingest gate"
        );
        if locked {
            vault.mode.store(0, Ordering::SeqCst);
        }
        let account = rig.service.account().await;
        assert_eq!(signed_in_account(&account).telemetry.ingest, Some(false));
        assert!(
            !tap.is_enabled(),
            "key restore preserves the run's off choice"
        );
        assert!(rig.service.set_ingest(true).await.is_err());
        assert!(
            !tap.is_enabled(),
            "a failed On save cannot relax the choice"
        );
        conn.execute_batch("DROP TRIGGER refuse_preference")
            .unwrap();

        for replace in [false, true] {
            let account = if replace {
                signed_in(&rig.sign_in(&provider).await);
                rig.service.account().await
            } else {
                rig.service.refresh().await.unwrap()
            };
            assert_eq!(signed_in_account(&account).telemetry.ingest, Some(false));
            assert!(!tap.is_enabled(), "refresh and replacement preserve Off");
            for _ in 0..100 {
                tap.record(ended_turn(Some(
                    fleet_daemon::sessions::IngestProvider::Claude,
                )));
            }
        }
        assert!(provider.state.ingests.lock().is_empty());
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn canopy_turn_signal_missing_stored_policy_and_corrupt_preference_are_off_on_restart() {
    for missing in ["telemetry", "organizations", "preference", "keychain"] {
        let provider = Provider::new().await;
        let mut rig = Rig::new(provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        let id = format!("canopy.account/{}", provider.origin.key());
        if missing == "keychain" {
            rig.keys.set_unavailable(Some("synthetic locked keychain"));
        } else if missing == "preference" {
            rig.db
                .write(fleet_store::WriteCmd::PutKv {
                    key: format!("canopy.telemetry/{}", provider.origin.key()),
                    value: b"unreadable".to_vec(),
                })
                .await
                .unwrap();
        } else {
            let read_id = id.clone();
            let bytes = rig
                .db
                .read(move |conn| fleet_store::kv::get(conn, &read_id))
                .await
                .unwrap()
                .unwrap();
            let mut row: Value = serde_json::from_slice(&bytes).unwrap();
            if missing == "telemetry" {
                row.as_object_mut().unwrap().remove("telemetry");
            } else {
                row["telemetry"]
                    .as_object_mut()
                    .unwrap()
                    .remove("organizations");
            }
            rig.db
                .write(fleet_store::WriteCmd::PutKv {
                    key: id,
                    value: serde_json::to_vec(&row).unwrap(),
                })
                .await
                .unwrap();
        }
        let before = provider.state.requests.load(Ordering::SeqCst);
        rig.reopen(provider.origin.clone()).await;
        let tap = attach_signal_tap(&rig);
        if missing == "keychain" {
            assert!(matches!(
                rig.service.account().await.state,
                CanopyAccountState::SignedOut {
                    reason: Some(CanopySignOutReason::StorageUnavailable)
                }
            ));
            assert!(!tap.is_enabled());
            rig.keys.set_unavailable(None);
            rig.scan(&provider).await;
            rig.service.shutdown().await;
            continue;
        }
        assert!(matches!(
            rig.service.account().await.state,
            CanopyAccountState::SignedIn(_)
        ));
        assert!(
            !tap.is_enabled(),
            "missing material is not an explicitly empty policy"
        );
        tap.record(fleet_core::TurnId::new());
        assert_eq!(provider.state.requests.load(Ordering::SeqCst), before);
        rig.record(&rig.service.refresh().await.unwrap());
        assert_eq!(
            tap.is_enabled(),
            missing != "preference",
            "only the independent preference stays off"
        );
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn canopy_turn_signal_retry_is_once_and_four_xx_is_final() {
    for (status, bare) in [
        (503, false),
        (429, false),
        (400, false),
        (401, false),
        (401, true),
    ] {
        let provider = Provider::new().await;
        let mut rig = Rig::new(provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        let tap = attach_signal_tap(&rig);
        provider.state.signal_status.store(status, Ordering::SeqCst);
        provider.state.bare_401.store(bare, Ordering::SeqCst);
        tap.record(fleet_core::TurnId::new());
        signal_count(&provider, 1).await;
        if status == 503 {
            advance_maintenance_until(
                async || provider.state.signals.lock().len() == 2,
                "one delayed retry",
            )
            .await;
            until(|| rig.service.signal_counters().failed == 1).await;
            advance_maintenance_until(async || true, "let further retries elapse").await;
            assert_eq!(provider.state.signals.lock().len(), 2);
            let signals = provider.state.signals.lock();
            assert_eq!(signals[0], signals[1]);
            drop(signals);
        } else if status == 401 && !bare {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !signed_in_account(&rig.service.account().await).expired {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(!tap.is_enabled());
            rig.reopen(provider.origin.clone()).await;
            assert!(signed_in_account(&rig.service.account().await).expired);
        } else {
            until(|| rig.service.signal_counters().failed == 1).await;
            advance_maintenance_until(async || true, "no four-xx retry").await;
            assert_eq!(provider.state.signals.lock().len(), 1);
            assert!(tap.is_enabled());
            assert_eq!(
                rig.service.signal_counters().rate_limited,
                u64::from(status == 429)
            );
        }
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn canopy_turn_signal_disabling_generation_cancels_queued_signals_and_retries() {
    for transition in ["off", "replace", "logout", "prohibit"] {
        let provider = Provider::new().await;
        let mut rig = Rig::new(provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        let tap = attach_signal_tap(&rig);
        provider.state.signal_status.store(503, Ordering::SeqCst);
        tap.record(fleet_core::TurnId::new());
        signal_count(&provider, 1).await;
        // Let the first failure become a delayed retry before disabling eligibility.
        tokio::time::sleep(Duration::from_millis(50)).await;
        match transition {
            "off" => {
                rig.service.set_telemetry(false).await.unwrap();
                rig.service.set_telemetry(true).await.unwrap();
            }
            "replace" => {
                signed_in(&rig.sign_in(&provider).await);
            }
            "logout" => {
                rig.service.sign_out(false).await.unwrap();
            }
            _ => {
                provider.state.account_body.lock()["telemetryEnforcementUnavailable"] = json!(true);
                rig.service.refresh().await.unwrap();
                provider.state.account_body.lock()["telemetryEnforcementUnavailable"] =
                    json!(false);
                rig.service.refresh().await.unwrap();
            }
        }
        provider.state.signal_status.store(202, Ordering::SeqCst);
        advance_maintenance_until(async || true, "invalidate retry").await;
        advance_maintenance_until(async || true, "invalidate retry beyond jitter").await;
        assert_eq!(
            provider.state.signals.lock().len(),
            1,
            "a former eligibility generation cannot retry"
        );
        if transition != "logout" {
            assert!(tap.is_enabled());
            tap.record(fleet_core::TurnId::new());
            signal_count(&provider, 2).await;
        }
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn canopy_turn_signal_stalled_requests_keep_bounded_backpressure() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    let tap = attach_signal_tap(&rig);
    provider.state.hold_signal.store(true, Ordering::SeqCst);
    tap.record(fleet_core::TurnId::new());
    tokio::time::timeout(
        Duration::from_secs(5),
        provider.state.signal_entered.notified(),
    )
    .await
    .unwrap();
    let before = std::time::Instant::now();
    for _ in 0..1_100 {
        tap.record(fleet_core::TurnId::new());
    }
    assert!(
        before.elapsed() < Duration::from_secs(1),
        "tap never waits for the server"
    );
    assert_eq!(tap.dropped(), 76);
    rig.service.set_telemetry(false).await.unwrap();
    provider.state.signal_release.notify_one();
    until(|| rig.service.signal_counters().dropped >= 1_100).await;
    assert_eq!(provider.state.signals.lock().len(), 1);
    rig.service.set_telemetry(true).await.unwrap();
    tap.record(fleet_core::TurnId::new());
    signal_count(&provider, 2).await;
    until(|| rig.service.signal_counters().sent > 0).await;
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_turn_signal_observed_rejection_and_prohibition_close_gate_even_when_save_fails() {
    for reason in ["signal_401", "refresh_401", "prohibition"] {
        let provider = Provider::new().await;
        let mut rig = Rig::new(provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        let tap = attach_signal_tap(&rig);
        let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
        conn.execute_batch("CREATE TRIGGER refuse_canopy BEFORE INSERT ON kv WHEN NEW.key LIKE 'canopy.account/%' BEGIN SELECT RAISE(FAIL, 'synthetic storage failure'); END;").unwrap();
        if reason == "signal_401" {
            provider.state.signal_status.store(401, Ordering::SeqCst);
            tap.record(fleet_core::TurnId::new());
            until(|| !tap.is_enabled()).await;
            assert!(signed_in_account(&rig.service.account().await).expired);
        } else {
            if reason == "refresh_401" {
                provider.state.account_status.store(401, Ordering::SeqCst);
            } else {
                provider.state.account_body.lock()["telemetryEnforcementUnavailable"] = json!(true);
            }
            let error = rig.service.refresh().await.unwrap_err();
            rig.public
                .lock()
                .extend_from_slice(error.to_string().as_bytes());
            assert!(!tap.is_enabled());
        }
        conn.execute_batch("DROP TRIGGER refuse_canopy").unwrap();
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn canopy_turn_signal_failed_prohibition_save_survives_a_partial_refresh() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    let tap = attach_signal_tap(&rig);
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("CREATE TRIGGER refuse_canopy BEFORE INSERT ON kv WHEN NEW.key LIKE 'canopy.account/%' BEGIN SELECT RAISE(FAIL, 'synthetic storage failure'); END;").unwrap();
    provider.state.account_body.lock()["enforcedSettings"] = json!([{
        "organizationId":"org-1", "organizationName":"Example Org",
        "policies":[{"kind":"usage-data","prohibited":{"activeUseSignal":true}}]
    }]);
    let error = rig.service.refresh().await.unwrap_err();
    rig.public
        .lock()
        .extend_from_slice(error.to_string().as_bytes());
    assert!(!tap.is_enabled());
    conn.execute_batch("DROP TRIGGER refuse_canopy").unwrap();

    provider.state.account_status.store(400, Ordering::SeqCst);
    provider.state.entitlements_body.lock()["plan"]["displayName"] = json!("Updated plan");
    rig.record(&rig.service.refresh().await.unwrap());
    assert!(
        !tap.is_enabled(),
        "a partial refresh has no new policy evidence to release the prohibition"
    );
    tap.record(fleet_core::TurnId::new());
    assert!(provider.state.signals.lock().is_empty());

    // Even unchanged permissive facts must be saved before lifting the restriction.
    provider.state.account_status.store(200, Ordering::SeqCst);
    provider.state.account_body.lock()["enforcedSettings"] = json!([]);
    conn.execute_batch("CREATE TRIGGER refuse_canopy BEFORE INSERT ON kv WHEN NEW.key LIKE 'canopy.account/%' BEGIN SELECT RAISE(FAIL, 'synthetic storage failure'); END;").unwrap();
    let error = rig.service.refresh().await.unwrap_err();
    rig.public
        .lock()
        .extend_from_slice(error.to_string().as_bytes());
    assert!(
        !tap.is_enabled(),
        "a failed save cannot release the restriction"
    );
    conn.execute_batch("DROP TRIGGER refuse_canopy").unwrap();
    rig.record(&rig.service.refresh().await.unwrap());
    assert!(
        tap.is_enabled(),
        "fresh durable policy evidence permits sending"
    );
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_turn_signal_failed_off_save_survives_refresh_replacement_and_restore() {
    for locked in [false, true] {
        let provider = Provider::new().await;
        let mut rig = Rig::new(provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        rig.service.set_telemetry(true).await.unwrap();
        let vault = Arc::new(FailWrites {
            vault: Arc::clone(&rig.vault),
            mode: AtomicUsize::new(0),
            writes: AtomicUsize::new(0),
            delete_failures: AtomicUsize::new(0),
        });
        if locked {
            rig.service.shutdown().await;
            // Refuse the record while retaining a ready slot key, so clearing
            // the fault lets the non-prompting key_ready recovery restore it.
            vault.mode.store(6, Ordering::SeqCst);
            rig.vault = vault.clone();
            rig.shutdown = CancellationToken::new();
            rig.service = CanopyService::open(
                rig.db.clone(),
                Arc::clone(&rig.vault),
                provider.origin.clone(),
                "daemon-test-build",
                CatalogEvents::new(rig.bus.clone(), Duration::ZERO, Duration::ZERO),
                rig.shutdown.clone(),
            )
            .await
            .unwrap();
        }
        let tap = attach_signal_tap(&rig);
        let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
        conn.execute_batch("CREATE TRIGGER refuse_preference BEFORE INSERT ON kv WHEN NEW.key LIKE 'canopy.telemetry/%' BEGIN SELECT RAISE(FAIL, 'synthetic storage failure'); END;").unwrap();
        let error = rig.service.set_telemetry(false).await.unwrap_err();
        rig.public
            .lock()
            .extend_from_slice(error.to_string().as_bytes());
        assert!(!tap.is_enabled(), "a failed off save still stops sending");
        if locked {
            vault.mode.store(0, Ordering::SeqCst);
        }
        let account = rig.service.account().await;
        rig.record(&account);
        assert_eq!(
            signed_in_account(&account).telemetry.turn_signal,
            Some(false)
        );
        assert!(
            !tap.is_enabled(),
            "keychain recovery preserves the session's off choice"
        );

        // On cannot relax the in-memory choice until its own save succeeds.
        let error = rig.service.set_telemetry(true).await.unwrap_err();
        rig.public
            .lock()
            .extend_from_slice(error.to_string().as_bytes());
        assert!(!tap.is_enabled());
        conn.execute_batch("DROP TRIGGER refuse_preference")
            .unwrap();
        for replace in [false, true] {
            let account = if replace {
                signed_in(&rig.sign_in(&provider).await);
                rig.service.account().await
            } else {
                rig.service.refresh().await.unwrap()
            };
            rig.record(&account);
            assert_eq!(
                signed_in_account(&account).telemetry.turn_signal,
                Some(false)
            );
            assert!(
                !tap.is_enabled(),
                "refresh and replacement preserve the failed off choice"
            );
            tap.record(fleet_core::TurnId::new());
        }
        assert!(provider.state.signals.lock().is_empty());
        // A failed save cannot persist across restart: the durable On wins then.
        rig.reopen(provider.origin.clone()).await;
        let tap = attach_signal_tap(&rig);
        assert_eq!(
            signed_in_account(&rig.service.account().await)
                .telemetry
                .turn_signal,
            Some(true)
        );
        assert!(tap.is_enabled());
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn canopy_turn_signal_stale_401_does_not_expire_a_new_sign_in_or_gate() {
    for replace in [true, false] {
        let provider = Provider::new().await;
        let mut rig = Rig::new(provider.origin.clone()).await;
        signed_in(&rig.sign_in(&provider).await);
        let tap = attach_signal_tap(&rig);
        provider.state.signal_status.store(401, Ordering::SeqCst);
        provider.state.hold_signal.store(true, Ordering::SeqCst);
        tap.record(fleet_core::TurnId::new());
        tokio::time::timeout(
            Duration::from_secs(5),
            provider.state.signal_entered.notified(),
        )
        .await
        .unwrap();
        if replace {
            signed_in(&rig.sign_in(&provider).await);
        } else {
            rig.service.set_telemetry(false).await.unwrap();
            rig.service.set_telemetry(true).await.unwrap();
        }
        provider.state.signal_release.notify_one();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!signed_in_account(&rig.service.account().await).expired);
        assert!(tap.is_enabled());
        provider.state.signal_status.store(202, Ordering::SeqCst);
        tap.record(fleet_core::TurnId::new());
        signal_count(&provider, 2).await;
        rig.scan(&provider).await;
        rig.service.shutdown().await;
    }
}

#[tokio::test]
async fn canopy_turn_signal_fake_sessions_send_only_published_human_turns_including_scheduled() {
    use fleet_core::{
        SessionId, TurnId,
        event::{EventKind, Provenance, TurnInput},
        model::{HarnessKind, HarnessRef},
    };
    use fleet_protocol::request::CreateSession;
    async fn completed_turn(
        events: &mut Subscription,
        session: SessionId,
        turn: Option<TurnId>,
    ) -> TurnId {
        tokio::time::timeout(Duration::from_secs(10), async {
            let mut started = None;
            loop {
                if let Some(Delivery::Event(event)) = events.next().await
                    && let fleet_protocol::event::EventBody::Session { event, .. } = &*event.body
                    && event.session == session
                {
                    match event.kind {
                        EventKind::TurnStarted { turn: id, .. }
                            if turn.is_none_or(|turn| turn == id) =>
                        {
                            started = Some(id);
                        }
                        EventKind::TurnEnded { turn: id, .. } if started == Some(id) => break id,
                        _ => {}
                    }
                }
            }
        })
        .await
        .unwrap()
    }
    let provider = Provider::new().await;
    let temp = tempfile::tempdir().unwrap();
    let capture = Capture::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .without_time()
        .with_ansi(false)
        .with_writer(capture.clone())
        .finish();
    tempfile::keep_log_lines();
    let _tracing = tracing::subscriber::set_default(subscriber);
    let kernel = fleet_daemon::test_support::open(
        Paths::new(temp.path().join("fleet")),
        DaemonConfig {
            build_id: "daemon-test-build".to_owned(),
            canopy_origin: provider.origin.clone(),
            vault_keys: VaultKeys::Ephemeral,
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(FakeDriver::new(fleet_harness::fake::FakeConfig {
            steer: true,
            ..fleet_harness::fake::FakeConfig::default()
        }))),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let started = kernel.deps.canopy.start().await.unwrap();
    signed_in(
        &kernel
            .deps
            .canopy
            .finish(started.attempt, provider.callback(&started))
            .await
            .unwrap(),
    );
    let ingest_tap = kernel.sessions.ingest_tap();
    let (ingest_sender, mut ingest_receiver) = tokio::sync::mpsc::channel(8);
    ingest_tap.install(Some(ingest_sender));
    let mut events = kernel
        .deps
        .bus
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .unwrap();
    let mut completion_events = kernel
        .deps
        .bus
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let request = CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        harness: HarnessRef::new(HarnessKind::Fake),
        worktree: None,
        cwd: Some(temp.path().to_owned()),
        model: None,
        reasoning_effort: None,
        speed: None,
        permission_mode: None,
        endpoint: None,
        title: None,
        no_endpoint: false,
        plugins: None,
        mcp_servers: None,
        disabled_skills: Vec::new(),
        initial_prompt: Some(TurnInput::text("private prompt must stay local")),
    };
    let session = kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap();
    let initial_turn = completed_turn(&mut completion_events, session.id, None).await;
    let initial_record = tokio::time::timeout(Duration::from_secs(5), ingest_receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(initial_record.turn, initial_turn);
    assert_eq!(
        initial_record.provider, None,
        "native fake turns remain capturable"
    );
    signal_count(&provider, 1).await;
    for provenance in [
        Provenance::Agent {
            from: SessionId::new(),
        },
        Provenance::DelegateNotice {
            child: SessionId::new(),
        },
        Provenance::System,
    ] {
        let turn = kernel
            .sessions
            .send_turn_as(
                &RequestCtx::internal(),
                session.id,
                TurnInput::text("not a person"),
                provenance,
            )
            .await
            .unwrap();
        completed_turn(&mut completion_events, session.id, Some(turn)).await;
        assert!(matches!(
            ingest_receiver.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
    }
    provider.state.hold_signal.store(true, Ordering::SeqCst);
    let human = kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("private human turn\n!wait"),
        )
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        provider.state.signal_entered.notified(),
    )
    .await
    .unwrap();
    kernel
        .sessions
        .note_delegation(session.id, Some(TurnId::new()))
        .await;
    kernel
        .sessions
        .note_delegation(session.id, Some(human))
        .await;
    kernel
        .sessions
        .steer(session.id, TurnInput::text("continue"))
        .await
        .unwrap();
    completed_turn(&mut completion_events, session.id, Some(human)).await;
    let human_record = tokio::time::timeout(Duration::from_secs(5), ingest_receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(human_record.turn, human);
    assert_eq!(
        human_record.provider, None,
        "native fake turns remain capturable"
    );
    assert_eq!(human_record.delegations, 1);
    let scheduled = fleet_core::TurnId::new();
    let send_started = std::time::Instant::now();
    kernel
        .sessions
        .send_turn_scheduled(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("private scheduled human turn"),
            &fleet_core::model::SendOptions::default(),
            Provenance::Human,
            scheduled,
            None,
        )
        .await
        .unwrap();
    // The held 10-second HTTP request cannot delay the next session turn.
    tokio::time::timeout(
        Duration::from_secs(5),
        completed_turn(&mut completion_events, session.id, Some(scheduled)),
    )
    .await
    .unwrap();
    let scheduled_record = tokio::time::timeout(Duration::from_secs(5), ingest_receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(scheduled_record.turn, scheduled);
    assert_eq!(
        scheduled_record.provider, None,
        "native fake turns remain capturable"
    );
    assert!(matches!(
        ingest_receiver.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    assert!(
        send_started.elapsed() < Duration::from_secs(1),
        "a stalled signal must stay within the 1,000 ms bench smoke latency ceiling"
    );
    assert_eq!(provider.state.signals.lock().len(), 2);
    provider.state.signal_release.notify_one();
    signal_count(&provider, 3).await;
    let signals = provider.state.signals.lock().clone();
    for turn in [human, scheduled] {
        assert!(signals.iter().any(|signal| signal == &json!({"turnKey":data_encoding::HEXLOWER.encode(&Sha256::digest(turn.to_string().as_bytes()))})));
    }
    let mut observed_human_turns = Vec::new();
    let mut public = Vec::new();
    while let Some(Some(Delivery::Event(event))) = events.next().now_or_never() {
        public.extend(serde_json::to_vec(&event.body).unwrap());
        if let fleet_protocol::event::EventBody::Session { event, .. } = &*event.body
            && let fleet_core::event::EventKind::TurnStarted {
                turn,
                provenance: Provenance::Human,
            } = &event.kind
        {
            observed_human_turns.push(*turn);
        }
    }
    assert_eq!(observed_human_turns.len(), 3);
    for turn in observed_human_turns {
        assert!(signals.iter().any(|signal| signal == &json!({"turnKey":data_encoding::HEXLOWER.encode(&Sha256::digest(turn.to_string().as_bytes()))})));
    }
    let rows = kernel
        .deps
        .store
        .read(|conn| {
            let mut stmt = conn.prepare("SELECT value FROM kv")?;
            Ok(stmt
                .query_map([], |row| row.get::<_, Vec<u8>>(0))?
                .collect::<Result<Vec<_>, _>>()?)
        })
        .await
        .unwrap();
    until(|| kernel.deps.canopy.signal_counters().sent == 3).await;
    until(|| String::from_utf8_lossy(&capture.0.lock()).contains("worktree index ready")).await;
    let status = kernel.status(0, 0).await.unwrap();
    assert_eq!(status.counters.canopy_signals_sent, 3);
    assert_eq!(status.counters.canopy_signals_failed, 0);
    public.extend(serde_json::to_vec(&status).unwrap());
    for token in provider.tokens() {
        scan_files(temp.path(), &token);
        assert_lacks(&public, &token);
        assert_lacks(&capture.0.lock(), &token);
        for row in &rows {
            assert_lacks(row, &token);
        }
    }
    kernel.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_composed_turns_redact_content_and_branch_metadata() {
    use fleet_core::{
        SessionId, TurnId,
        event::{EventKind, Item, ItemBody, Provenance, Role, TurnInput, TurnOutcome},
        model::{HarnessKind, HarnessRef, ProjectSource, WorktreeState},
    };
    use fleet_daemon::sessions::{IngestProvider, IngestStatus, IngestTap};
    use fleet_protocol::request::CreateSession;

    const BRANCH: &str = "branch-marker-7f3a";
    const PROMPT: &str = "prompt-marker-7f3a";
    const REPLY: &str = "reply-marker-7f3a";
    const FAILURE: &str = "failure-marker-7f3a";
    const PLAN: &str = "plan-marker-7f3a";
    const SUMMARY: &str = "summary-marker-7f3a";
    const PR: &str = "pr-marker-7f3a";

    async fn finished(
        events: &mut Subscription,
        session: SessionId,
        turn: TurnId,
    ) -> (TurnOutcome, Vec<Item>) {
        tokio::time::timeout(Duration::from_secs(10), async {
            let mut started = false;
            let mut items = Vec::new();
            loop {
                if let Some(Delivery::Event(event)) = events.next().await
                    && let fleet_protocol::event::EventBody::Session { event, .. } = &*event.body
                    && event.session == session
                {
                    match &event.kind {
                        EventKind::TurnStarted {
                            turn: id,
                            provenance,
                        } if *id == turn => {
                            assert_eq!(*provenance, Provenance::Human);
                            started = true;
                        }
                        EventKind::ItemUpserted { item } if item.turn == Some(turn) => {
                            items.push(item.clone());
                        }
                        EventKind::TurnEnded {
                            turn: id, outcome, ..
                        } if *id == turn => {
                            assert!(started, "the fixture must actually start its human turn");
                            return (outcome.clone(), items);
                        }
                        _ => {}
                    }
                }
            }
        })
        .await
        .expect("fake human turn ended")
    }

    fn assert_allowed_keys(value: &Value) {
        match value {
            Value::Object(fields) => {
                for (key, value) in fields {
                    assert!(
                        matches!(
                            key.as_str(),
                            "shareScope"
                                | "workspace"
                                | "clientLocalId"
                                | "name"
                                | "workspaceType"
                                | "worktrees"
                                | "branchName"
                                | "turns"
                                | "clientTurnId"
                                | "eventType"
                                | "status"
                                | "provider"
                                | "label"
                                | "model"
                                | "startedAt"
                                | "completedAt"
                                | "durationMs"
                                | "tokens"
                                | "input"
                                | "output"
                                | "cacheReadInput"
                                | "cacheCreationInput"
                                | "totalCostUsd"
                                | "subAgentCount"
                        ),
                        "unexpected ingest key: {key}"
                    );
                    assert_allowed_keys(value);
                }
            }
            Value::Array(values) => {
                for value in values {
                    assert_allowed_keys(value);
                }
            }
            _ => {}
        }
    }

    let provider = Provider::new().await;
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let fixture_source = source.clone();
    tokio::task::spawn_blocking(move || {
        std::fs::create_dir_all(&fixture_source).unwrap();
        for args in [
            vec!["init", "-q", "-b", "main"],
            vec!["commit", "--allow-empty", "-q", "-m", "privacy fixture"],
        ] {
            let output = std::process::Command::new("git")
                .args([
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.invalid",
                    "-c",
                    "commit.gpgsign=false",
                    "-c",
                    "core.hooksPath=/dev/null",
                ])
                .args(args)
                .current_dir(&fixture_source)
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env_remove("GIT_DIR")
                .env_remove("GIT_WORK_TREE")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "temporary git fixture creation failed"
            );
        }
    })
    .await
    .unwrap();

    let kernel = fleet_daemon::test_support::open(
        Paths::new(temp.path().join("fleet")),
        DaemonConfig {
            build_id: "daemon-test-build".to_owned(),
            canopy_origin: provider.origin.clone(),
            vault_keys: VaultKeys::Ephemeral,
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(FakeDriver::new(fleet_harness::fake::FakeConfig {
            interval: Duration::from_millis(1),
            plan: true,
            ..fleet_harness::fake::FakeConfig::default()
        }))),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let project = kernel
        .projects
        .add(
            &RequestCtx::internal(),
            Some("Canopy privacy fixture".into()),
            ProjectSource::Local { path: source },
            None,
        )
        .await
        .unwrap();
    let worktree = kernel
        .worktrees
        .create(
            &RequestCtx::internal(),
            project.id,
            None,
            None,
            Some(BRANCH.into()),
        )
        .await
        .unwrap()
        .worktree;
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if kernel.worktrees.get(worktree.id).await.unwrap().state == WorktreeState::Ready {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("temporary worktree became ready");
    let worktree = kernel
        .worktrees
        .update(
            worktree.id,
            fleet_core::Change::Set(format!("Private {BRANCH} label")),
        )
        .await
        .unwrap()
        .worktree;
    assert_eq!(worktree.branch, BRANCH);
    assert!(worktree.label.as_ref().unwrap().as_str().contains(BRANCH));

    let (sender, mut receiver) = tokio::sync::mpsc::channel(8);
    kernel.sessions.ingest_tap().install(Some(sender));
    let mut events = kernel
        .deps
        .bus
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let session = kernel
        .sessions
        .create(
            &RequestCtx::internal(),
            CreateSession {
                labels: fleet_core::session_labels::SessionLabels::default(),
                select: None,
                harness: HarnessRef::new(HarnessKind::Fake),
                worktree: Some(worktree.id),
                cwd: None,
                model: None,
                reasoning_effort: None,
                speed: None,
                permission_mode: None,
                endpoint: None,
                title: Some(SUMMARY.into()),
                no_endpoint: false,
                plugins: None,
                mcp_servers: None,
                disabled_skills: Vec::new(),
                initial_prompt: None,
            },
        )
        .await
        .unwrap();
    let plan = format!("{PLAN}\nSummary: {SUMMARY}\nPR: {PR}");
    let success = kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text(format!(
                "{PROMPT} {REPLY}\n!plan {}",
                serde_json::to_string(&plan).unwrap()
            )),
        )
        .await
        .unwrap();
    let (outcome, items) = finished(&mut events, session.id, success).await;
    assert!(matches!(outcome, TurnOutcome::Completed));
    assert!(items.iter().any(|item| matches!(&item.body,
        ItemBody::Message { role: Role::User, content }
            if serde_json::to_string(content).unwrap().contains(PROMPT))));
    assert!(items.iter().any(|item| matches!(&item.body,
        ItemBody::Message { role: Role::Assistant, content }
            if serde_json::to_string(content).unwrap().contains(REPLY))));
    assert!(items.iter().any(|item| matches!(&item.body,
        ItemBody::Plan { markdown: Some(markdown), .. } if markdown == &plan)));
    let mut success_record = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(success_record.turn, success);
    assert_eq!(success_record.status, IngestStatus::Success);

    let failed = kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text(format!("{PROMPT}\n!fail {FAILURE}")),
        )
        .await
        .unwrap();
    let (outcome, _) = finished(&mut events, session.id, failed).await;
    assert!(matches!(&outcome, TurnOutcome::Failed { message, .. } if message.contains(FAILURE)));
    let mut failed_record = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(failed_record.turn, failed);
    assert_eq!(failed_record.status, IngestStatus::Failure);
    assert!(matches!(
        receiver.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    for record in [&mut success_record, &mut failed_record] {
        assert_eq!(record.project, Some(project.id));
        assert_eq!(record.worktree, Some(worktree.id));
        assert_eq!(record.provider, None);
        record.provider = Some(IngestProvider::Claude);
    }

    let started = kernel.deps.canopy.start().await.unwrap();
    signed_in(
        &kernel
            .deps
            .canopy
            .finish(started.attempt, provider.callback(&started))
            .await
            .unwrap(),
    );
    let upload = IngestTap::default();
    kernel.deps.canopy.attach_ingest_tap(upload.clone());
    kernel.deps.canopy.set_ingest(true).await.unwrap();
    assert!(upload.is_enabled());
    upload.record(success_record);
    upload.record(failed_record);
    advance_maintenance_until(
        async || provider.state.ingests.lock().len() == 1,
        "composed privacy batch reached the ingest endpoint",
    )
    .await;
    until(|| kernel.deps.canopy.ingest_counters().sent == 2).await;
    let requests = provider.ingests();
    assert_eq!(requests.len(), 1);
    for request in &requests {
        let encoded = serde_json::to_string(&request.body).unwrap();
        for marker in [BRANCH, PROMPT, REPLY, FAILURE, PLAN, SUMMARY, PR] {
            assert!(
                !encoded.contains(marker),
                "private marker leaked into ingest body: {marker}"
            );
            assert!(
                !request.bearer.contains(marker),
                "private marker leaked into recorded auth header"
            );
        }
        assert_allowed_keys(&request.body);
        assert_eq!(request.body["shareScope"], "private");
        assert_eq!(request.body["workspace"]["name"], project.name.as_str());
        assert_eq!(
            request.body["workspace"]["clientLocalId"],
            project.id.to_string()
        );
        let worktrees = request.body["workspace"]["worktrees"].as_array().unwrap();
        assert_eq!(worktrees.len(), 1);
        for tree in worktrees {
            assert_eq!(tree["clientLocalId"], worktree.id.to_string());
            assert_eq!(tree["branchName"], "");
            let turns = tree["turns"].as_array().unwrap();
            assert_eq!(turns.len(), 2);
            for (turn, status) in [(success, "success"), (failed, "failure")] {
                let wire = turns
                    .iter()
                    .find(|wire| wire["clientTurnId"] == turn.to_string())
                    .unwrap();
                assert_eq!(wire["status"], status);
                assert_eq!(wire["provider"], "claude");
                assert_eq!(wire["eventType"], "worktree_chat");
                assert_eq!(wire["label"], "Code Chat");
            }
        }
    }
    kernel.shutdown().await;
}

#[tokio::test]
async fn canopy_ingest_counts_a_broker_accepted_queued_child_in_its_parent_turn() {
    use fleet_core::event::TurnInput;
    use fleet_core::model::{HarnessKind, HarnessRef};
    use fleet_harness::{ToolCallCtx, fake::FakeConfig};
    use fleet_protocol::request::CreateSession;

    let provider = Provider::new().await;
    let temp = tempfile::tempdir().unwrap();
    let kernel = fleet_daemon::test_support::open(
        Paths::new(temp.path().join("fleet")),
        DaemonConfig {
            build_id: "daemon-test-build".to_owned(),
            canopy_origin: provider.origin.clone(),
            vault_keys: VaultKeys::Ephemeral,
            limits: fleet_daemon::config::Limits {
                idle_park_after: Duration::from_hours(1),
                max_live_sessions: 512,
                max_starting: 64,
                max_tree_concurrency: 1,
                ..fleet_daemon::config::Limits::default()
            }
            .into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig {
            chunks: 128,
            interval: Duration::from_millis(25),
            ..FakeConfig::default()
        }))),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let tap = kernel.sessions.ingest_tap();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(4);
    tap.install(Some(sender));
    let parent = kernel
        .sessions
        .create(
            &RequestCtx::internal(),
            CreateSession {
                labels: fleet_core::session_labels::SessionLabels::default(),
                select: None,
                harness: HarnessRef::new(HarnessKind::Fake),
                worktree: None,
                cwd: Some(temp.path().to_owned()),
                model: None,
                reasoning_effort: None,
                speed: None,
                permission_mode: None,
                endpoint: None,
                title: None,
                no_endpoint: false,
                plugins: None,
                mcp_servers: None,
                disabled_skills: Vec::new(),
                initial_prompt: None,
            },
        )
        .await
        .unwrap();
    let turn = kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            parent.id,
            TurnInput::text("keep parent turn active ".repeat(100)),
        )
        .await
        .unwrap();
    let ask = json!([{"id":"gate","prompt":"Continue?","input":{"kind":"text"}}]);
    let child_prompt = |label: &str| format!("{label}\n!ask {ask}");
    let host = kernel.broker.tool_host(parent.id);
    let context = ToolCallCtx {
        turn: Some(turn),
        ..ToolCallCtx::default()
    };
    let first = host
        .call(
            context.clone(),
            "fleet_delegate",
            json!({"prompt":child_prompt("held child A"),"description":"child A"}),
        )
        .await;
    assert!(
        !first.is_error,
        "first delegation is accepted: {}",
        first.text
    );
    let first: Value = serde_json::from_str(&first.text).unwrap();
    let first_child: fleet_core::SessionId = first["delegate"].as_str().unwrap().parse().unwrap();

    let queued = host
        .call(
            context,
            "fleet_delegate",
            json!({"prompt":child_prompt("child B"),"description":"child B"}),
        )
        .await;
    assert!(
        !queued.is_error,
        "queued delegation is accepted: {}",
        queued.text
    );
    let queued: Value = serde_json::from_str(&queued.text).unwrap();
    assert_eq!(queued["status"], "queued");
    assert_ne!(queued["delegate"], json!(first_child));

    let ended_a = tokio::time::timeout(Duration::from_secs(10), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ended_a.turn, turn);
    assert_eq!(ended_a.delegations, 2);
    assert_eq!(ended_a.provider, None);

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if kernel
                .sessions
                .get(parent.id)
                .await
                .is_ok_and(|session| session.state == fleet_core::model::SessionState::Idle)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("parent turn A committed before starting turn B");

    let turn_b = kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            parent.id,
            TurnInput::text("keep parent turn B active ".repeat(100)),
        )
        .await
        .unwrap();
    let stopped = host
        .call(
            ToolCallCtx {
                turn: Some(turn_b),
                ..ToolCallCtx::default()
            },
            "fleet_delegate_stop",
            json!({"delegate":first_child}),
        )
        .await;
    assert!(
        !stopped.is_error,
        "held child stop succeeds: {}",
        stopped.text
    );
    let queued_child: fleet_core::SessionId = queued["delegate"].as_str().unwrap().parse().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if kernel
                .sessions
                .get(queued_child)
                .await
                .is_ok_and(|session| session.state.is_busy())
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("queued child B starts after child A is stopped during parent turn B");

    let ended_b = tokio::time::timeout(Duration::from_secs(10), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ended_b.turn, turn_b);
    assert_eq!(ended_b.delegations, 0);
    kernel.shutdown().await;
}

#[tokio::test]
async fn canopy_turn_signal_timeout_retries_once_and_preserves_the_same_hash() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    let tap = attach_signal_tap(&rig);
    provider.state.hold_signal.store(true, Ordering::SeqCst);
    tap.record(fleet_core::TurnId::new());
    tokio::time::timeout(
        Duration::from_secs(5),
        provider.state.signal_entered.notified(),
    )
    .await
    .unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(11)).await;
    tokio::time::resume();
    advance_maintenance_until(
        async || provider.state.signals.lock().len() == 2,
        "the 10-second timeout schedules one delayed retry",
    )
    .await;
    provider.state.signal_release.notify_one();
    until(|| rig.service.signal_counters().sent == 1).await;
    let signals = provider.state.signals.lock().clone();
    assert_eq!(signals[0], signals[1]);
    assert_eq!(rig.service.signal_counters().failed, 0);
    assert!(tap.is_enabled());
    advance_maintenance_until(async || true, "no further retry").await;
    advance_maintenance_until(async || true, "no further retry beyond jitter").await;
    assert_eq!(provider.state.signals.lock().len(), 2);
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_turn_signal_cancelled_setting_keeps_a_durable_off_preference_authoritative() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    let tap = attach_signal_tap(&rig);
    let conn = rusqlite::Connection::open(rig.temp.path().join("fleet.db")).unwrap();
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    let service = Arc::clone(&rig.service);
    let request = tokio::spawn(async move { service.set_telemetry(false).await });
    // The off gate closes before its store write, which the transaction is holding.
    until(|| !tap.is_enabled()).await;
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    conn.execute_batch("COMMIT").unwrap();
    let id = format!("canopy.telemetry/{}", provider.origin.key());
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let read_id = id.clone();
            if rig
                .db
                .read(move |conn| fleet_store::kv::get(conn, &read_id))
                .await
                .unwrap()
                .is_some_and(|bytes| bytes == b"false")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let account = rig.service.refresh().await.unwrap();
    rig.record(&account);
    assert_eq!(
        signed_in_account(&account).telemetry.turn_signal,
        Some(false)
    );
    assert!(
        !tap.is_enabled(),
        "disconnecting after a saved off request cannot re-enable sending"
    );
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}

#[tokio::test]
async fn canopy_turn_signal_new_rejection_cannot_be_undone_by_an_older_refresh() {
    let provider = Provider::new().await;
    let mut rig = Rig::new(provider.origin.clone()).await;
    signed_in(&rig.sign_in(&provider).await);
    let tap = attach_signal_tap(&rig);
    provider.state.hold_account.store(true, Ordering::SeqCst);
    let service = Arc::clone(&rig.service);
    let older_refresh = tokio::spawn(async move { service.refresh().await });
    tokio::time::timeout(
        Duration::from_secs(5),
        provider.state.account_entered.notified(),
    )
    .await
    .unwrap();
    provider.state.signal_status.store(401, Ordering::SeqCst);
    tap.record(fleet_core::TurnId::new());
    until(|| !tap.is_enabled()).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !signed_in_account(&rig.service.account().await).expired {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    provider.state.account_release.notify_one();
    let result = older_refresh.await.unwrap().unwrap();
    rig.record(&result);
    assert!(
        signed_in_account(&result).expired,
        "the accepted probe predates the newer key rejection"
    );
    assert!(!tap.is_enabled());
    rig.reopen(provider.origin.clone()).await;
    let tap = attach_signal_tap(&rig);
    assert!(signed_in_account(&rig.service.account().await).expired);
    assert!(!tap.is_enabled());
    // Only a fresh accepted probe may clear the restriction.
    rig.record(&rig.service.refresh().await.unwrap());
    assert!(tap.is_enabled());
    rig.scan(&provider).await;
    rig.service.shutdown().await;
}
