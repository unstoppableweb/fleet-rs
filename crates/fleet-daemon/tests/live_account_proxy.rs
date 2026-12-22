//! Opt-in live tests of the account-proxy path with the real `claude` and
//! `codex` CLIs: a stub `CLIProxyAPI` records what arrives and answers 401 with
//! a CPA-style trace header by default. One ignored case queues a synthetic
//! Claude 429 to check rate-limit observation. This proves the base-URL swap,
//! affinity headers, held-back harness headers, attribution capture and the
//! 429 observer without a provider account or tokens.
#![cfg(unix)]
//!
//! ```text
//! FLEET_LIVE_TESTS=1 cargo test -p fleet-daemon --features live --test live_account_proxy -- --ignored --nocapture
//! ```

#![expect(clippy::print_stderr, reason = "live test: report what happened")]
#![expect(
    clippy::unwrap_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::collections::VecDeque;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_core::SessionId;
use fleet_core::event::TurnInput;
use fleet_core::model::{HarnessKind, HarnessRef, PermissionMode};
use fleet_daemon::bus::Delivery;
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::endpoints::{AccountProxyConfig, RoutingConfig};
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness_claude::{ClaudeConfig, ClaudeDriver};
use fleet_harness_codex::{CodexConfig, CodexDriver};
use fleet_proc::Supervisor;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::request::CreateSession;
use fleet_protocol::response::ResponseBody;
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

const CLIENT_KEY: &str = "cpa-live-client-key-0123456789";
const WAIT: Duration = Duration::from_secs(90);

fn live() -> bool {
    std::env::var("FLEET_LIVE_TESTS").as_deref() == Ok("1")
}

#[derive(Clone, Debug)]
struct Seen {
    request_line: String,
    headers: Vec<(String, String)>,
}

impl Seen {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }
}

/// Answers with the next queued reply, then a synthetic 401; always
/// `X-CPA-VERSION`.
struct Stub {
    addr: SocketAddr,
    seen: Arc<Mutex<Vec<Seen>>>,
    replies: Arc<Mutex<VecDeque<Canned>>>,
}

struct Canned {
    status: u16,
    trace: String,
    headers: Vec<(String, String)>,
    body: String,
}

impl Canned {
    fn new(status: u16, trace: &str) -> Self {
        Self {
            status,
            trace: trace.to_owned(),
            headers: Vec::new(),
            body: r#"{"type":"error","error":{"type":"authentication_error","message":"stub proxy: key refused"}}"#
                .to_owned(),
        }
    }

    fn render(&self, version: &str) -> String {
        let mut response = format!(
            "HTTP/1.1 {} X\r\nx-cpa-trace-id: {}\r\nx-cpa-version: {version}\r\ncontent-type: application/json\r\nconnection: close\r\n",
            self.status, self.trace
        );
        for (name, value) in &self.headers {
            let _ = write!(response, "{name}: {value}\r\n");
        }
        let _ = write!(response, "content-length: {}\r\n\r\n", self.body.len());
        response.push_str(&self.body);
        response
    }
}

impl Stub {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen: Arc<Mutex<Vec<Seen>>> = Arc::default();
        let replies: Arc<Mutex<VecDeque<Canned>>> = Arc::default();
        let version = Arc::new(Mutex::new("8.0.27".to_owned()));
        tokio::spawn({
            let (seen, replies, version) = (
                Arc::clone(&seen),
                Arc::clone(&replies),
                Arc::clone(&version),
            );
            async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        return;
                    };
                    let (seen, replies, version) = (
                        Arc::clone(&seen),
                        Arc::clone(&replies),
                        Arc::clone(&version),
                    );
                    tokio::spawn(async move {
                        let _ = serve(stream, seen, replies, version).await;
                    });
                }
            }
        });
        Self {
            addr,
            seen,
            replies,
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().clone()
    }

    fn reply_with_headers(&self, status: u16, trace: &str, headers: &[(&str, &str)]) {
        let mut reply = Canned::new(status, trace);
        reply.headers = headers
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect();
        r#"{"type":"error","error":{"type":"rate_limit_error","message":"synthetic usage limit"}}"#
            .clone_into(&mut reply.body);
        self.replies.lock().push_back(reply);
    }
}

async fn serve(
    mut stream: TcpStream,
    seen: Arc<Mutex<Vec<Seen>>>,
    replies: Arc<Mutex<VecDeque<Canned>>>,
    version: Arc<Mutex<String>>,
) -> std::io::Result<()> {
    let mut buf = Vec::new();
    let head_end = loop {
        let mut chunk = [0u8; 4096];
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let mut lines = head.lines();
    let request_line = lines.next().unwrap_or_default().to_owned();
    let headers: Vec<(String, String)> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(n, v)| (n.trim().to_ascii_lowercase(), v.trim().to_owned()))
        .collect();
    let length: usize = headers
        .iter()
        .find(|(n, _)| n == "content-length")
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or(0);
    while buf.len() < head_end + length {
        let mut chunk = [0u8; 4096];
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    seen.lock().push(Seen {
        request_line,
        headers,
    });
    let reply = replies
        .lock()
        .pop_front()
        .unwrap_or_else(|| Canned::new(401, "20260101120000-aa-live1"));
    let version = version.lock().clone();
    stream.write_all(reply.render(&version).as_bytes()).await?;
    stream.shutdown().await
}

struct Live {
    kernel: Arc<Kernel>,
    stub: Stub,
    work: tempfile::TempDir,
    _home: tempfile::TempDir,
    notices: Arc<Mutex<Vec<String>>>,
}

async fn start() -> Live {
    let stub = Stub::start().await;
    let home = tempfile::tempdir().unwrap();
    let key = home.path().join("cpa.key");
    std::fs::write(&key, format!("{CLIENT_KEY}\n")).unwrap();
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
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
    let codex = CodexDriver::with_supervisor(CodexConfig::default(), supervisor.clone());
    let kernel = Kernel::open_with(
        Paths::new(home.path().join("fleet")),
        DaemonConfig::default(),
        DriverRegistry::new()
            .with(Arc::new(claude))
            .with(Arc::new(codex)),
        supervisor,
        RoutingConfig {
            account_proxies: vec![AccountProxyConfig {
                name: "cpa".into(),
                url: stub.url(),
                client_key: Some(fleet_core::endpoint::SecretRef(
                    format!("file:{}", key.display()).into(),
                )),
                management_key: None,
                keep_chat_on_one_account: true,
                claude: true,
                codex: true,
            }],
            // The per-harness switch: no endpoint is named when sessions are created.
            claude_account_proxy: Some("cpa".into()),
            codex_account_proxy: Some("cpa".into()),
            ..RoutingConfig::default()
        },
    )
    .await
    .unwrap();
    let notices: Arc<Mutex<Vec<String>>> = Arc::default();
    let mut sub = kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let sink = Arc::clone(&notices);
    tokio::spawn(async move {
        while let Some(d) = sub.next().await {
            if let Delivery::Event(e) = d
                && let EventBody::Session { event, .. } = &*e.body
                && let fleet_core::EventKind::Notice { notice } = &event.kind
            {
                sink.lock().push(notice.code.to_string());
            }
        }
    });
    Live {
        kernel,
        stub,
        work: tempfile::tempdir().unwrap(),
        _home: home,
        notices,
    }
}

impl Live {
    async fn session(&self, kind: HarnessKind) -> SessionId {
        self.session_with_prompt(kind, None, "Reply with the single word hi.")
            .await
    }

    async fn session_with_prompt(
        &self,
        kind: HarnessKind,
        model: Option<&str>,
        prompt: &str,
    ) -> SessionId {
        let session = self
            .kernel
            .sessions
            .create(
                &RequestCtx::internal(),
                CreateSession {
                    labels: fleet_core::session_labels::SessionLabels::default(),
                    select: None,
                    speed: None,
                    mcp_servers: None,
                    harness: HarnessRef::new(kind),
                    worktree: None,
                    cwd: Some(self.work.path().to_owned()),
                    model: model.map(Into::into),
                    permission_mode: Some(PermissionMode::Plan),
                    endpoint: None,
                    title: None,
                    no_endpoint: false,
                    disable_native_subagents: None,
                    reasoning_effort: None,
                    plugins: None,
                    disabled_skills: Vec::new(),
                    initial_prompt: Some(TurnInput::text(prompt)),
                },
            )
            .await
            .unwrap();
        assert!(
            session.endpoint.is_some(),
            "the harness switch routed the session"
        );
        session.id
    }

    async fn wait_for_request(&self, path_prefix: &str) -> Seen {
        let deadline = Instant::now() + WAIT;
        while Instant::now() < deadline {
            if let Some(s) = self
                .stub
                .seen()
                .into_iter()
                .find(|s| s.request_line.starts_with(path_prefix))
            {
                return s;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        panic!(
            "the stub never saw `{path_prefix}`; it saw {:?}",
            self.stub
                .seen()
                .iter()
                .map(|s| s.request_line.clone())
                .collect::<Vec<_>>()
        );
    }

    async fn assert_route(&self, id: SessionId, session_headers_held_back: &[&str]) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let ResponseBody::SessionRoute(route) = self
                .kernel
                .handle(
                    &RequestCtx::internal(),
                    fleet_protocol::request::RequestBody::GetSessionRoute { id },
                )
                .await
                .unwrap()
            else {
                panic!()
            };
            if let Some(route) = route
                && route.credential_rejections >= 1
                && !route.accounts.is_empty()
            {
                assert_eq!(route.connection.as_deref(), Some("cpa"));
                assert_eq!(route.cpa_version.as_deref(), Some("8.0.27"));
                assert_eq!(route.accounts[0].auth_index, "aa");
                eprintln!("route: {route:?}");
                break;
            }
            assert!(
                Instant::now() < deadline,
                "route stats never showed the rejection"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert!(
            self.notices
                .lock()
                .iter()
                .any(|c| c == "account_proxy_credential_rejected"),
            "{:?}",
            self.notices.lock()
        );
        for s in self.stub.seen() {
            for held in session_headers_held_back {
                assert_eq!(s.header(held), None, "{held} must be held back: {s:?}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "runs the real claude CLI; set FLEET_LIVE_TESTS=1"]
async fn claude_through_the_account_proxy_reaches_the_stub_with_affinity() {
    if !live() {
        eprintln!("FLEET_LIVE_TESTS=1 not set; skipping");
        return;
    }
    let live = start().await;
    let id = live.session(HarnessKind::Claude).await;
    let seen = live.wait_for_request("POST /v1/messages").await;
    eprintln!(
        "claude request: path={}, header_names={:?}",
        seen.request_line,
        seen.headers
            .iter()
            .map(|(name, _)| name)
            .collect::<Vec<_>>()
    );
    assert!(
        seen.request_line.contains("beta=true"),
        "{}",
        seen.request_line
    );
    assert_eq!(
        seen.header("authorization"),
        Some(format!("Bearer {CLIENT_KEY}").as_str())
    );
    let sid = seen.header("x-session-id").expect("affinity header");
    assert!(
        sid.starts_with("fleet-") && !sid.contains(&id.to_string()),
        "{sid}"
    );
    assert!(
        seen.header("anthropic-version").is_some(),
        "allow-listed header forwarded"
    );
    live.assert_route(
        id,
        &[
            "x-claude-code-session-id",
            "x-claude-code-agent-id",
            "x-app",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "runs one real claude turn through this test's synthetic cpa-claude upstream; set FLEET_LIVE_TESTS=1"]
async fn one_word_haiku_turn_reaches_the_default_cpa_claude_observer() {
    if !live() {
        eprintln!("FLEET_LIVE_TESTS=1 not set; skipping");
        return;
    }
    let live = start().await;
    let resets_at = fleet_core::Timestamp::now().as_millis() / 1000 + 3600;
    let reset_header = resets_at.to_string();
    live.stub.reply_with_headers(
        429,
        "20261119120000-aa-live2",
        &[
            ("anthropic-ratelimit-unified-status", "rejected"),
            ("anthropic-ratelimit-unified-reset", &reset_header),
        ],
    );
    let id = live
        .session_with_prompt(HarnessKind::Claude, Some("haiku"), "hi")
        .await;
    let seen = live.wait_for_request("POST /v1/messages").await;
    let request_path = seen
        .request_line
        .split_ascii_whitespace()
        .nth(1)
        .and_then(|target| target.split('?').next())
        .unwrap_or_default();
    assert_eq!(request_path, "/v1/messages");

    let deadline = Instant::now() + WAIT;
    loop {
        let row = live.kernel.sessions.get(id).await.unwrap();
        if row.interrupted.as_ref().is_some_and(|stop| {
            stop.limit.as_ref().is_some_and(|limit| {
                limit.resets_at == Some(resets_at)
                    && limit.kind == fleet_core::model::UsageLimitKind::Account
            })
        }) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the default cpa-claude route observer did not capture the synthetic 429"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eprintln!(
        "cpa-claude synthetic 429: path={request_path}, response_header_names=[anthropic-ratelimit-unified-status, anthropic-ratelimit-unified-reset]"
    );
    live.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "runs the real codex CLI; set FLEET_LIVE_TESTS=1"]
async fn codex_through_the_account_proxy_reaches_the_stub_with_affinity() {
    if !live() {
        eprintln!("FLEET_LIVE_TESTS=1 not set; skipping");
        return;
    }
    let live = start().await;
    let id = live.session(HarnessKind::Codex).await;
    let seen = live.wait_for_request("POST /v1/responses").await;
    eprintln!(
        "codex request: path={}, header_names={:?}",
        seen.request_line,
        seen.headers
            .iter()
            .map(|(name, _)| name)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        seen.header("authorization"),
        Some(format!("Bearer {CLIENT_KEY}").as_str())
    );
    let sid = seen.header("x-session-id").expect("affinity header");
    assert!(
        sid.starts_with("fleet-") && !sid.contains(&id.to_string()),
        "{sid}"
    );
    live.assert_route(
        id,
        &[
            "session-id",
            "session_id",
            "thread-id",
            "thread_id",
            "x-codex-turn-metadata",
            "originator",
        ],
    )
    .await;
}

/// Connects a real `CLIProxyAPI`: `FLEET_LIVE_CPA_URL` is its address and the
/// optional `FLEET_LIVE_CPA_KEY_REF` a reference to the client key (such as
/// `env:CPA_KEY`; the key itself is never read here or printed). One check
/// from `set_account_proxy`, one from `test_account_proxy`: two requests, so
/// a wrong key counts twice against the proxy's ban.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "contacts a real CLIProxyAPI; set FLEET_LIVE_TESTS=1 and FLEET_LIVE_CPA_URL"]
async fn a_real_account_proxy_is_set_and_tested() {
    use fleet_protocol::request::RequestBody;

    if !live() {
        eprintln!("FLEET_LIVE_TESTS=1 not set; skipping");
        return;
    }
    let Ok(url) = std::env::var("FLEET_LIVE_CPA_URL") else {
        eprintln!("FLEET_LIVE_CPA_URL not set; skipping");
        return;
    };
    let key = std::env::var("FLEET_LIVE_CPA_KEY_REF")
        .ok()
        .map(|reference| fleet_core::endpoint::SecretRef(reference.into()));
    let home = tempfile::tempdir().unwrap();
    let kernel = Kernel::open_with(
        Paths::new(home.path()),
        DaemonConfig::default(),
        DriverRegistry::new(),
        Supervisor::new(),
        RoutingConfig::default(),
    )
    .await
    .unwrap();
    let ctx = RequestCtx::internal();
    let report = |step: &str, result: &fleet_protocol::routing::AccountProxyResult| {
        let check = &result.check;
        eprintln!(
            "{step}: ok={} failure={:?} version={:?} models={} elapsed_ms={}",
            check.ok,
            check.failure,
            check.version,
            check.models.len(),
            check.elapsed_ms
        );
    };

    let ResponseBody::AccountProxyResult(set) = kernel
        .handle(&ctx, RequestBody::SetAccountProxy { url, key })
        .await
        .unwrap()
    else {
        panic!("expected AccountProxyResult")
    };
    report("set", &set);
    assert!(set.check.ok, "set: {:?}", set.check.message);
    assert!(set.proxy.is_some(), "an ok check saves the connection");

    let ResponseBody::AccountProxyResult(tested) = kernel
        .handle(&ctx, RequestBody::TestAccountProxy)
        .await
        .unwrap()
    else {
        panic!("expected AccountProxyResult")
    };
    report("test", &tested);
    assert!(tested.check.ok, "test: {:?}", tested.check.message);
    kernel.shutdown().await;
}

use ::tempfile as test_tempdir;
