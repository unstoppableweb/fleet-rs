//! Endpoint profiles, secrets and gateway routing through the daemon kernel.
//!
//! The fake harness makes no HTTP calls, so a recording driver captures the
//! `SessionSpec` the daemon hands a harness, and the test plays the harness:
//! it calls the route URL with the route token against a local stub that
//! stands in for a `CLIProxyAPI` server.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::collections::{BTreeMap, VecDeque};
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use fleet_core::endpoint::{
    AntigravityPreset, EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia,
    SecretRef,
};
use fleet_core::event::{ContentBlock, EventKind, ItemBody, Role, TurnInput, TurnOutcome};
use fleet_core::model::{
    Delegation, DelegationStatus, HarnessKind, HarnessRef, InterruptionCause, PermissionMode,
    Session, SessionState, UsageLimitKind,
};
use fleet_core::scheduled::{ScheduledBy, ScheduledSend, ScheduledState};
use fleet_core::session_credential::{SESSION_CREDENTIAL_ENV, SESSION_HOME_ENV, SESSION_ID_ENV};
use fleet_core::{EndpointId, SessionId, TurnId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::{Caller, Evidence, RequestCtx, SessionCaller};
use fleet_daemon::endpoints::{
    AccountProxyConfig, EndpointConfig, EndpointDefaults, RoutingConfig,
    config_profile_id as profile_id,
};
use fleet_daemon::reach::{CallerAuthority, OwnSessions};
use fleet_daemon::scheduled::Clock;
use fleet_daemon::sessions::ChildSpec;
use fleet_daemon::test_support::ManualClock;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths, ServiceError};
use fleet_harness::endpoint::{ResolvedAuth, ResolvedEndpoint, claude_env};
use fleet_harness::fake::FakeDriver;
use fleet_harness::{
    AgentInfo, AuthorityEpoch, EnvInherit, EventSink, HarnessDriver, HarnessError, HarnessSession,
    SessionSpec, TurnModelEvent, TurnModelHook,
};
use fleet_harness_acp::{AcpAgentConfig, spawn_env_for_test};
use fleet_harness_codex::connection::ConnectionConfig;
use fleet_harness_codex::process::{Connector, Process, SpawnConnector, SpawnProfile};
use fleet_harness_codex::{CodexConfig, CodexDriver, CodexError};
use fleet_proc::{EnvPolicy, Supervisor};
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{Catalog, EventBody, SubscriptionFilter};
use fleet_protocol::request::{CreateSession, RequestBody, StopScope};
use fleet_protocol::response::ResponseBody;
use fleet_protocol::routing::{EndpointSource, EndpointTest, TestFailure};
use parking_lot::Mutex;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

const CLIENT_KEY: &str = "cpa-client-key-0123456789";
const ROUTED_SOURCE: &str = "FLEET_TEST_FAKE_GEMINI_ENDPOINT_KEY";
const BEARER_SOURCE: &str = "ANTHROPIC_FLEET_TEST_SYNTHETIC_BEARER";

// ---- recording driver ------------------------------------------------------

/// What the daemon handed the harness for one open.
#[derive(Clone)]
struct Opened {
    session: SessionId,
    check_open: Option<fleet_harness::spi::OpenCheck>,
    launch_check: Option<fleet_harness::spi::OpenCheck>,
    parent: Option<SessionId>,
    endpoint: Option<ResolvedEndpoint>,
    resume: Option<fleet_core::model::NativeRef>,
    routed_source_filtered: bool,
    routed_literal_present: bool,
    native_antigravity_env: Option<Vec<(String, Option<String>)>>,
    antigravity_has_native_spawn_env: Option<bool>,
}

#[derive(Default)]
struct Recorder {
    require_proxy: Arc<AtomicBool>,
    gateway_env: fleet_harness::endpoint::GatewayEnvBinding,
    bearer_probe: Option<Arc<dyn HarnessDriver>>,
    inner: FakeDriver,
    opened: Arc<Mutex<Vec<Opened>>>,
    kind: Option<HarnessKind>,
    close_gate: Option<Arc<CloseGate>>,
    applied_model: Option<&'static str>,
    default_antigravity: Arc<AtomicBool>,
    register_antigravity: bool,
    select_agents: bool,
    antigravity_preset: Option<Box<AcpAgentConfig>>,
    lineage_open_gate: Option<Arc<OpenGate>>,
    lineage_model_gate: Option<Arc<OpenGate>>,
    complete_on_interrupt: bool,
    complete_on_close: bool,
    compact_release: Option<Arc<tokio::sync::Notify>>,
    compact_limit: bool,
    routed_model: bool,
    dispatch_failure: Option<Arc<DispatchFailure>>,
}

pub(super) fn compaction_gated_fake(
    inner: FakeDriver,
    release: Arc<tokio::sync::Notify>,
) -> DriverRegistry {
    DriverRegistry::new().with(Arc::new(Recorder {
        inner,
        compact_release: Some(release),
        ..Recorder::default()
    }))
}

#[derive(Debug, Default)]
struct CloseGate {
    entered: tokio::sync::Notify,
    exit: tokio::sync::Notify,
    returned: tokio::sync::Notify,
}

#[derive(Debug, Default)]
struct OpenGate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[derive(Debug, Default)]
struct DispatchFailure {
    registered: tokio::sync::Notify,
    reject: tokio::sync::Notify,
}

#[derive(Debug)]
struct RecordedSession {
    inner: Arc<dyn HarnessSession>,
    gate: Option<Arc<CloseGate>>,
    applied_model: Option<&'static str>,
    complete_on_interrupt: bool,
    complete_on_close: Option<Arc<tokio::sync::Notify>>,
    routed_model: Option<(Option<compact_str::CompactString>, EventSink)>,
    dispatch_failure: Option<Arc<DispatchFailure>>,
}

#[async_trait]
impl HarnessSession for RecordedSession {
    fn native_ref(&self) -> fleet_core::model::NativeRef {
        self.inner.native_ref()
    }

    fn history_fork_point(&self, turn: TurnId) -> Option<String> {
        self.inner.history_fork_point(turn)
    }

    fn latest_fork_is_at(&self, turn: TurnId, point: &str) -> bool {
        self.inner.latest_fork_is_at(turn, point)
    }

    fn applied_turn_model(&self, _turn: fleet_core::TurnId) -> Option<compact_str::CompactString> {
        self.applied_model.map(Into::into)
    }

    async fn start_turn(
        &self,
        turn: fleet_core::TurnId,
        input: fleet_core::event::TurnInput,
    ) -> Result<(), HarnessError> {
        self.inner.start_turn(turn, input).await
    }

    async fn start_turn_with_model(
        &self,
        turn: TurnId,
        input: TurnInput,
        epoch: Option<AuthorityEpoch>,
        hook: Option<&TurnModelHook<'_>>,
    ) -> Result<(), HarnessError> {
        let notice = hook
            .zip(self.routed_model.as_ref())
            .and_then(|(observe, (model, _))| observe(TurnModelEvent::Confirmed(model.as_deref())));
        if let Some(failure) = &self.dispatch_failure {
            failure.registered.notify_one();
            failure.reject.notified().await;
            return Err(HarnessError::Unavailable(
                "synthetic dispatch failure".into(),
            ));
        }
        self.inner.start_turn_checked(turn, input, epoch).await?;
        if let Some(notice) = notice
            && let Some((_, sink)) = &self.routed_model
        {
            sink.emit(EventKind::Notice { notice }).await.unwrap();
        }
        Ok(())
    }

    async fn interrupt(&self) -> Result<(), HarnessError> {
        if self.complete_on_interrupt {
            self.inner.steer(TurnInput::text("finish")).await
        } else {
            self.inner.interrupt().await
        }
    }

    async fn steer(&self, input: fleet_core::event::TurnInput) -> Result<(), HarnessError> {
        self.inner.steer(input).await
    }

    async fn compact(
        &self,
        turn: TurnId,
        instructions: Option<String>,
    ) -> Result<(), HarnessError> {
        self.inner.compact(turn, instructions).await
    }

    async fn respond(
        &self,
        request: fleet_core::RequestId,
        decision: fleet_core::event::Decision,
    ) -> Result<(), HarnessError> {
        self.inner.respond(request, decision).await
    }

    async fn close(
        &self,
        mode: fleet_harness::CloseMode,
    ) -> Result<fleet_core::model::NativeRef, HarnessError> {
        if let Some(ended) = &self.complete_on_close
            && self.inner.steer(TurnInput::text("finish")).await.is_ok()
        {
            ended.notified().await;
        }
        let Some(gate) = &self.gate else {
            return self.inner.close(mode).await;
        };
        gate.entered.notify_one();
        gate.exit.notified().await;
        let native = self.inner.close(mode).await?;
        // The actor must consume Exited while drive() still owns this call.
        gate.returned.notified().await;
        Ok(native)
    }
}

#[async_trait]
impl HarnessDriver for Recorder {
    fn required_account_proxy(&self, agent: Option<&str>) -> Option<(EndpointApi, Option<&str>)> {
        match agent? {
            "required" => Some((EndpointApi::Anthropic, None)),
            "required-default" => Some((EndpointApi::Anthropic, Some("cpa-claude"))),
            "antigravity" if self.require_proxy.load(Ordering::Relaxed) => {
                Some((EndpointApi::Gemini, Some("cpa-gemini")))
            }
            _ => None,
        }
    }

    fn set_gateway_env_names(
        &self,
        names: fleet_harness::endpoint::GatewayEnvNames,
    ) -> Result<(), HarnessError> {
        self.gateway_env.bind(&names)?;
        if let Some(probe) = &self.bearer_probe {
            probe.set_gateway_env_names(names)?;
        }
        Ok(())
    }

    fn kind(&self) -> HarnessKind {
        self.kind.unwrap_or(HarnessKind::Fake)
    }

    fn agents(&self) -> Vec<AgentInfo> {
        if self.select_agents {
            return ["required-default", "guarded"]
                .into_iter()
                .map(|id| AgentInfo {
                    id: id.into(),
                    display_name: id.into(),
                    unavailable_reason: None,
                    antigravity_preset: None,
                })
                .collect();
        }
        if !self.register_antigravity {
            return Vec::new();
        }
        vec![AgentInfo {
            id: "antigravity".into(),
            display_name: "Antigravity".into(),
            unavailable_reason: None,
            antigravity_preset: Some(AntigravityPreset::Explicit),
        }]
    }

    fn confirms_settings(&self, agent: Option<&str>) -> bool {
        agent == Some("guarded")
    }

    fn catalog_routes(&self, agent: &str) -> Option<Vec<EndpointId>> {
        (agent == "guarded").then(|| vec![profile_id("cpa-claude")])
    }

    fn select_options_for_route(
        &self,
        agent: Option<&str>,
        endpoint: Option<EndpointId>,
    ) -> Vec<fleet_core::capabilities::SelectOptionInfo> {
        if !self.select_agents || (endpoint.is_some() && agent != Some("guarded")) {
            return Vec::new();
        }
        serde_json::from_value(serde_json::json!([{
            "id": "review", "name": "Review", "values": [{"id": "quick", "name": "Swift"}]
        }]))
        .unwrap()
    }

    fn default_agent(&self) -> Option<String> {
        self.default_antigravity
            .load(Ordering::Relaxed)
            .then(|| "antigravity".to_owned())
    }

    fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
        let mut capabilities = fleet_core::Capabilities {
            endpoint_routing: true,
            ..self.inner.capabilities(agent)
        };
        if agent == Some("ri") {
            capabilities.permission_modes = vec![PermissionMode::FullAccess];
        }
        capabilities
    }

    async fn models_for_route(
        &self,
        agent: Option<&str>,
        endpoint: Option<EndpointId>,
    ) -> Vec<fleet_core::capabilities::ModelInfo> {
        if !self.default_antigravity.load(Ordering::Relaxed) {
            return self.inner.models_for_route(agent, endpoint).await;
        }
        if let Some(gate) = &self.lineage_model_gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        let effort = if endpoint.is_some() { "high" } else { "low" };
        vec![
            fleet_core::capabilities::ModelInfo::new("synthetic-model", "Synthetic")
                .default_model()
                .with_efforts([effort]),
            fleet_core::capabilities::ModelInfo::new("other-model", "Other").with_efforts(["low"]),
        ]
    }

    async fn open(
        &self,
        mut spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        if spec.harness.agent.as_deref() == Some("ri")
            && spec.permission_mode != PermissionMode::FullAccess
        {
            return Err(HarnessError::Unsupported("ri requires Full Access"));
        }
        if let Some(probe) = &self.bearer_probe {
            let policy = self.gateway_env.get().unwrap();
            let Some(endpoint) = spec.endpoint.as_ref() else {
                assert!(!policy.read().contains(BEARER_SOURCE));
                return probe.open(spec, sink).await;
            };
            let ResolvedAuth::Bearer(bearer) = &endpoint.auth else {
                panic!("expected loopback bearer")
            };
            assert!(bearer.expose() != "synthetic-upstream");
            let target = claude_env(endpoint)
                .into_iter()
                .find_map(|(name, value)| {
                    (value.as_deref() == Some(bearer.expose())).then_some(name)
                })
                .unwrap();
            assert!(policy.read().contains(BEARER_SOURCE));
            policy.write().insert(target.clone());
            for (name, _) in &mut spec.env {
                if name == BEARER_SOURCE {
                    name.clone_from(&target);
                }
            }
            spec.env.push((
                "FLEET_TEST_SYNTHETIC_EXPECTED".into(),
                Some(bearer.expose().to_owned()),
            ));
            return probe.open(spec, sink).await;
        }
        if let Some(gate) = &self.lineage_open_gate
            && spec.parent.is_some()
            && spec.endpoint.is_some()
        {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        let routed_model = self.routed_model.then(|| {
            (
                self.applied_model
                    .map(Into::into)
                    .or_else(|| spec.model.clone()),
                sink.clone(),
            )
        });
        self.opened.lock().push(Opened {
            session: spec.session,
            check_open: spec.check_open.clone(),
            launch_check: spec.launch_check(),
            parent: spec.parent,
            endpoint: spec.endpoint.clone(),
            resume: spec.resume.clone(),
            routed_source_filtered: self
                .gateway_env
                .get()
                .is_some_and(|names| names.read().contains(ROUTED_SOURCE)),
            routed_literal_present: spec
                .env
                .iter()
                .rev()
                .find(|(name, _)| name == ROUTED_SOURCE)
                .and_then(|(_, value)| value.as_deref())
                == Some("synthetic-session-literal"),
            native_antigravity_env: (spec.harness.kind == HarnessKind::Acp
                && spec.harness.agent.as_deref() == Some("antigravity")
                && spec.endpoint.is_none())
            .then(|| {
                assert_eq!(spec.env_inherit, EnvInherit::Minimal);
                spec.env.clone()
            }),
            antigravity_has_native_spawn_env: self.antigravity_preset.as_ref().map(|preset| {
                let native = spec
                    .env
                    .iter()
                    .fold(EnvPolicy::clean(), |policy, (name, value)| match value {
                        Some(_) if name.starts_with("GOOGLE_") || name.starts_with("GEMINI_") => {
                            policy
                        }
                        Some(value) => policy.set(name, value),
                        None => policy.remove(name),
                    });
                spawn_env_for_test(preset, &spec).unwrap() == native
            }),
        });
        // Exercise adapters whose close was accepted but unload later failed.
        let missing_exit = spec.harness.agent.as_deref() == Some("fake:no_exit=1");
        let unexpected_exit = spec.harness.agent.as_deref() == Some("fake:unexpected_exit=1");
        let compact_release = self.compact_release.clone();
        let compact_limit = self.compact_limit;
        let complete_on_close = self
            .complete_on_close
            .then(|| Arc::new(tokio::sync::Notify::new()));
        let ended = complete_on_close.clone();
        let sink = if missing_exit
            || unexpected_exit
            || compact_release.is_some()
            || ended.is_some()
            || spec.harness.agent.as_deref() == Some("fake:close_error=1")
        {
            let (forward, mut events) = fleet_harness::sink::channel(32);
            tokio::spawn(async move {
                let mut failing_compact = false;
                while let Some(mut event) = events.recv().await {
                    let ended_turn = matches!(
                        &event,
                        fleet_harness::HarnessEvent::Event(
                            fleet_core::event::EventKind::TurnEnded { .. }
                        )
                    );
                    if let fleet_harness::HarnessEvent::Exited { error } = &mut event {
                        if missing_exit {
                            sink.emit(fleet_core::event::EventKind::Notice {
                                notice: fleet_core::event::Notice {
                                    severity: fleet_core::event::Severity::Info,
                                    code: "test_missing_exit".into(),
                                    message: "adapter swallowed the exit notification".into(),
                                    limit: None,
                                    compaction: None,
                                },
                            })
                            .await
                            .unwrap();
                            // Keep the stream open so the actor's exit deadline
                            // (rather than EOF) is what fails the close.
                            std::future::pending::<()>().await;
                            drop(sink);
                            return;
                        }
                        if ended.is_none() {
                            *error = Some("injected harness unload failure".into());
                        }
                    }
                    if let Some(release) = &compact_release
                        && let fleet_harness::HarnessEvent::Event(EventKind::Notice { notice }) =
                            &event
                        && notice.compaction.is_some()
                    {
                        release.notified().await;
                        failing_compact = compact_limit;
                    }
                    if failing_compact
                        && let fleet_harness::HarnessEvent::Event(EventKind::TurnEnded {
                            outcome,
                            ..
                        }) = &mut event
                    {
                        if sink
                            .emit(EventKind::Notice {
                                notice: fleet_core::event::Notice {
                                    severity: fleet_core::event::Severity::Error,
                                    code: "rate_limited".into(),
                                    message: "synthetic compaction 429".into(),
                                    limit: Some(fleet_core::event::LimitNotice {
                                        window: "usage".into(),
                                        percent: Some(100),
                                        resets_at: Some(LIMIT_TEST_NOW + 7200),
                                        kind: Some(UsageLimitKind::Rate),
                                        change: None,
                                    }),
                                    compaction: None,
                                },
                            })
                            .await
                            .is_err()
                        {
                            break;
                        }
                        *outcome = TurnOutcome::Failed {
                            message: "synthetic compaction 429".into(),
                            retryable: false,
                        };
                        failing_compact = false;
                    }
                    if sink.send(event).await.is_err() {
                        break;
                    }
                    if ended_turn && let Some(ended) = &ended {
                        ended.notify_one();
                    }
                    if unexpected_exit && ended_turn {
                        let _ = sink
                            .send(fleet_harness::HarnessEvent::Exited {
                                error: Some("injected stalled consumer".into()),
                            })
                            .await;
                        break;
                    }
                }
            });
            forward
        } else {
            sink
        };
        let inner = self.inner.open(spec, sink).await?;
        Ok(
            if self.close_gate.is_some()
                || self.applied_model.is_some()
                || self.complete_on_interrupt
                || complete_on_close.is_some()
                || routed_model.is_some()
            {
                Arc::new(RecordedSession {
                    inner,
                    gate: self.close_gate.clone(),
                    applied_model: self.applied_model,
                    complete_on_interrupt: self.complete_on_interrupt,
                    complete_on_close,
                    routed_model,
                    dispatch_failure: self.dispatch_failure.clone(),
                })
            } else {
                inner
            },
        )
    }
}

// ---- stub CLIProxyAPI --------------------------------------------------------

#[derive(Clone, Debug)]
struct Seen {
    request_line: String,
    headers: Vec<(String, String)>,
}

/// Answers a management request (`request line`, body) with a JSON body,
/// after the delay.
type Management = (Arc<dyn Fn(&str, &str) -> String + Send + Sync>, Duration);

impl Seen {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }
}

/// One queued answer of the stub.
struct Canned {
    status: u16,
    trace: Option<String>,
    headers: Vec<(String, String)>,
    body: String,
    /// Send the body as `Transfer-Encoding: chunked` (in pieces of 7 bytes)
    /// instead of with a `Content-Length`.
    chunked: bool,
    /// Hold this response until the test releases it.
    release: Option<Arc<tokio::sync::Notify>>,
}

impl Canned {
    fn new(status: u16, trace: &str) -> Self {
        Self {
            status,
            trace: Some(trace.to_owned()),
            headers: Vec::new(),
            body: "{}".to_owned(),
            chunked: false,
            release: None,
        }
    }

    fn render(&self, version: &str) -> String {
        let mut head = format!("HTTP/1.1 {} X\r\n", self.status);
        if let Some(trace) = &self.trace {
            let _ = write!(head, "x-cpa-trace-id: {trace}\r\n");
        }
        let _ = write!(
            head,
            "x-cpa-version: {version}\r\ncontent-type: application/json\r\nconnection: close\r\n"
        );
        for (name, value) in &self.headers {
            let _ = write!(head, "{name}: {value}\r\n");
        }
        if !self.chunked {
            return format!(
                "{head}content-length: {}\r\n\r\n{}",
                self.body.len(),
                self.body
            );
        }
        let mut out = format!("{head}transfer-encoding: chunked\r\n\r\n");
        for piece in self.body.as_bytes().chunks(7) {
            let _ = write!(
                out,
                "{:x}\r\n{}\r\n",
                piece.len(),
                String::from_utf8_lossy(piece)
            );
        }
        out.push_str("0\r\n\r\n");
        out
    }
}

/// Answers with the next queued [`Canned`] answer, then 200 `{}`; always
/// `X-CPA-VERSION`.
struct Stub {
    addr: SocketAddr,
    seen: Arc<Mutex<Vec<Seen>>>,
    replies: Arc<Mutex<VecDeque<Canned>>>,
    version: Arc<Mutex<String>>,
}

impl Stub {
    async fn start() -> Self {
        Self::start_with(None).await
    }

    /// A stub whose `/v8/management/` requests `management` answers (200),
    /// apart from the queued answers.
    async fn start_with(management: Option<Management>) -> Self {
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
                    let (seen, replies, version, management) = (
                        Arc::clone(&seen),
                        Arc::clone(&replies),
                        Arc::clone(&version),
                        management.clone(),
                    );
                    tokio::spawn(async move {
                        let _ = serve(stream, seen, replies, version, management).await;
                    });
                }
            }
        });
        Self {
            addr,
            seen,
            replies,
            version,
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn reply(&self, status: u16, trace: &str) {
        self.replies.lock().push_back(Canned::new(status, trace));
    }

    fn reply_with_headers(&self, status: u16, trace: &str, headers: &[(&str, &str)]) {
        self.replies.lock().push_back(Canned {
            headers: headers
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect(),
            ..Canned::new(status, trace)
        });
    }

    /// Queues an answer with a JSON `body`, sent chunked or with a length.
    fn reply_body(&self, status: u16, body: &str, chunked: bool) {
        self.replies.lock().push_back(Canned {
            body: body.to_owned(),
            chunked,
            ..Canned::new(status, "20260101120000-aa-r0")
        });
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().clone()
    }
}

async fn serve(
    mut stream: TcpStream,
    seen: Arc<Mutex<Vec<Seen>>>,
    replies: Arc<Mutex<VecDeque<Canned>>>,
    version: Arc<Mutex<String>>,
    management: Option<Management>,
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
    let body = String::from_utf8_lossy(&buf[head_end..]).into_owned();
    let answer = management
        .filter(|_| request_line.contains(" /v8/management/"))
        .map(|(answer, delay)| (answer(&request_line, &body), delay));
    seen.lock().push(Seen {
        request_line,
        headers,
    });
    if let Some((body, delay)) = answer {
        tokio::time::sleep(delay).await;
        let canned = Canned {
            body,
            ..Canned::new(200, "20260101120000-ee-mgmt")
        };
        let version = version.lock().clone();
        stream.write_all(canned.render(&version).as_bytes()).await?;
        return stream.shutdown().await;
    }
    let canned = replies
        .lock()
        .pop_front()
        .unwrap_or_else(|| Canned::new(200, "20260101120000-aa-r0"));
    if let Some(release) = &canned.release {
        release.notified().await;
    }
    let version = version.lock().clone();
    stream.write_all(canned.render(&version).as_bytes()).await?;
    stream.shutdown().await
}

// ---- stub harness client ---------------------------------------------------

struct Reply {
    status: u16,
}

/// Plays the harness: POSTs to `<endpoint.base_url><path>` presenting the
/// endpoint's credential, plus `extra` headers.
async fn harness_post(ep: &ResolvedEndpoint, path: &str, extra: &[(&str, &str)]) -> Reply {
    harness_request(ep, "POST", path, extra).await
}

async fn harness_request(
    ep: &ResolvedEndpoint,
    method: &str,
    path: &str,
    extra: &[(&str, &str)],
) -> Reply {
    harness_reply(send_harness_request(ep, method, path, extra, "{}").await).await
}

async fn send_harness_request(
    ep: &ResolvedEndpoint,
    method: &str,
    path: &str,
    extra: &[(&str, &str)],
    body: &str,
) -> TcpStream {
    let rest = ep.base_url.strip_prefix("http://").unwrap();
    let (authority, prefix) = rest.split_once('/').map_or((rest, ""), |(a, p)| (a, p));
    let token = match &ep.auth {
        ResolvedAuth::Bearer(secret) => secret.expose(),
        other => panic!("expected a bearer credential, got {other:?}"),
    };
    let auth = if ep.api == EndpointApi::Gemini {
        format!("x-goog-api-key: {token}")
    } else {
        format!("authorization: Bearer {token}")
    };
    let mut stream = TcpStream::connect(authority).await.unwrap();
    let mut request = format!(
        "{method} /{prefix}{path} HTTP/1.1\r\nhost: {authority}\r\n{auth}\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n"
    );
    for (n, v) in extra {
        let _ = write!(request, "{n}: {v}\r\n");
    }
    request.push_str("\r\n");
    request.push_str(body);
    stream.write_all(request.as_bytes()).await.unwrap();
    stream
}

async fn harness_reply(mut stream: TcpStream) -> Reply {
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw);
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    Reply { status }
}

// ---- rig ----------------------------------------------------------------------

struct Rig {
    kernel: Arc<Kernel>,
    opened: Arc<Mutex<Vec<Opened>>>,
    home: TempDir,
    cwd: TempDir,
}

fn config_profile(
    name: &str,
    base_url: &str,
    auth: EndpointAuth,
    via: EndpointVia,
) -> EndpointConfig {
    EndpointConfig {
        name: name.into(),
        api: EndpointApi::Anthropic,
        base_url: base_url.into(),
        auth,
        headers: BTreeMap::default(),
        model_map: BTreeMap::default(),
        compat: EndpointCompat::default(),
        via,
    }
}

const CODEX_POLICY_TEST_ENV: &str = "OPENAI_FLEET_TEST_UPSTREAM";

#[derive(Default)]
struct RecordCodexEnvPolicy {
    removals: Mutex<Vec<bool>>,
    spawn: Mutex<Option<SpawnConnector>>,
}

#[async_trait]
impl Connector for RecordCodexEnvPolicy {
    async fn connect(&self, profile: &SpawnProfile) -> Result<Process, CodexError> {
        let removed = profile
            .env()
            .iter()
            .any(|(name, value)| name == CODEX_POLICY_TEST_ENV && value.is_none());
        self.removals.lock().push(removed);
        let spawn = self.spawn.lock().clone();
        if let Some(spawn) = spawn {
            return spawn.connect(profile).await;
        }
        Err(CodexError::Launch {
            program: "fake-app-server".into(),
            message: "profile recorded".into(),
        })
    }
}

#[tokio::test]
async fn codex_session_and_model_list_apply_gateway_environment_policy() {
    let home = TempDir::new().unwrap();
    let binary = home.path().join("fake-codex");
    std::fs::write(
        &binary,
        r#"#!/bin/sh
read -r request
printf '%s\n' '{"id":1,"result":{"userAgent":"fake/1","codexHome":"/h"}}'
read -r notification
read -r request
printf '%s\n' '{"id":2,"result":{"data":[{"id":"fake-model","model":"fake-model","displayName":"Fake model","description":"","hidden":false,"isDefault":true,"defaultReasoningEffort":"medium","supportedReasoningEfforts":[]}],"nextCursor":null}}'
while read -r request; do :; done
"#,
    )
    .unwrap();
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
    let connector = Arc::new(RecordCodexEnvPolicy::default());
    let driver = Arc::new(CodexDriver::with_connector(
        CodexConfig {
            binary,
            extra_env: vec![(
                CODEX_POLICY_TEST_ENV.into(),
                Some("obvious-fake-value".into()),
            )],
            ..CodexConfig::default()
        },
        connector.clone(),
    ));
    let drivers = DriverRegistry::new().with(driver.clone());
    let broken_home = TempDir::new().unwrap();
    let broken_paths = Paths::new(broken_home.path());
    std::fs::File::create(&broken_paths.secrets).unwrap();
    let failed = Kernel::open_with(
        broken_paths,
        DaemonConfig::default(),
        drivers.clone(),
        Supervisor::new(),
        RoutingConfig::default(),
    )
    .await;
    assert_eq!(
        failed.err().unwrap().message,
        "MCP vault is unavailable or not private"
    );

    let routing = || RoutingConfig {
        endpoints: vec![config_profile(
            "test-gateway",
            "http://127.0.0.1:9",
            EndpointAuth::Bearer {
                secret: SecretRef(format!("env:{CODEX_POLICY_TEST_ENV}").into()),
            },
            EndpointVia::Gateway,
        )],
        ..RoutingConfig::default()
    };
    let kernel = Kernel::open_with(
        Paths::new(home.path()),
        DaemonConfig::default(),
        drivers.clone(),
        Supervisor::new(),
        routing(),
    )
    .await
    .unwrap();

    let mut spec = SessionSpec::new(SessionId::new(), HarnessKind::Codex, home.path().into());
    spec.env_inherit = fleet_harness::EnvInherit::All;
    let (sink, _stream) = fleet_harness::sink::channel(1);
    assert!(matches!(
        driver.open(spec, sink).await,
        Err(HarnessError::Launch { .. })
    ));
    assert_eq!(
        connector.removals.lock().as_slice(),
        [true],
        "session profile"
    );

    let other_home = TempDir::new().unwrap();
    let conflicting = Kernel::open_with(
        Paths::new(other_home.path()),
        DaemonConfig::default(),
        drivers,
        Supervisor::new(),
        routing(),
    )
    .await;
    match conflicting {
        Ok(other) => {
            other.shutdown().await;
            panic!("a second kernel must not bind a different policy to the same driver");
        }
        Err(error) => assert_eq!(error.code, ErrorCode::Conflict),
    }
    let mut events = kernel
        .bus()
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .unwrap();
    *connector.spawn.lock() = Some(SpawnConnector::new(
        kernel.deps.supervisor.clone(),
        ConnectionConfig::default(),
    ));
    let models = driver.models_for_speed(None).await;
    assert_eq!(
        models.len(),
        1,
        "the fake app-server changed the model list"
    );
    assert_eq!(
        connector.removals.lock().as_slice(),
        [true, true],
        "model-list profile"
    );
    let notified = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(Delivery::Event(entry)) = events.next().await {
            if matches!(*entry.body, EventBody::CatalogChanged(Catalog::Harnesses)) {
                return true;
            }
        }
        false
    })
    .await;
    driver.shutdown().await;
    kernel.shutdown().await;
    assert!(
        matches!(notified, Ok(true)),
        "the first kernel must receive the catalog change"
    );
}

#[tokio::test]
async fn codex_policy_keeps_a_stored_profile_on_proxy_connect_and_disconnect() {
    let stub = Stub::start().await;
    let home = TempDir::new().unwrap();
    let connector = Arc::new(RecordCodexEnvPolicy::default());
    let driver = Arc::new(CodexDriver::with_connector(
        CodexConfig::default(),
        connector.clone(),
    ));
    let kernel = Kernel::open_with(
        Paths::new(home.path()),
        DaemonConfig::default(),
        DriverRegistry::new().with(driver.clone()),
        Supervisor::new(),
        RoutingConfig::default(),
    )
    .await
    .unwrap();
    let endpoints = &kernel.deps.endpoints;
    let mut stored = profile("stored", &stub.url(), EndpointVia::Gateway);
    stored.id = fleet_daemon::endpoints::config_profile_id("cpa-codex");
    stored.auth = EndpointAuth::Bearer {
        secret: SecretRef(format!("env:{CODEX_POLICY_TEST_ENV}").into()),
    };
    endpoints.put(stored).await.unwrap();

    let observe = || async {
        let spec = SessionSpec::new(SessionId::new(), HarnessKind::Codex, home.path().into());
        let (sink, _stream) = fleet_harness::sink::channel(1);
        assert!(matches!(
            driver.open(spec, sink).await,
            Err(HarnessError::Launch { .. })
        ));
        connector.removals.lock().pop().unwrap()
    };

    let before = observe().await;
    stub.reply_body(200, r#"{"data":[]}"#, false);
    assert!(
        endpoints
            .set_account_proxy(&stub.url(), None)
            .await
            .unwrap()
            .check
            .ok
    );
    let connected = observe().await;
    endpoints.remove_account_proxy().await.unwrap();
    let disconnected = observe().await;

    kernel.shutdown().await;
    assert!(before, "the stored endpoint records its removal");
    assert_eq!(
        (connected, disconnected),
        (true, true),
        "proxy connect and disconnect must preserve the stored removal"
    );
}

#[tokio::test]
async fn startup_warns_and_skips_configured_routes_with_reserved_environment_names() {
    use fleet_harness::endpoint::CODEX_KEY_ENV;

    struct WarningWriter(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for WarningWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    const SECRET_VALUE: &str = "test-only-reserved-env-key-value";
    const CHILD_MARKER: &str = "FLEET_TEST_RESERVED_ENV_LOG_CAPTURE_CHILD";
    const CHILD_MARKER_VALUE: &str = "isolated-reserved-env-log-capture-v1";

    // Scoped subscribers share tracing's process-level callsite registry.
    if std::env::var_os(CHILD_MARKER).as_deref() != Some(std::ffi::OsStr::new(CHILD_MARKER_VALUE)) {
        let child = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "endpoints::startup_warns_and_skips_configured_routes_with_reserved_environment_names",
                "--test-threads=1",
                "--nocapture",
            ])
            .env(CHILD_MARKER, CHILD_MARKER_VALUE)
            .env(CODEX_KEY_ENV, SECRET_VALUE)
            .output()
            .await
            .unwrap();
        assert!(
            child.status.success(),
            "isolated reserved-environment log capture failed"
        );
        assert!(
            String::from_utf8_lossy(&child.stdout)
                .contains("test result: ok. 1 passed; 0 failed; 0 ignored;"),
            "child did not run exactly one reserved-environment test"
        );
        let secret = SECRET_VALUE.as_bytes();
        assert!(
            !child
                .stdout
                .windows(secret.len())
                .any(|window| window == secret)
                && !child
                    .stderr
                    .windows(secret.len())
                    .any(|window| window == secret),
            "reserved environment value appeared in child output"
        );
        return;
    }

    let warnings = Arc::new(Mutex::new(Vec::new()));
    let capture = Arc::clone(&warnings);
    let _subscriber = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .with_writer(move || WarningWriter(Arc::clone(&capture)))
            .finish(),
    );
    let endpoint = |profile_name, auth| {
        config_profile(
            profile_name,
            "http://127.0.0.1:9",
            auth,
            EndpointVia::Gateway,
        )
    };
    let auth = |name| EndpointAuth::Bearer {
        secret: SecretRef(format!("env:{name}").into()),
    };
    let proxy = |name: &str, key: Option<&str>| AccountProxyConfig {
        name: name.into(),
        url: "http://127.0.0.1:9".into(),
        client_key: key.map(|key| SecretRef(format!("env:{key}").into())),
        management_key: None,
        keep_chat_on_one_account: false,
        claude: false,
        codex: true,
    };
    let home = TempDir::new().unwrap();
    let kernel = Kernel::open_with(
        Paths::new(home.path()),
        DaemonConfig::default(),
        DriverRegistry::new(),
        Supervisor::new(),
        RoutingConfig {
            endpoints: vec![
                endpoint("reserved-endpoint", auth(CODEX_KEY_ENV)),
                endpoint("reserved-path", auth("PATH")),
                endpoint("valid-endpoint", EndpointAuth::None),
            ],
            account_proxies: vec![
                proxy("reserved-proxy", Some(CODEX_KEY_ENV)),
                proxy("reserved-home", Some("HOME")),
                proxy("valid-proxy", None),
            ],
            codex_account_proxy: Some("reserved-proxy".into()),
            codex_quota_proxy: Some("reserved-proxy".into()),
            ..RoutingConfig::default()
        },
    )
    .await
    .expect("reserved references must not stop daemon startup");
    let endpoints = &kernel.deps.endpoints;
    for profile_name in [
        "reserved-endpoint",
        "reserved-proxy-codex",
        "reserved-path",
        "reserved-home-codex",
    ] {
        let error = endpoints.find_by_name(profile_name).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidRequest);
        assert!(error.message.contains("startup warning"));
    }
    for profile_name in ["valid-endpoint", "valid-proxy-codex"] {
        assert!(
            endpoints
                .find_by_name(profile_name)
                .await
                .unwrap()
                .is_some()
        );
    }
    assert!(
        endpoints
            .default_for(&HarnessRef::new(HarnessKind::Codex))
            .await
            .is_err()
    );
    kernel.shutdown().await;
    let warnings = warnings.lock();
    let warnings = std::str::from_utf8(&warnings).unwrap();
    assert!(
        !warnings.contains(SECRET_VALUE),
        "reserved environment value appeared in startup warning logs"
    );
    for (entry, name) in [
        ("reserved-endpoint", CODEX_KEY_ENV),
        ("reserved-proxy", CODEX_KEY_ENV),
        ("reserved-path", "PATH"),
        ("reserved-home", "HOME"),
    ] {
        assert!(
            warnings.lines().any(|line| line.contains("WARN")
                && line.contains(entry)
                && line.contains(name)
                && line.contains(" is reserved")),
            "missing warning for {entry}"
        );
    }
}

#[tokio::test]
async fn skipped_configured_routes_keep_shadowing_stored_routes() {
    const ENDPOINT: &str = "overridden-claude";
    const PROXY_ENDPOINT: &str = "cpa-codex";
    const URL: &str = "http://127.0.0.1:9";
    let home = TempDir::new().unwrap();
    let paths = Paths::new(home.path());
    let stored = profile(ENDPOINT, URL, EndpointVia::Gateway);
    let store = fleet_store::Store::open(&paths.db, fleet_store::StoreConfig::default()).unwrap();
    store
        .write(fleet_store::WriteCmd::UpsertEndpointProfile(stored.clone()))
        .await
        .unwrap();
    store
        .write(fleet_store::WriteCmd::PutKv {
            key: "account_proxy".into(),
            value: serde_json::to_vec(&serde_json::json!({"url": URL})).unwrap(),
        })
        .await
        .unwrap();
    store.close().await.unwrap();

    let claude = Recorder {
        kind: Some(HarnessKind::Claude),
        ..Recorder::default()
    };
    let codex = Recorder {
        kind: Some(HarnessKind::Codex),
        ..Recorder::default()
    };
    let claude_opens = Arc::clone(&claude.opened);
    let codex_opens = Arc::clone(&codex.opened);
    let kernel = Kernel::open_with(
        paths,
        DaemonConfig::default(),
        DriverRegistry::new()
            .with(Arc::new(claude))
            .with(Arc::new(codex)),
        Supervisor::new(),
        RoutingConfig {
            endpoints: vec![config_profile(
                ENDPOINT,
                URL,
                EndpointAuth::Bearer {
                    secret: SecretRef("env:PATH".into()),
                },
                EndpointVia::Gateway,
            )],
            account_proxies: vec![AccountProxyConfig {
                name: "cpa".into(),
                url: URL.into(),
                client_key: Some(SecretRef("env:HOME".into())),
                management_key: None,
                keep_chat_on_one_account: false,
                claude: true,
                codex: true,
            }],
            defaults: EndpointDefaults {
                claude: Some(ENDPOINT.into()),
                ..EndpointDefaults::default()
            },
            codex_account_proxy: Some("cpa".into()),
            ..RoutingConfig::default()
        },
    )
    .await
    .unwrap();
    let endpoints = &kernel.deps.endpoints;
    let mut failures = Vec::new();
    for (kind, name, id) in [
        (HarnessKind::Claude, ENDPOINT, stored.id),
        (
            HarnessKind::Codex,
            PROXY_ENDPOINT,
            fleet_daemon::endpoints::config_profile_id(PROXY_ENDPOINT),
        ),
    ] {
        let harness = HarnessRef::new(kind);
        let request = |endpoint| CreateSession {
            harness: harness.clone(),
            endpoint,
            ..create_req(home.path())
        };
        for (lookup, result) in [
            ("by name", endpoints.find_by_name(name).await.map(drop)),
            ("default", endpoints.default_for(&harness).await.map(drop)),
            (
                "session default",
                kernel
                    .sessions
                    .create(&RequestCtx::internal(), request(None))
                    .await
                    .map(drop),
            ),
            (
                "session explicit ID",
                kernel
                    .sessions
                    .create(&RequestCtx::internal(), request(Some(id)))
                    .await
                    .map(drop),
            ),
        ] {
            if !matches!(result, Err(error) if error.code == ErrorCode::InvalidRequest && error.message.contains(name) && error.message.contains("startup warning"))
            {
                failures.push((name, lookup));
            }
        }
    }
    let proxy_visible = endpoints.account_proxy().is_some();
    let opened = !claude_opens.lock().is_empty() || !codex_opens.lock().is_empty();
    kernel.shutdown().await;
    assert!(
        failures.is_empty(),
        "lookups did not fail closed: {failures:?}"
    );
    assert!(!proxy_visible && !opened, "a stored route became active");
}

fn proxy(stub: &Stub, keep: bool) -> AccountProxyConfig {
    AccountProxyConfig {
        name: "cpa".into(),
        url: stub.url(),
        client_key: None,
        management_key: None,
        keep_chat_on_one_account: keep,
        claude: true,
        codex: true,
    }
}

async fn rig(routing: RoutingConfig) -> Rig {
    rig_for(routing, HarnessKind::Fake).await
}

async fn rig_for(routing: RoutingConfig, kind: HarnessKind) -> Rig {
    let recorder = Recorder {
        kind: Some(kind),
        ..Recorder::default()
    };
    rig_with_recorder(routing, recorder).await
}

#[tokio::test]
async fn cold_proxy_catalog_names_the_endpoint_used_by_create() {
    let rig = required_proxy_rig().await;
    let list = rig.kernel.harnesses().await;
    let agent = &list[0].agents[0];
    assert_eq!(agent.select_options.len(), 1);
    let row = create_routed(&rig, "required-default", "").await.unwrap();
    rig.kernel.shutdown().await;
    let catalog = agent.routed_catalogs.as_ref().expect("cold proxy default");
    assert_eq!(catalog.default_endpoint, row.endpoint);
    assert_eq!(catalog.routes.len(), 0);
}

#[tokio::test]
async fn guarded_agent_lists_native_and_routed_select_choices() {
    let rig = required_proxy_rig().await;
    let list = rig.kernel.harnesses().await;
    rig.kernel.shutdown().await;
    let agent = &list[0].agents[1];
    let routes = &agent.routed_catalogs.as_ref().unwrap().routes;
    assert_eq!(agent.select_options[0].id, "review");
    assert_eq!(routes[0].select_options, agent.select_options);
}

async fn required_proxy_rig() -> Rig {
    let url = "http://127.0.0.1:1";
    let direct = config_profile("direct", url, EndpointAuth::None, EndpointVia::Direct);
    let proxy = serde_json::json!({ "name": "cpa", "url": url });
    let routing = RoutingConfig {
        endpoints: vec![direct],
        account_proxies: vec![
            serde_json::from_value(proxy).unwrap(),
            serde_json::from_value(serde_json::json!({ "name": "other", "url": url })).unwrap(),
        ],
        ..RoutingConfig::default()
    };
    let recorder = Recorder {
        kind: Some(HarnessKind::Acp),
        select_agents: true,
        ..Recorder::default()
    };
    rig_with_recorder(routing, recorder).await
}
async fn create_routed(rig: &Rig, agent: &str, profile: &str) -> Result<Session, ServiceError> {
    rig.create(|req| {
        req.harness = proxy_test_agent(agent);
        req.endpoint = (!matches!(profile, "" | "native")).then(|| profile_id(profile));
        req.no_endpoint = profile == "native";
    })
    .await
}
fn proxy_test_agent(agent: &str) -> HarnessRef {
    let mut harness = HarnessRef::new(HarnessKind::Acp);
    harness.agent = Some(agent.into());
    harness
}
#[tokio::test]
async fn required_proxy_create_rejects_direct_opt_out_and_missing_default() {
    let rig = required_proxy_rig().await;
    for (agent, profile) in [
        ("required", "direct"),
        ("required-default", "native"),
        ("required", ""),
        ("required", "cpa-codex"),
    ] {
        let result = create_routed(&rig, agent, profile).await;
        assert!(result.is_err(), "accepted {agent} with {profile:?}");
        assert!(rig.opened.lock().is_empty());
    }
    for (agent, profile) in [("required", "cpa-claude"), ("required-default", "")] {
        let row = create_routed(&rig, agent, profile).await.unwrap();
        assert_eq!(row.endpoint, Some(profile_id("cpa-claude")));
    }
    rig.kernel.shutdown().await;
}
#[tokio::test]
async fn required_proxy_route_change_refuses_without_mutation() {
    let rig = required_proxy_rig().await;
    let row = create_routed(&rig, "required", "cpa-claude").await.unwrap();
    let sessions = &rig.kernel.sessions;
    for parked in [false, true] {
        if parked {
            sessions.park(row.id).await.unwrap();
        }
        let before = sessions.get(row.id).await.unwrap();
        for endpoint in [before.endpoint, Some(profile_id("other-claude")), None] {
            let result = sessions.update_endpoint(row.id, endpoint).await;
            assert_required_proxy_refusal(result, &before, &rig).await;
        }
    }
    rig.kernel.shutdown().await;
}

async fn assert_required_proxy_refusal(
    result: Result<Session, ServiceError>,
    before: &Session,
    rig: &Rig,
) {
    let after = rig.kernel.sessions.get(before.id).await.unwrap();
    assert_eq!(after.endpoint, before.endpoint);
    assert_eq!(after.native_sign_in, before.native_sign_in);
    assert_eq!(after.state, before.state);
    assert_eq!(after.handoff, before.handoff);
    assert_eq!(rig.opened.lock().len(), 1);
    let error = result.unwrap_err();
    assert_eq!(error.code, ErrorCode::Unsupported);
    assert_eq!(error.message, "not supported for this agent yet");
}

#[tokio::test]
async fn same_route_native_choice_without_driver() {
    let rig = rig_for(RoutingConfig::default(), HarnessKind::Acp).await;
    let row = create_routed(&rig, "legacy", "").await.unwrap();
    rig.kernel.sessions.park(row.id).await.unwrap();
    rig.kernel.shutdown().await;
    let kernel = Kernel::open_with(
        Paths::new(rig.home.path()),
        DaemonConfig::default(),
        DriverRegistry::new(),
        Supervisor::new(),
        RoutingConfig::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        kernel.sessions.get(row.id).await.unwrap().native_sign_in,
        Some(false)
    );
    assert_eq!(
        kernel
            .sessions
            .update_endpoint(row.id, None)
            .await
            .unwrap()
            .native_sign_in,
        Some(true)
    );
    assert_eq!(
        kernel.sessions.get(row.id).await.unwrap().native_sign_in,
        Some(true)
    );
    kernel.shutdown().await;
}

#[tokio::test]
async fn required_proxy_activation_during_health_probe() {
    for stored in [false, true] {
        let stub = Stub::start().await;
        let routing = RoutingConfig {
            account_proxies: if stored {
                vec![]
            } else {
                vec![proxy(&stub, false)]
            },
            ..RoutingConfig::default()
        };
        let rig = rig_for(routing, HarnessKind::Acp).await;
        let endpoints = &rig.kernel.deps.endpoints;
        if stored {
            stub.reply_body(200, r#"{"data":[]}"#, false);
            assert!(
                endpoints
                    .set_account_proxy(&stub.url(), None)
                    .await
                    .unwrap()
                    .check
                    .ok
            );
        }
        let release = Arc::new(tokio::sync::Notify::new());
        stub.replies.lock().push_back(Canned {
            body: r#"{"data":[]}"#.into(),
            release: Some(Arc::clone(&release)),
            ..Canned::new(200, "probe")
        });
        let count = stub.seen().len();
        let probe = endpoints.test_account_proxy();
        tokio::pin!(probe);
        tokio::select! {
            result = &mut probe => panic!("probe finished early: {result:?}"),
            () = crate::wait::wait_for("health probe request", || async { (stub.seen().len() > count).then_some(()) }) => {}
        }
        let create = tokio::time::timeout(
            Duration::from_secs(5),
            create_routed(&rig, "required", "cpa-claude"),
        );
        let result = tokio::select! {
            result = &mut probe => panic!("probe finished during activation: {result:?}"),
            result = create => result,
        };
        stub.reply_body(200, r#"{"data":[{"id":"newer"}]}"#, false);
        let newer = tokio::time::timeout(Duration::from_secs(5), endpoints.test_account_proxy());
        assert!(newer.await.unwrap().unwrap().check.ok);
        release.notify_one();
        assert_eq!(probe.await.unwrap_err().code, ErrorCode::Conflict);
        let check = endpoints.account_proxy().unwrap().check.unwrap();
        assert_eq!(check.models[0].id, "newer");
        result
            .expect("activation waited for the health probe")
            .unwrap();
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn required_proxy_refuses_removed_proxy_at_activation() {
    assert_removed_proxy_refused(false).await;
}

#[tokio::test]
async fn required_proxy_refuses_removal_before_registration() {
    assert_removed_proxy_refused(true).await;
}

async fn assert_removed_proxy_refused(at_registration: bool) {
    let rig = rig_for(RoutingConfig::default(), HarnessKind::Acp).await;
    let stub = Stub::start().await;
    stub.reply_body(200, r#"{"data":[]}"#, false);
    let endpoints = &rig.kernel.deps.endpoints;
    assert!(
        endpoints
            .set_account_proxy(&stub.url(), None)
            .await
            .unwrap()
            .check
            .ok
    );
    let row = create_routed(&rig, "required", "cpa-claude").await.unwrap();
    let sessions = &rig.kernel.sessions;
    sessions.park(row.id).await.unwrap();
    rig.opened.lock().clear();
    let (prepared, release) = if at_registration {
        fleet_daemon::endpoints::pause_before_proxy_register(row.id)
    } else {
        sessions.reopen_prepared_pause().arm(row.id)
    };
    let reopen = rig.call(RequestBody::ResumeSession {
        id: row.id,
        scope: StopScope::Session,
    });
    tokio::pin!(reopen);
    tokio::select! {
        result = &mut reopen => panic!("reopened before the pause: {result:?}"),
        result = prepared => result.unwrap(),
    }
    let registered = endpoints.route_counters().registered;
    endpoints.remove_account_proxy().await.unwrap();
    release.send(()).unwrap();
    assert!(reopen.await.is_err());
    assert!(rig.opened.lock().is_empty());
    assert!(endpoints.route_stats(row.id).is_none());
    assert_eq!(endpoints.route_counters().registered, registered);
    rig.kernel.shutdown().await;
}
#[tokio::test]
async fn required_proxy_handoff_refuses_without_mutation() {
    use fleet_core::Change::Keep;
    let rig = required_proxy_rig().await;
    let row = create_routed(&rig, "native", "cpa-claude").await.unwrap();
    let result = rig
        .kernel
        .sessions
        .queue_handoff(
            true,
            row.id,
            fleet_protocol::HandoffChange::Queue {
                harness: proxy_test_agent("required-default"),
                force: false,
                covers: None,
            },
            Keep,
            Keep,
        )
        .await;
    assert_required_proxy_refusal(result, &row, &rig).await;
    rig.kernel.shutdown().await;
}

async fn rig_with_recorder(routing: RoutingConfig, recorder: Recorder) -> Rig {
    rig_with_config(routing, recorder, DaemonConfig::default()).await
}

async fn rig_with_config(routing: RoutingConfig, recorder: Recorder, config: DaemonConfig) -> Rig {
    let opened = Arc::clone(&recorder.opened);
    let home = TempDir::new().unwrap();
    let kernel = Box::pin(Kernel::open_with(
        Paths::new(home.path()),
        config,
        DriverRegistry::new().with(Arc::new(recorder)),
        Supervisor::new(),
        routing,
    ))
    .await
    .expect("kernel opens");
    Rig {
        kernel,
        opened,
        home,
        cwd: TempDir::new().unwrap(),
    }
}

/// A client key in a 0600 file under the rig's home.
fn key_file(dir: &Path, text: &str) -> SecretRef {
    let path = dir.join("cpa.key");
    std::fs::write(&path, format!("{text}\n")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    SecretRef(format!("file:{}", path.display()).into())
}

fn create_req(cwd: &Path) -> CreateSession {
    CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        speed: None,
        mcp_servers: None,
        harness: HarnessRef::new(HarnessKind::Fake),
        worktree: None,
        cwd: Some(cwd.to_owned()),
        model: None,
        permission_mode: None,
        endpoint: None,
        title: None,
        no_endpoint: false,
        reasoning_effort: None,
        plugins: None,
        disabled_skills: Vec::new(),
        initial_prompt: None,
    }
}

#[tokio::test]
async fn ri_defaults_to_full_access_and_replays_before_checking_the_floor() {
    let rig = rig_with_recorder(
        RoutingConfig::default(),
        Recorder {
            kind: Some(HarnessKind::Acp),
            ..Recorder::default()
        },
    )
    .await;
    let mut ctx = RequestCtx::internal();
    let request = |permission_mode| CreateSession {
        harness: HarnessRef {
            kind: HarnessKind::Acp,
            agent: Some("ri".into()),
        },
        permission_mode,
        ..create_req(rig.cwd.path())
    };
    let sessions = &rig.kernel.sessions;
    let session = sessions.create(&ctx, request(None)).await.unwrap();
    assert_eq!(session.permission_mode, PermissionMode::FullAccess);
    let mut authority = CallerAuthority {
        floor: None,
        tree: Vec::new(),
        process: None,
        own: OwnSessions::default(),
    };
    ctx.meta.idempotency_key = Some("ri-create".into());
    let session = sessions
        .create_with_authority(&ctx, request(None), &authority)
        .await
        .unwrap();
    assert_eq!(session.permission_mode, PermissionMode::FullAccess);
    authority.floor = Some(PermissionMode::Ask);
    let replay = sessions
        .create_with_authority(&ctx, request(None), &authority)
        .await
        .unwrap();
    assert_eq!(replay.id, session.id);
    ctx.meta.idempotency_key = Some("ri-create-new".into());
    let error = sessions
        .create_with_authority(&ctx, request(None), &authority)
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Unauthorized);
    assert_eq!(rig.opened.lock().len(), 2);
    authority.floor = None;
    ctx.meta.idempotency_key = Some("ri-correct-mode".into());
    let error = sessions
        .create_with_authority(&ctx, request(Some(PermissionMode::Ask)), &authority)
        .await
        .unwrap_err();
    assert!(error.message.contains("requires Full Access"), "{error}");
    let corrected = sessions
        .create_with_authority(&ctx, request(Some(PermissionMode::FullAccess)), &authority)
        .await
        .unwrap();
    assert_eq!(corrected.permission_mode, PermissionMode::FullAccess);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn ri_refuses_an_ask_child_before_launch() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let binary = home.path().join("ri");
    std::fs::write(&binary, "#!/bin/sh\n: > \"$0.launched\"\n").unwrap();
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
    let acp = fleet_harness_acp::AcpDriver::new(
        fleet_harness_acp::AcpDriverConfig::new().agent(AcpAgentConfig::ri(&binary, home.path())),
    );
    let kernel = Box::pin(Kernel::open_with(
        Paths::new(home.path()),
        DaemonConfig::default(),
        DriverRegistry::new()
            .with(Arc::new(FakeDriver::default()))
            .with(Arc::new(acp)),
        Supervisor::new(),
        RoutingConfig::default(),
    ))
    .await
    .unwrap();
    let ctx = RequestCtx::internal();
    let sessions = &kernel.sessions;
    let parent = sessions.create(&ctx, create_req(cwd.path())).await.unwrap();
    assert_eq!(parent.permission_mode, PermissionMode::Ask);
    let mut request = create_req(cwd.path());
    request.harness = HarnessRef::new(HarnessKind::Acp);
    request.harness.agent = Some("ri".into());
    request.permission_mode = Some(PermissionMode::Ask);
    let child = sessions
        .create_child(&ctx, parent.id, request.clone())
        .await;
    assert!(!binary.with_extension("launched").exists(), "ri launched");
    let error = child.unwrap_err();
    assert!(error.message.contains("ri requires Full Access"), "{error}");
    request.permission_mode = Some(PermissionMode::AcceptEdits);
    let error = sessions.create(&ctx, request).await.unwrap_err();
    assert!(error.message.contains("ACP agent requires Full Access"));
    kernel.shutdown().await;
}

impl Rig {
    async fn create(
        &self,
        mutate: impl FnOnce(&mut CreateSession),
    ) -> Result<Session, ServiceError> {
        let mut req = create_req(self.cwd.path());
        mutate(&mut req);
        self.kernel
            .sessions
            .create(&RequestCtx::internal(), req)
            .await
    }

    async fn call(&self, body: RequestBody) -> Result<ResponseBody, ServiceError> {
        self.kernel.handle(&RequestCtx::internal(), body).await
    }

    async fn call_as_person(&self, body: RequestBody) -> Result<ResponseBody, ServiceError> {
        let mut ctx = RequestCtx::internal();
        ctx.caller = Caller::Person;
        self.kernel.handle(&ctx, body).await
    }

    fn last_open(&self) -> Opened {
        self.opened
            .lock()
            .last()
            .cloned()
            .expect("a harness was opened")
    }

    fn subscribe(&self) -> Subscription {
        self.kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .unwrap()
    }
}

fn profile(name: &str, base_url: &str, via: EndpointVia) -> EndpointProfile {
    EndpointProfile {
        id: EndpointId::new(),
        name: name.into(),
        api: EndpointApi::Anthropic,
        base_url: base_url.into(),
        auth: EndpointAuth::None,
        headers: BTreeMap::default(),
        model_map: BTreeMap::default(),
        compat: EndpointCompat::default(),
        via,
    }
}

#[cfg(unix)]
#[tokio::test]
async fn cold_catalog_before_first_acp_session() {
    check_cold_catalog(Some("cpa-claude")).await;
}

#[cfg(unix)]
#[tokio::test]
async fn cold_catalog_for_explicit_proxy_without_default() {
    check_cold_catalog(None).await;
}

#[cfg(unix)]
async fn check_cold_catalog(default: Option<&str>) {
    use fleet_core::capabilities::{HarnessSelection, SelectChoice};
    use fleet_harness_acp::{AcpDriver, AcpDriverConfig, EndpointEnvMapping};
    use rustix::fs::{Mode, OFlags, open};

    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let directory = cwd.path().to_str().unwrap();
    let probe = r#"
        echo probe >> "$1/probes"
        read -r release < "$1/release"
        printf '%s\n' '{"version":1,"configOptions":[
          {"id":"review","name":"Review model","category":"model","type":"select","optionsSource":"route_models","currentValue":"quick"},
          {"id":"backup","name":"Backup","category":"model","type":"select","options":[{"value":"safe","name":"Safe"}]}]}'
    "#;
    let script = r#"
        : > "$1/opened"
        primary='{"id":"model","name":"Model","category":"model","type":"select","currentValue":"main","options":[{"value":"main","name":"Main"}]}'
        review() { printf '{"id":"review","name":"Review model","category":"model","type":"select","currentValue":"%s","options":[{"value":"deep","name":"Thorough"},{"value":"live","name":"Live"}]}' "$1"; }
        respond() { printf '{"jsonrpc":"2.0","id":%s,"result":%s}\n' "$1" "$2"; }
        while IFS= read -r line; do
            id=$(printf '%s\n' "$line" | /usr/bin/sed -En 's/.*"id":[ ]*([0-9]+|"[^"]+").*/\1/p')
            case "$line" in
                *'"initialize"'*) respond "$id" '{"protocolVersion":1}' ;;
                *'"session/new"'*)
                    if [ -f "$1/selected" ]; then
                        respond "$id" '{"sessionId":"second","configOptions":[]}'
                    else
                        respond "$id" '{"sessionId":"first","configOptions":['"$(review live),$primary"']}'
                    fi ;;
                *'"session/set_config_option"'*)
                    printf '%s\n' "$line" > "$1/selected"
                    respond "$id" '{"configOptions":['"$(review deep),$primary"']}' ;;
            esac
        done
    "#;
    let release = cwd.path().join("release");
    let status = std::process::Command::new("mkfifo").arg(&release).status();
    assert!(status.unwrap().success());
    let gate = open(&release, OFlags::RDWR | OFlags::NONBLOCK, Mode::empty()).unwrap();
    let mut agent = AcpAgentConfig::new("custom", "/bin/sh")
        .args(["-c", script, "fixture", directory])
        .endpoint_mapping(EndpointEnvMapping::Claude);
    agent.required_account_proxy = Some((EndpointApi::Anthropic, default.map(Into::into)));
    agent.require_model = default.is_some();
    agent.catalog_command = Some("/bin/sh".into());
    agent.catalog_args = ["-c", probe, "fixture", directory].map(String::from).into();
    agent.catalog_home = Some(home.path().into());
    let stub = Stub::start().await;
    let other = Stub::start().await;
    let mut summary = proxy(&other, false);
    summary.name = "summary".into();
    summary.claude = false;
    let proxies = vec![summary, proxy(&stub, false)];
    let supervisor = Supervisor::new();
    let config = AcpDriverConfig::new()
        .agent(agent)
        .supervisor(supervisor.clone());
    let kernel = Box::pin(Kernel::open_with(
        Paths::new(home.path()),
        DaemonConfig::default(),
        DriverRegistry::new().with(Arc::new(AcpDriver::new(config))),
        supervisor,
        RoutingConfig {
            account_proxies: proxies,
            ..RoutingConfig::default()
        },
    ))
    .await
    .unwrap();
    let mut events = kernel
        .bus()
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .unwrap();
    let ctx = RequestCtx::internal();
    let endpoint = profile_id("cpa-claude");
    let list = async || {
        let ResponseBody::Harnesses(mut list) = kernel
            .handle(&ctx, RequestBody::ListHarnesses)
            .await
            .unwrap()
        else {
            panic!("wrong list response");
        };
        let agent = list.remove(0).agents.remove(0);
        assert_eq!(
            agent.select_options,
            [],
            "proxy-only agent offered native choices"
        );
        let Some(catalog) = agent.routed_catalogs else {
            assert!(default.is_none());
            return Vec::new();
        };
        assert_eq!(catalog.default_endpoint, default.map(profile_id));
        let mut routes = catalog.routes.into_iter();
        let Some(route) = routes.next() else {
            return Vec::new();
        };
        assert_eq!(route.endpoint, endpoint);
        assert!(routes.next().is_none(), "unexpected or duplicate route");
        route.select_options
    };
    for _ in 0..2 {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), list())
                .await
                .expect("list blocked on probe"),
            []
        );
    }
    assert_eq!(rustix::io::write(&gate, b"go\n").unwrap(), 3);
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(Delivery::Event(entry)) = events.next().await {
            if matches!(*entry.body, EventBody::CatalogChanged(Catalog::Harnesses)) {
                return;
            }
        }
        panic!("subscription closed");
    })
    .await
    .expect("missing cold catalog invalidation");
    let options = list().await;
    assert_eq!(options.len(), 1, "missing cold static offer");
    assert_eq!(options[0].values[0].id, "safe");
    assert_eq!(stub.seen().len(), 0, "discovery contacted the proxy");
    other.reply_body(200, r#"{"data":[{"id":"unrelated"}]}"#, false);
    stub.reply_body(200, r#"{"data":[{"id":"quick"},{"id":"deep"}]}"#, false);
    assert_eq!(
        kernel
            .deps
            .endpoints
            .test_account_proxy()
            .await
            .unwrap()
            .check
            .models[0]
            .id,
        "unrelated"
    );
    let options = list().await;
    assert_eq!(other.seen().len(), 1);
    assert_eq!(stub.seen().len(), 1);
    assert_eq!(options.len(), 2, "missing cold route models");
    assert_eq!(options[0].default_value.as_deref(), Some("quick"));
    assert_eq!(options[0].values[1].id, "deep");
    assert_eq!(
        std::fs::read_to_string(cwd.path().join("probes")).unwrap(),
        "probe\n"
    );
    assert!(!cwd.path().join("opened").exists());
    let explicit = default.is_none().then_some(endpoint);
    let create = async |value: &str| {
        let mut request = create_req(cwd.path());
        request.harness = proxy_test_agent("custom");
        request.endpoint = explicit;
        request.select = Some(Box::new(HarnessSelection::Acp(SelectChoice {
            id: "review".into(),
            value: value.into(),
        })));
        kernel
            .handle(&ctx, RequestBody::CreateSession(request))
            .await
    };
    let ResponseBody::Session(row) = create("deep").await.expect("cold choice rejected") else {
        panic!("wrong create response");
    };
    assert_eq!(row.endpoint, Some(endpoint));
    eventually("live ACP offers", async || {
        list()
            .await
            .iter()
            .any(|option| option.values.iter().any(|value| value.id == "live"))
    })
    .await;
    let sent: serde_json::Value =
        serde_json::from_slice(&std::fs::read(cwd.path().join("selected")).unwrap()).unwrap();
    assert_eq!(sent["params"]["configId"], "review");
    assert_eq!(sent["params"]["value"], "deep");
    assert_eq!(
        list().await.len(),
        1,
        "live offers did not replace templates"
    );
    assert!(create("quick").await.is_err(), "accepted stale cold choice");
    let mut request = create_req(cwd.path());
    request.harness = proxy_test_agent("custom");
    request.endpoint = explicit;
    kernel.sessions.create(&ctx, request).await.unwrap();
    eventually("empty observation suppresses templates", async || {
        list().await.is_empty()
    })
    .await;
    assert!(create("deep").await.is_err(), "accepted a withdrawn choice");
    kernel.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn endpoint_changes_discard_learned_and_late_selects() {
    use fleet_harness_acp::{AcpDriver, AcpDriverConfig, EndpointEnvMapping};

    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let script = r#"
        select='{"id":"compaction_model","name":"Compaction","category":"model","type":"select","currentValue":"fast","options":[{"value":"fast","name":"Fast"}]}'
        respond() { printf '{"jsonrpc":"2.0","id":%s,"result":%s}\n' "$1" "$2"; }
        while IFS= read -r line; do
            id=$(printf '%s\n' "$line" | /usr/bin/sed -En 's/.*"id":[ ]*([0-9]+|"[^"]+").*/\1/p')
            case "$line" in
                *'"initialize"'*) respond "$id" '{"protocolVersion":1}' ;;
                *'"session/new"'*)
                    if [ -f "$1/block" ]; then
                        : > "$1/entered"
                        tries=0
                        while [ ! -f "$1/release" ] && [ "$tries" -lt 500 ]; do /bin/sleep 0.02; tries=$((tries + 1)); done
                    fi
                    respond "$id" '{"sessionId":"fixture-'"$$"'","configOptions":['"$select"'],"modes":{"currentModeId":"default","availableModes":[{"id":"default","name":"Default"},{"id":"bypassPermissions","name":"Full access"}]}}' ;;
                *'"session/set_mode"'*) printf '{"jsonrpc":"2.0","id":%s,"error":{"code":-32603,"message":"%s"}}\n' "$id" "$ANTHROPIC_BASE_URL" ;;
            esac
        done
    "#;
    let agent = AcpAgentConfig::new("scripted", "/bin/sh")
        .args(["-c", script, "fixture", cwd.path().to_str().unwrap()])
        .permission_modes(vec![PermissionMode::Ask, PermissionMode::FullAccess])
        .endpoint_mapping(EndpointEnvMapping::Claude);
    let driver = Arc::new(AcpDriver::new(AcpDriverConfig::new().agent(agent)));
    let kernel = fleet_daemon::test_support::open(
        Paths::new(home.path()),
        DaemonConfig::default(),
        DriverRegistry::new().with(driver.clone()),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let mut profile = profile(
        "ruta",
        "http://127.0.0.1:9/route-marker",
        EndpointVia::Direct,
    );
    let id = profile.id;
    kernel.deps.endpoints.put(profile.clone()).await.unwrap();
    let open = async || {
        let mut request = create_req(cwd.path());
        request.harness.kind = HarnessKind::Acp;
        request.harness.agent = Some("scripted".into());
        request.permission_mode = Some(PermissionMode::FullAccess);
        request.endpoint = Some(id);
        let session = kernel
            .sessions
            .create(&RequestCtx::internal(), request)
            .await
            .unwrap();
        eventually("scripted ACP idle", async || {
            matches!(
                kernel.sessions.get(session.id).await.unwrap().state,
                SessionState::Idle
            )
        })
        .await;
    };
    let selects = || driver.select_options_for_route(Some("scripted"), Some(id));
    let bus = kernel.bus();
    let subscribe = |after| bus.subscribe(SubscriptionFilter::default(), after).unwrap();
    let mut live = subscribe(None);
    open().await;
    let code = "permission_mode_unmapped";
    let message = notice(&mut live, code).await;
    assert!(
        !message.contains("route-marker"),
        "unexpected mode RPC text"
    );
    assert!(message.contains("session/set_mode") && message.contains("-32603"));
    let mut replay = subscribe(Some(live.head()));
    assert_eq!(notice(&mut replay, code).await, message);
    assert_eq!(selects()[0].values[0].id, "fast");
    std::fs::write(cwd.path().join("block"), "").unwrap();
    let edit = async {
        eventually("old profile open", async || {
            cwd.path().join("entered").is_file()
        })
        .await;
        profile.base_url = "http://127.0.0.1:9/new".into();
        kernel.deps.endpoints.put(profile).await.unwrap();
        let empty = selects().is_empty();
        std::fs::write(cwd.path().join("release"), "").unwrap();
        empty
    };
    let ((), cleared) = tokio::join!(open(), edit);
    assert!(cleared, "editing the profile must discard learned selects");
    assert!(
        selects().is_empty(),
        "a late old open must not publish selects"
    );
    open().await;
    assert_eq!(selects()[0].values[0].id, "fast");
    kernel.deps.endpoints.remove(id).await.unwrap();
    assert!(
        selects().is_empty(),
        "removing the profile must discard learned selects"
    );
    assert_eq!(driver.catalog_routes("scripted"), None);
}

async fn eventually(what: &str, mut check: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for {what}");
}

const LIMIT_TEST_NOW: i64 = 1_700_000_000;
const LIMIT_TURN_PATH: &str = "/v1/messages";

async fn limit_test_rig() -> (Rig, Stub) {
    let stub = Stub::start().await;
    let clock = ManualClock::new(fleet_core::Timestamp(LIMIT_TEST_NOW * 1000));
    let recorder = Recorder::default();
    let opened = Arc::clone(&recorder.opened);
    let home = TempDir::new().unwrap();
    let kernel = Kernel::open_with_routing_and_clock(
        Paths::new(home.path()),
        DaemonConfig::default(),
        DriverRegistry::new().with(Arc::new(recorder)),
        Supervisor::new(),
        RoutingConfig {
            account_proxies: vec![proxy(&stub, true)],
            ..RoutingConfig::default()
        },
        clock,
    )
    .await
    .expect("kernel opens");
    kernel.deps.usage_resume.set(Some(true)).await.unwrap();
    let rig = Rig {
        kernel,
        opened,
        home,
        cwd: TempDir::new().unwrap(),
    };
    (rig, stub)
}

async fn limit_test_session(rig: &Rig) -> (Session, ResolvedEndpoint) {
    let session = rig
        .create(|request| {
            request.harness.agent = Some("fake:steer=1".into());
            request.endpoint = Some(fleet_daemon::endpoints::config_profile_id("cpa-claude"));
        })
        .await
        .unwrap();
    let endpoint = rig.last_open().endpoint.expect("account proxy route");
    (session, endpoint)
}

async fn start_limit_turn(rig: &Rig, session: SessionId) -> fleet_core::TurnId {
    let ResponseBody::TurnStarted { turn } = rig
        .call(RequestBody::SendTurn {
            if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
            session,
            input: fleet_core::event::TurnInput::text("!wait\n!limit 100\n!fail bare 429"),
            options: fleet_protocol::request::SendOptions::default(),
            source_label: None,
        })
        .await
        .unwrap()
    else {
        panic!("no started usage-limit turn");
    };
    turn
}

async fn finish_limit_turn(
    rig: &Rig,
    session: SessionId,
    turn: fleet_core::TurnId,
) -> fleet_core::scheduled::ScheduledSend {
    rig.call(RequestBody::Steer {
        session,
        input: fleet_core::event::TurnInput::text("continue"),
        source_label: None,
    })
    .await
    .unwrap();
    crate::wait::turn_ended(&rig.kernel, session, turn).await;
    crate::wait::wait_for("pending usage-limit retry", || async {
        rig.kernel
            .scheduled
            .list(
                Some(session),
                Vec::new(),
                fleet_protocol::PageRequest::default(),
            )
            .await
            .unwrap()
            .items
            .into_iter()
            .find(|send| {
                matches!(
                    &send.created_by,
                    fleet_core::scheduled::ScheduledBy::UsageLimit { .. }
                )
            })
    })
    .await
}

async fn respond_with_headers(
    stub: &Stub,
    endpoint: &ResolvedEndpoint,
    status: u16,
    headers: &[(&str, &str)],
) {
    stub.reply_with_headers(status, "20261119120000-aa-limit", headers);
    assert_eq!(
        harness_post(endpoint, LIMIT_TURN_PATH, &[]).await.status,
        status
    );
}

/// Waits for a `Notice` event with `code` and returns its message.
async fn notice(sub: &mut Subscription, code: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let delivery = tokio::time::timeout(left, sub.next())
            .await
            .expect("timed out waiting for a notice")
            .expect("bus closed");
        if let Delivery::Event(e) = delivery
            && let fleet_protocol::event::EventBody::Session { event, .. } = &*e.body
            && let fleet_core::EventKind::Notice { notice } = &event.kind
            && notice.code == code
        {
            return notice.message.clone();
        }
    }
}

// ---- profiles: CRUD, validation, secrets -------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn endpoint_crud_validates_and_reflects_in_listings() {
    let rig = rig(RoutingConfig::default()).await;
    let mut p = profile("cpa", "http://127.0.0.1:8317", EndpointVia::Gateway);
    p.auth = EndpointAuth::Bearer {
        secret: SecretRef("env:CPA_KEY".into()),
    };
    let ResponseBody::Endpoint(saved) = rig
        .call(RequestBody::PutEndpoint { profile: p.clone() })
        .await
        .unwrap()
    else {
        panic!("expected Endpoint")
    };
    assert_eq!(saved.source, EndpointSource::Store);

    // Update by id (here: a new URL), listing shows one profile.
    let mut updated = p.clone();
    updated.base_url = "https://cpa.example.com".into();
    rig.call(RequestBody::PutEndpoint { profile: updated })
        .await
        .unwrap();
    let ResponseBody::Endpoints(list) = rig.call(RequestBody::ListEndpoints).await.unwrap() else {
        panic!("expected Endpoints")
    };
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].profile.base_url, "https://cpa.example.com");

    // Names are unique across ids.
    let clash = profile("cpa", "http://127.0.0.1:1", EndpointVia::Gateway);
    let err = rig
        .call(RequestBody::PutEndpoint { profile: clash })
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);

    // Validation: URL, secret reference syntax, plain-http off-box via the gateway.
    for (bad, why) in [
        (profile("a", "not a url", EndpointVia::Direct), "url"),
        (
            profile("b", "http://user:pw@host", EndpointVia::Direct),
            "creds in url",
        ),
        (
            profile("c", "http://gw.internal:80", EndpointVia::Gateway),
            "plain http off-box",
        ),
        (
            profile("e", "http://gw.internal:80", EndpointVia::Direct),
            "plain http off-box, direct",
        ),
        (
            profile("bad name", "https://h", EndpointVia::Direct),
            "name",
        ),
    ] {
        let err = rig
            .call(RequestBody::PutEndpoint { profile: bad })
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidRequest, "{why}");
    }
    let mut bad_secret = profile("d", "https://h", EndpointVia::Direct);
    bad_secret.auth = EndpointAuth::ApiKey {
        secret: SecretRef("vault:nope".into()),
    };
    assert_eq!(
        rig.call(RequestBody::PutEndpoint {
            profile: bad_secret
        })
        .await
        .unwrap_err()
        .code,
        ErrorCode::InvalidRequest
    );

    rig.call(RequestBody::RemoveEndpoint { id: p.id })
        .await
        .unwrap();
    let ResponseBody::Endpoints(list) = rig.call(RequestBody::ListEndpoints).await.unwrap() else {
        panic!()
    };
    assert_eq!(list.len(), 0);
    assert_eq!(
        rig.call(RequestBody::RemoveEndpoint { id: p.id })
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stored_profile_that_fails_validation_is_refused_before_its_secret_is_read() {
    let rig = rig(RoutingConfig::default()).await;
    // A `direct` row with plain http to another machine and a bearer,
    // written straight into the store (as an older build could have).
    let mut stored = profile("old-direct", "http://gw.internal:80", EndpointVia::Direct);
    // Never set: had the secret been read first, the error would name it.
    stored.auth = EndpointAuth::Bearer {
        secret: SecretRef("env:FLEET_TEST_STORED_DIRECT_NEVER_SET".into()),
    };
    let id = stored.id;
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertEndpointProfile(stored))
        .await
        .unwrap();
    let refused = |err: ServiceError, what: &str| {
        assert_eq!(err.code, ErrorCode::InvalidRequest, "{what}");
        assert!(
            err.message.contains("old-direct") && err.message.contains("plain-http"),
            "{what}: {}",
            err.message
        );
        assert!(
            !err.message.contains("environment variable"),
            "{what}: the secret was read: {}",
            err.message
        );
    };
    let harness = HarnessRef::new(HarnessKind::Fake);
    refused(
        rig.kernel
            .deps
            .endpoints
            .prepare(id, &harness, None, None)
            .await
            .unwrap_err(),
        "prepare",
    );
    refused(
        rig.create(|req| req.endpoint = Some(id)).await.unwrap_err(),
        "session create",
    );
    refused(
        rig.kernel.deps.endpoints.test(id).await.unwrap_err(),
        "endpoint test",
    );
    assert!(
        rig.opened.lock().is_empty(),
        "no harness got the credential"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn config_profiles_are_read_only_and_win_name_clashes() {
    let routing = RoutingConfig {
        endpoints: vec![config_profile(
            "managed",
            "https://llm.example.com",
            EndpointAuth::None,
            EndpointVia::Gateway,
        )],
        ..RoutingConfig::default()
    };
    let rig = rig(routing).await;
    let ResponseBody::Endpoints(list) = rig.call(RequestBody::ListEndpoints).await.unwrap() else {
        panic!()
    };
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].source, EndpointSource::Config);
    let id = list[0].profile.id;
    assert_eq!(id, fleet_daemon::endpoints::config_profile_id("managed"));

    assert_eq!(
        rig.call(RequestBody::RemoveEndpoint { id })
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    let same_name = profile("managed", "https://other.example.com", EndpointVia::Direct);
    assert_eq!(
        rig.call(RequestBody::PutEndpoint { profile: same_name })
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    let mut same_id = profile("renamed", "https://other.example.com", EndpointVia::Direct);
    same_id.id = id;
    assert_eq!(
        rig.call(RequestBody::PutEndpoint { profile: same_id })
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_routing_config_stops_the_daemon_with_a_pointed_error() {
    let home = TempDir::new().unwrap();
    let open = |routing: RoutingConfig| {
        let path = home.path().to_owned();
        async move {
            Kernel::open_with(
                Paths::new(path),
                DaemonConfig::default(),
                DriverRegistry::new(),
                Supervisor::new(),
                routing,
            )
            .await
            .map(|_| ())
        }
    };
    let dup = RoutingConfig {
        endpoints: vec![
            config_profile("x", "https://h", EndpointAuth::None, EndpointVia::Direct),
            config_profile("x", "https://h", EndpointAuth::None, EndpointVia::Direct),
        ],
        ..RoutingConfig::default()
    };
    assert!(open(dup).await.unwrap_err().message.contains("used twice"));
    let unknown_default = RoutingConfig {
        claude_account_proxy: Some("nope".into()),
        ..RoutingConfig::default()
    };
    assert!(
        open(unknown_default)
            .await
            .unwrap_err()
            .message
            .contains("nope")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn direct_profile_hands_the_harness_the_real_url_and_a_file_secret() {
    let stub = Stub::start().await;
    let rig = rig(RoutingConfig::default()).await;
    let secret = key_file(rig.home.path(), "file-secret-value");
    let mut p = profile("direct", &stub.url(), EndpointVia::Direct);
    p.auth = EndpointAuth::Bearer { secret };
    rig.call(RequestBody::PutEndpoint { profile: p.clone() })
        .await
        .unwrap();

    let session = rig.create(|r| r.endpoint = Some(p.id)).await.unwrap();
    assert_eq!(
        session.endpoint,
        Some(p.id),
        "the chosen profile is recorded"
    );
    let ep = rig.last_open().endpoint.expect("routed");
    assert_eq!(ep.base_url, stub.url(), "direct: the real base URL");
    let env = claude_env(&ep);
    assert!(env.contains(&(
        "ANTHROPIC_AUTH_TOKEN".into(),
        Some("file-secret-value".into())
    )));
    assert!(env.contains(&("ANTHROPIC_API_KEY".into(), Some(String::new()))));
    assert_eq!(
        rig.kernel.sessions.stats().routes_active,
        0,
        "no gateway route"
    );

    // The secret never appears in what the API returns.
    let listing = format!("{:?}", rig.call(RequestBody::ListEndpoints).await.unwrap());
    assert!(!listing.contains("file-secret-value"));
    let session_json =
        serde_json::to_string(&rig.kernel.sessions.get(session.id).await.unwrap()).unwrap();
    assert!(!session_json.contains("file-secret-value"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unreadable_secrets_fail_the_create_naming_the_source_only() {
    let rig = rig(RoutingConfig::default()).await;
    // Group-readable key file: refused.
    let path = rig.home.path().join("loose.key");
    std::fs::write(&path, "loose-secret-value\n").unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    let mut p = profile("loose", "https://h.example.com", EndpointVia::Direct);
    p.auth = EndpointAuth::Bearer {
        secret: SecretRef(format!("file:{}", path.display()).into()),
    };
    rig.call(RequestBody::PutEndpoint { profile: p.clone() })
        .await
        .unwrap();
    let err = rig.create(|r| r.endpoint = Some(p.id)).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    assert!(err.message.contains("chmod 600"), "{}", err.message);
    assert!(!err.message.contains("loose-secret-value"));

    // Unset variable.
    let mut q = profile("unset", "https://h.example.com", EndpointVia::Gateway);
    q.auth = EndpointAuth::Bearer {
        secret: SecretRef("env:FLEET_TEST_DEFINITELY_UNSET_VARIABLE".into()),
    };
    rig.call(RequestBody::PutEndpoint { profile: q.clone() })
        .await
        .unwrap();
    let err = rig.create(|r| r.endpoint = Some(q.id)).await.unwrap_err();
    // The kind and the reason, never which variable.
    assert!(
        err.message.contains("environment variable is not set")
            && !err.message.contains("FLEET_TEST_DEFINITELY_UNSET_VARIABLE"),
        "{}",
        err.message
    );
    // Nothing half-created.
    assert_eq!(rig.kernel.sessions.counters().total, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_profile_must_suit_the_harness() {
    let rig = rig(RoutingConfig::default()).await;
    let mut p = profile("openai", "https://api.openai.com/v1", EndpointVia::Direct);
    p.api = EndpointApi::OpenAiResponses;
    rig.call(RequestBody::PutEndpoint { profile: p.clone() })
        .await
        .unwrap();
    // The fake harness takes anything; Claude would be refused.
    rig.create(|r| r.endpoint = Some(p.id)).await.unwrap();
    let err = rig
        .create(|r| {
            r.harness = HarnessRef::new(HarnessKind::Claude);
            r.endpoint = Some(p.id);
        })
        .await
        .unwrap_err();
    assert!(
        err.message.contains("cannot use") || err.code == ErrorCode::Unsupported,
        "{err:?}"
    );
}

// ---- gateway routing: the account-proxy path ---------------------------------------

/// Everything the account-proxy path promises, in one flow: default routing,
/// the credential and affinity the stub sees, held-back harness headers,
/// attribution, an account switch, route stats, and revocation on stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn account_proxy_session_is_routed_attributed_and_revoked() {
    let stub = Stub::start().await;
    let close_gate = Arc::new(CloseGate::default());
    let home_probe = TempDir::new().unwrap();
    let rig = {
        // The client key comes from a 0600 file so rotation can be shown too.
        let key = key_file(home_probe.path(), CLIENT_KEY);
        let mut conn = proxy(&stub, true);
        conn.client_key = Some(key);
        rig_with_recorder(
            RoutingConfig {
                account_proxies: vec![conn],
                ..RoutingConfig::default()
            },
            Recorder {
                close_gate: Some(Arc::clone(&close_gate)),
                ..Recorder::default()
            },
        )
        .await
    };
    let mut sub = rig.subscribe();
    // The stub's connection yields `cpa-claude` / `cpa-codex` / `cpa-chat`.
    let ResponseBody::Endpoints(list) = rig.call(RequestBody::ListEndpoints).await.unwrap() else {
        panic!()
    };
    let names: Vec<_> = list.iter().map(|e| e.profile.name.as_str()).collect();
    assert_eq!(names, ["cpa-claude", "cpa-codex", "cpa-chat"]);
    let claude_profile = list[0].profile.id;

    let session = rig
        .create(|r| r.endpoint = Some(claude_profile))
        .await
        .unwrap();
    let opened = rig.last_open();
    let ep = opened.endpoint.expect("routed through the gateway");
    assert!(
        ep.base_url.starts_with("http://127.0.0.1:") && ep.base_url.contains("/r/"),
        "the harness sees a loopback route, not the proxy: {}",
        ep.base_url
    );
    assert!(!ep.base_url.contains(&stub.url()));
    // Claude's environment points at the route and carries the route token only.
    let env = claude_env(&ep);
    let get = |k: &str| {
        env.iter()
            .find(|(n, _)| n == k)
            .and_then(|(_, v)| v.clone())
    };
    assert_eq!(
        get("ANTHROPIC_BASE_URL").as_deref(),
        Some(ep.base_url.as_str())
    );
    let token = get("ANTHROPIC_AUTH_TOKEN").unwrap();
    assert_ne!(token, CLIENT_KEY);
    assert_eq!(get("ANTHROPIC_API_KEY").as_deref(), Some(""));
    assert!(env.contains(&("CLAUDE_CODE_USE_BEDROCK".into(), None)));
    assert!(env.contains(&("CLAUDE_CODE_USE_VERTEX".into(), None)));
    assert_eq!(rig.kernel.sessions.stats().routes_active, 1);

    // Turn 1: the original proxy account.
    stub.reply(200, "20260101120000-9174096c11223344-req1");
    let r = harness_post(
        &ep,
        "/v1/messages?beta=true",
        &[
            ("anthropic-version", "2023-06-01"),
            ("x-claude-code-session-id", "harness-own-session"),
            ("session-id", "codex-own"),
            ("x-app", "cli"),
        ],
    )
    .await;
    assert_eq!(r.status, 200);
    let seen = stub.seen();
    let s = &seen[0];
    assert!(
        s.request_line.starts_with("POST /v1/messages?beta=true"),
        "{}",
        s.request_line
    );
    // The client key replaced the route token.
    assert_eq!(
        s.header("authorization"),
        Some(format!("Bearer {CLIENT_KEY}").as_str())
    );
    // Affinity: a hash of the session id, never fleet's id; no parent.
    let sid = s.header("x-session-id").expect("affinity header");
    assert!(
        sid.starts_with("fleet-") && !sid.contains(&session.id.to_string()),
        "{sid}"
    );
    assert_eq!(s.header("x-parent-session-id"), None);
    // The harness's own session headers and other extras stay behind.
    for held in ["x-claude-code-session-id", "session-id", "x-app"] {
        assert_eq!(s.header(held), None, "{held} must be held back");
    }
    assert_eq!(s.header("anthropic-version"), Some("2023-06-01"));

    // A token-count style request answered by another account does not move the chat.
    stub.reply(200, "20260101120001-1ffb267955667788-req2");
    harness_post(&ep, "/v1/messages/count_tokens", &[]).await;
    // Turn 2 is served by the second account: a switch.
    stub.reply(200, "20260101120002-1ffb267955667788-req3");
    harness_post(&ep, "/v1/messages?beta=true", &[]).await;
    let transition = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(Delivery::Event(e)) = sub.next().await
                && let fleet_protocol::EventBody::Session { event, .. } = &*e.body
                && let fleet_core::EventKind::ItemUpserted { item } = &event.kind
                && serde_json::to_value(item).unwrap()["body"]["type"] == "account_transition"
            {
                let body = serde_json::to_value(&item.body).unwrap();
                assert_eq!(body["at"], event.at.as_millis());
                assert_eq!(body["from"], "9174096c11223344");
                assert_eq!(body["to"], "1ffb267955667788");
                assert_eq!(body["connection"], "cpa");
                break item.clone();
            }
        }
    })
    .await
    .expect("account switch must be durable history, not a banner");
    let page = rig
        .kernel
        .sessions
        .transcript(session.id, fleet_protocol::PageRequest::first(100))
        .await
        .unwrap();
    // Content only: the page carries the stored creation time, the live
    // event does not.
    assert!(
        page.items.iter().any(|item| fleet_core::event::Item {
            created_at: None,
            ..item.clone()
        } == transition),
        "committed before publication"
    );

    // Stats: requests, attribution, accounts, version.
    let ResponseBody::SessionRoute(Some(route)) = rig
        .call(RequestBody::GetSessionRoute { id: session.id })
        .await
        .unwrap()
    else {
        panic!("expected a live route")
    };
    assert_eq!(route.requests, 3);
    assert_eq!(route.success, 3);
    assert_eq!(route.connection.as_deref(), Some("cpa"));
    assert_eq!(route.cpa_version.as_deref(), Some("8.0.27"));
    let accounts: Vec<_> = route
        .accounts
        .iter()
        .map(|a| (a.auth_index.as_str(), a.responses, a.current))
        .collect();
    assert_eq!(
        accounts,
        [
            ("1ffb267955667788", 2, true),
            ("9174096c11223344", 1, false)
        ]
    );
    let trace = route
        .attribution
        .iter()
        .find(|a| a.header == "x-cpa-trace-id")
        .unwrap();
    assert_eq!(
        trace.last_value.as_deref(),
        Some("20260101120002-1ffb267955667788-req3")
    );
    assert_eq!(rig.kernel.sessions.stats().route_requests, 3);

    // Round-robin model calls in one long turn share a bounded durable row.
    let turn = rig
        .kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            session.id,
            fleet_core::event::TurnInput::text("!wait"),
        )
        .await
        .unwrap();
    eventually("the test turn to run", async || {
        rig.kernel
            .sessions
            .get(session.id)
            .await
            .unwrap()
            .state
            .is_busy()
    })
    .await;
    for n in 0..32 {
        let account = if n % 2 == 0 {
            "aabbccdd99887766"
        } else {
            "1ffb267955667788"
        };
        stub.reply(200, &format!("20260101120004-{account}-loop{n}"));
        assert_eq!(harness_post(&ep, "/v1/messages", &[]).await.status, 200);
        // This exact-count check must not exercise the deliberate overload
        // policy. A history read drains accepted moves; small batches leave
        // capacity even while the first move waits for its durable commit.
        if n % 8 == 7 {
            rig.kernel
                .sessions
                .transcript(session.id, fleet_protocol::PageRequest::first(100))
                .await
                .unwrap();
        }
    }
    // GetTranscript flushes accepted observations while the turn is active.
    let summary_page = rig
        .kernel
        .sessions
        .transcript(session.id, fleet_protocol::PageRequest::first(100))
        .await
        .unwrap();
    let summaries: Vec<_> = summary_page
        .items
        .iter()
        .filter(|item| {
            item.turn == Some(turn)
                && matches!(item.body, fleet_core::event::ItemBody::AccountTransition(_))
        })
        .collect();
    assert_eq!(
        summaries.len(),
        1,
        "round-robin calls keep one item per turn"
    );
    let summary = (*summaries[0]).clone();
    let fleet_core::event::ItemBody::AccountTransition(change) = &summary.body else {
        panic!()
    };
    let ResponseBody::SessionRoute(Some(observed_route)) = rig
        .call(RequestBody::GetSessionRoute { id: session.id })
        .await
        .unwrap()
    else {
        panic!("expected a live route")
    };
    assert_eq!(observed_route.observation_drops, 0);
    assert_eq!(change.count, 32);
    assert_eq!(change.from, "1ffb267955667788");
    assert_eq!(change.to, "1ffb267955667788");
    assert!(change.first_at.is_some_and(|first| first <= change.at));

    assert!(
        rig.kernel
            .sessions
            .get(session.id)
            .await
            .unwrap()
            .state
            .is_busy()
    );
    rig.kernel.sessions.interrupt(session.id).await.unwrap();
    eventually("the test turn to end", async || {
        rig.kernel.sessions.get(session.id).await.unwrap().state
            == fleet_core::model::SessionState::Idle
    })
    .await;
    // The route (and only the route) ends with the session.
    let stopping = tokio::spawn({
        let kernel = Arc::clone(&rig.kernel);
        async move { kernel.sessions.stop(session.id).await }
    });
    tokio::time::timeout(Duration::from_secs(5), close_gate.entered.notified())
        .await
        .expect("harness close started");
    // Accepted during close, then Exited wins before close() can return.
    stub.reply(200, "20260101120003-aabbccdd99887766-req4");
    assert_eq!(harness_post(&ep, "/v1/messages", &[]).await.status, 200);
    // Saturate the actor's observation queue while close owns drive(). The
    // gateway must return each upstream response within a bounded deadline.
    tokio::time::timeout(Duration::from_secs(5), async {
        for n in 0..32 {
            let account = if n % 2 == 0 {
                "ddeeff0011223344"
            } else {
                "aabbccdd99887766"
            };
            stub.reply(200, &format!("20260101120005-{account}-close{n}"));
            assert_eq!(harness_post(&ep, "/v1/messages", &[]).await.status, 200);
        }
    })
    .await
    .expect("account observations must not block gateway responses");
    let ResponseBody::SessionRoute(Some(route)) = rig
        .call(RequestBody::GetSessionRoute { id: session.id })
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(route.observation_drops > 0, "overload is counted");
    close_gate.exit.notify_one();
    eventually("the actor to consume Exited during close", async || {
        rig.kernel.sessions.get(session.id).await.unwrap().state
            == fleet_core::model::SessionState::Stopped
    })
    .await;
    close_gate.returned.notify_one();
    stopping.await.unwrap().unwrap();
    let after_close = rig
        .kernel
        .sessions
        .transcript(session.id, fleet_protocol::PageRequest::first(100))
        .await
        .unwrap();
    let closing_transition = after_close
        .items
        .iter()
        .find(|item| {
            matches!(&item.body, fleet_core::event::ItemBody::AccountTransition(change)
            if change.from == "1ffb267955667788" && change.to == "aabbccdd99887766")
        })
        .expect("account move accepted during close must survive actor teardown")
        .clone();
    eventually("the route to be revoked", async || {
        harness_post(&ep, "/v1/messages", &[]).await.status == 404
    })
    .await;
    assert_eq!(rig.kernel.sessions.stats().routes_active, 0);
    let ResponseBody::SessionRoute(none) = rig
        .call(RequestBody::GetSessionRoute { id: session.id })
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(none.is_none());
    assert_eq!(stub.seen().len(), 68, "a revoked route forwards nothing");
    let latest_account = after_close
        .items
        .iter()
        .rev()
        .find_map(|item| match &item.body {
            fleet_core::event::ItemBody::AccountTransition(c) => Some(c.to.clone()),
            _ => None,
        })
        .unwrap();
    // Exercise the one-time legacy-history backfill as well as normal index writes.
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::DeleteKv(format!(
            "session-account/{}",
            session.id
        )))
        .await
        .unwrap();
    rig.kernel.shutdown().await;
    let recorder = Recorder::default();
    let reopened_endpoints = Arc::clone(&recorder.opened);
    let reopened = Kernel::open_with(
        Paths::new(rig.home.path()),
        DaemonConfig::default(),
        DriverRegistry::new().with(Arc::new(recorder)),
        Supervisor::new(),
        RoutingConfig {
            account_proxies: vec![proxy(&stub, true)],
            ..RoutingConfig::default()
        },
    )
    .await
    .unwrap();
    let replay = reopened
        .sessions
        .transcript(session.id, fleet_protocol::PageRequest::first(100))
        .await
        .unwrap();
    assert!(
        replay.items.iter().any(|item| fleet_core::event::Item {
            created_at: None,
            ..item.clone()
        } == transition),
        "original timestamp, ids and order survive restart"
    );
    assert!(replay.items.contains(&closing_transition));
    assert!(replay.items.contains(&summary));
    reopened
        .sessions
        .resume(
            &RequestCtx::internal(),
            session.id,
            fleet_protocol::request::StopScope::Session,
        )
        .await
        .unwrap();
    let endpoint = reopened_endpoints
        .lock()
        .last()
        .unwrap()
        .endpoint
        .clone()
        .unwrap();
    stub.reply(200, "20260101120006-ff00112233445566-resumed");
    assert_eq!(
        harness_post(&endpoint, "/v1/messages", &[]).await.status,
        200
    );
    eventually("restart move to be recorded", async || {
        reopened.sessions.transcript(session.id, fleet_protocol::PageRequest::first(100)).await.unwrap().items.iter().any(|item|
            matches!(&item.body, fleet_core::event::ItemBody::AccountTransition(c) if c.from == latest_account && c.to == "ff00112233445566")
        )
    }).await;
    reopened.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gemini_cooldown_survives_model_listing_until_a_generation_succeeds() {
    let stub = Stub::start().await;
    let now = 1_700_000_000;
    let home = TempDir::new().unwrap();
    let kernel = Kernel::open_with_routing_and_clock(
        Paths::new(home.path()),
        DaemonConfig::default(),
        DriverRegistry::new(),
        Supervisor::new(),
        RoutingConfig {
            account_proxies: vec![proxy(&stub, true)],
            antigravity_account_proxy: Some("cpa".into()),
            ..RoutingConfig::default()
        },
        ManualClock::new(fleet_core::Timestamp(now * 1000)),
    )
    .await
    .unwrap();
    let endpoints = &kernel.deps.endpoints;
    let mut harness = fleet_core::model::HarnessRef::new(HarnessKind::Acp);
    assert_eq!(endpoints.default_for(&harness).await.unwrap(), None);
    harness.agent = Some("antigravity".into());
    let id = fleet_daemon::endpoints::config_profile_id("cpa-gemini");
    assert_eq!(endpoints.default_for(&harness).await.unwrap(), Some(id));
    let probe = endpoints.test(id).await.unwrap();
    assert!(probe.ok);
    assert_eq!(probe.path, "/v1beta/models");
    let prepared = endpoints.prepare(id, &harness, None, None).await.unwrap();
    let session = SessionId::new();
    let active = endpoints.activate(prepared, session, None).await.unwrap();
    let endpoint = &active.endpoint;
    let started = std::time::Instant::now();
    assert_eq!(
        harness_post(
            endpoint,
            "/v1beta/models/synthetic-model:generateContent?key=synthetic",
            &[]
        )
        .await
        .status,
        403
    );
    assert_eq!(
        stub.seen().len(),
        1,
        "a query credential must not reach the upstream"
    );
    stub.replies.lock().push_back(Canned {
        headers: vec![("retry-after".into(), "3600".into())],
        body: r#"{"error":{"code":"model_cooldown","reset_time":"2m","reset_seconds":120}}"#.into(),
        chunked: true,
        ..Canned::new(429, "20261119120000-aa-cooldown")
    });
    let turn = "/v1beta/models/synthetic-model:streamGenerateContent?alt=sse";
    assert_eq!(harness_post(endpoint, turn, &[]).await.status, 429);
    let reset = |model| {
        endpoints
            .usage_limit_evidence(session, Some(started), Some(now + 7200), None, model)
            .0
            .unwrap()
    };
    let cooldown = reset(Some("synthetic-model"));
    assert_eq!(cooldown, now + 120);
    assert_eq!(
        harness_request(endpoint, "GET", "/v1beta/models", &[])
            .await
            .status,
        200
    );
    assert_eq!(reset(None), cooldown);
    stub.replies.lock().push_back(Canned {
        body: r#"{"error":{"code":"model_cooldown","reset_seconds":240}}"#.into(),
        ..Canned::new(429, "20261119120000-aa-cooldown")
    });
    assert_eq!(
        harness_post(endpoint, "/v1beta/models/title-model:generateContent", &[])
            .await
            .status,
        429
    );
    assert_eq!(reset(Some("title-model")), now + 240);
    assert_eq!(reset(Some("synthetic-model")), cooldown);
    assert_eq!(
        harness_post(endpoint, "/v1beta/models/title-model:generateContent", &[])
            .await
            .status,
        200
    );
    assert_eq!(reset(Some("title-model")), now + 7200);
    assert_eq!(
        reset(None),
        cooldown,
        "another model cannot clear the cooldown"
    );
    assert_eq!(
        harness_post(
            endpoint,
            "/v1beta/models/synthetic-model:generateContent",
            &[]
        )
        .await
        .status,
        200
    );
    assert_eq!(reset(None), now + 7200);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_routed_limit_429_sets_stop_and_continuation() {
    for (selector, path, body, delay) in [
        (
            "gemini-3.1-pro",
            "/v1beta/models/gemini-3.1-pro:streamGenerateContent",
            r#"{"error":{"code":"model_cooldown","reset_seconds":3600}}"#,
            3600,
        ),
        (
            "models/gemini-4-hydrogen",
            "/v1beta/models/gemini-4-hydrogen:streamGenerateContent",
            "{}",
            7200,
        ),
    ] {
        let (rig, stub) = agy_routed_limit_rig().await;
        let (parent, _) = agy_routed_limit_session(&rig).await;
        let session = SessionId::from_uuid(uuid::Uuid::from_u128(0x1234));
        let mut request = agy_routed_limit_request(rig.cwd.path());
        request.model = Some(selector.into());
        let child = rig
            .kernel
            .sessions
            .create_child_with(
                &RequestCtx::internal(),
                parent,
                request,
                ChildSpec {
                    id: Some(session),
                    ..ChildSpec::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(child.id, session);
        let route = rig.last_open().endpoint.unwrap();
        let turn = start_held_turn(&rig, session, "!wait").await;
        assert_eq!(harness_post(&route, path, &[]).await.status, 200);
        stub.replies.lock().push_back(Canned {
            headers: vec![("retry-after".into(), "7200".into())],
            body: body.into(),
            ..Canned::new(429, "20261119120000-aa-cooldown")
        });
        assert_eq!(harness_post(&route, path, &[]).await.status, 429);
        assert_eq!(
            harness_post(&route, AGY_SIDE_GENERATE, &[]).await.status,
            200
        );
        assert_eq!(
            harness_request(&route, "GET", "/v1beta/models", &[])
                .await
                .status,
            200
        );

        let row = finish_held_turn(&rig, session, turn).await;
        let stop = row.interrupted.expect("a gateway-only usage-limit stop");
        assert_eq!(stop.cause, InterruptionCause::UsageLimit);
        assert!(matches!(
            row.last_turn.unwrap().outcome,
            TurnOutcome::Failed { .. }
        ));
        let expected = Some(LIMIT_TEST_NOW + delay);
        let limit = stop.limit.unwrap();
        assert_eq!(limit.resets_at, expected);
        assert_eq!(limit.endpoint, row.endpoint);
        let resume = crate::wait::wait_for("gateway usage-limit continuation", || async {
            pending_usage_resume(&rig, session).await
        })
        .await;
        assert!(matches!(resume.created_by, ScheduledBy::UsageLimit {
            resets_at, stop_at: Some(at), attempt: 1, ..
        } if resets_at == expected && at == stop.at));
        let expected_stagger_ms = 610;
        let due_at_ms = (LIMIT_TEST_NOW + delay + 60) * 1000 + expected_stagger_ms;
        assert_eq!(resume.due_at.as_millis(), due_at_ms);
        rig.kernel.shutdown().await;
        assert_eq!(pending_usage_resume(&rig, session).await, Some(resume));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_without_a_named_window_uses_the_retry_ladder() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let turn = start_held_turn(&rig, session, "!wait").await;
    stub.reply_with_headers(429, "", &[("retry-after", "259200")]);
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 429);
    let row = finish_held_turn(&rig, session, turn).await;
    let resume = crate::wait::wait_for("first usage-limit retry", || async {
        pending_usage_resume(&rig, session).await
    })
    .await;
    let delay_ms = resume.due_at.as_millis() - LIMIT_TEST_NOW * 1000;
    assert!(
        (300_000..330_000).contains(&delay_ms),
        "first retry delay: {delay_ms} ms"
    );
    assert_eq!(row.interrupted.unwrap().limit.unwrap().resets_at, None);
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_success_clears_a_429() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    for success_path in [
        AGY_GENERATE,
        "/v1beta/models/gemini-synthetic:generateContent",
    ] {
        let turn = start_held_turn(&rig, session, "!wait").await;
        stub.reply(429, "20261119120000-aa-cooldown");
        assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 429);
        stub.reply(200, "20261119120000-aa-recovered");
        assert_eq!(harness_post(&route, success_path, &[]).await.status, 200);
        assert_no_usage_stop(&rig, session, turn).await;
    }
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_side_429_after_main_success_does_not_stop() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let turn = start_held_turn(&rig, session, "!wait").await;
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 200);
    stub.reply(429, "20261119120000-aa-title");
    assert_eq!(
        harness_post(&route, AGY_SIDE_GENERATE, &[]).await.status,
        429
    );
    assert_no_usage_stop(&rig, session, turn).await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_unreadable_request_model_does_not_stop() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let turn = start_held_turn(&rig, session, "!wait").await;
    stub.reply(429, "20261119120000-aa-unreadable");
    let path = "/v1beta/models/:streamGenerateContent";
    assert_eq!(harness_post(&route, path, &[]).await.status, 429);
    assert_no_usage_stop(&rig, session, turn).await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_same_model_request_admitted_in_next_turn_can_stop_it() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let previous = start_held_turn(&rig, session, "!wait").await;
    let release = Arc::new(tokio::sync::Notify::new());
    let deferred_request = tokio::spawn({
        let release = Arc::clone(&release);
        async move {
            release.notified().await;
            harness_post(&route, AGY_GENERATE, &[]).await.status
        }
    });
    assert_no_usage_stop(&rig, session, previous).await;
    let next = start_held_turn(&rig, session, "!wait").await;
    stub.reply(429, "20261119120000-aa-late");
    release.notify_one();
    assert_eq!(deferred_request.await.unwrap(), 429);
    let row = finish_held_turn(&rig, session, next).await;
    assert_eq!(
        row.interrupted.unwrap().cause,
        InterruptionCause::UsageLimit
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_unmapped_selector_warns_and_does_not_stop() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let mut request = agy_routed_limit_request(rig.cwd.path());
    request.model = Some("models/not/a/segment".into());
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap()
        .id;
    let route = rig.last_open().endpoint.unwrap();
    let mut events = rig.subscribe();
    let turn = start_held_turn(&rig, session, "!wait").await;
    stub.reply(429, "20261119120000-aa-unmapped");
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 429);
    assert_no_usage_stop(&rig, session, turn).await;
    assert!(
        notice(&mut events, "routed_model_unmapped")
            .await
            .contains("usage-limit stop")
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_retiring_route_discards_captured_429() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let turn = start_held_turn(&rig, session, "!wait").await;
    stub.reply(429, "20261119120000-aa-retired");
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 429);
    let row = rig.kernel.sessions.get(session).await.unwrap();
    let endpoints = &rig.kernel.deps.endpoints;
    let prepared = endpoints
        .prepare(row.endpoint.unwrap(), &row.harness, None, None)
        .await
        .unwrap();
    let replacement = endpoints.activate(prepared, session, None).await.unwrap();
    assert_ne!(route.base_url, replacement.endpoint.base_url);
    assert_no_usage_stop(&rig, session, turn).await;
    let next = start_held_turn(&rig, session, "!wait").await;
    stub.reply(429, "20261119120000-aa-replacement");
    assert_eq!(
        harness_post(&replacement.endpoint, AGY_GENERATE, &[])
            .await
            .status,
        429
    );
    assert_no_usage_stop(&rig, session, next).await;
    drop(replacement);
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_dispatch_failure_clears_registered_slot() {
    let failure = Arc::new(DispatchFailure::default());
    let (rig, stub) = agy_routed_limit_rig_with(AgyRoutedLimitFake {
        dispatch_failure: Some(Arc::clone(&failure)),
        ..AgyRoutedLimitFake::default()
    })
    .await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let send = tokio::spawn({
        let kernel = Arc::clone(&rig.kernel);
        async move {
            kernel
                .sessions
                .send_turn(&RequestCtx::internal(), session, TurnInput::text("!wait"))
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(10), failure.registered.notified())
        .await
        .unwrap();
    let endpoints = &rig.kernel.deps.endpoints;
    assert!(endpoints.has_routed_gemini_turn(session));
    stub.reply(429, "20261119120000-aa-refused");
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 429);
    failure.reject.notify_one();
    assert!(send.await.unwrap().is_err());
    assert!(!endpoints.has_routed_gemini_turn(session));
    assert!(pending_usage_resume(&rig, session).await.is_none());
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_recovery_follows_upstream_send_order() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let turn = start_held_turn(&rig, session, "!wait").await;
    let mut first_upload = send_harness_request(&route, "POST", AGY_GENERATE, &[], "").await;
    eventually("the first upload is in flight", async || {
        rig.kernel
            .deps
            .endpoints
            .route_stats(session)
            .is_some_and(|route| route.in_flight == 1)
    })
    .await;
    assert!(stub.seen().is_empty());

    stub.reply_with_headers(
        429,
        "20261119120000-aa-cooldown",
        &[("retry-after", "3600")],
    );
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 429);
    stub.reply(200, "20261119120000-aa-recovered");
    first_upload.write_all(b"{}").await.unwrap();
    assert_eq!(harness_reply(first_upload).await.status, 200);

    assert_no_usage_stop(&rig, session, turn).await;
    rig.kernel.shutdown().await;
}

async fn hold_429_response(
    stub: &Stub,
    route: &ResolvedEndpoint,
) -> (TcpStream, Arc<tokio::sync::Notify>) {
    hold_generation_response(
        stub,
        route,
        Canned {
            headers: vec![("retry-after".into(), "3600".into())],
            ..Canned::new(429, "20261119120000-aa-delayed")
        },
    )
    .await
}

async fn hold_generation_response(
    stub: &Stub,
    route: &ResolvedEndpoint,
    mut response: Canned,
) -> (TcpStream, Arc<tokio::sync::Notify>) {
    let release = Arc::new(tokio::sync::Notify::new());
    response.release = Some(Arc::clone(&release));
    stub.replies.lock().push_back(response);
    let pending = send_harness_request(route, "POST", AGY_GENERATE, &[], "{}").await;
    eventually("the first request reached upstream", async || {
        stub.replies.lock().is_empty()
    })
    .await;
    (pending, release)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_late_429_response_does_not_undo_recovery() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let turn = start_held_turn(&rig, session, "!wait").await;
    let (pending, release) = hold_429_response(&stub, &route).await;
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 200);
    release.notify_one();
    assert_eq!(harness_reply(pending).await.status, 429);
    assert_no_usage_stop(&rig, session, turn).await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_late_2xx_response_preserves_newer_429() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let turn = start_held_turn(&rig, session, "!wait").await;
    let mut pending_429 = send_harness_request(&route, "POST", AGY_GENERATE, &[], "").await;
    eventually(
        "429 request admitted before the successful request",
        async || {
            rig.kernel
                .deps
                .endpoints
                .route_stats(session)
                .is_some_and(|route| route.in_flight == 1)
        },
    )
    .await;
    assert!(stub.seen().is_empty());
    let (pending, release) = hold_generation_response(
        &stub,
        &route,
        Canned::new(200, "20261119120000-aa-early-send"),
    )
    .await;
    stub.reply_with_headers(
        429,
        "20261119120000-aa-cooldown",
        &[("retry-after", "3600")],
    );
    pending_429.write_all(b"{}").await.unwrap();
    assert_eq!(harness_reply(pending_429).await.status, 429);
    release.notify_one();
    assert_eq!(harness_reply(pending).await.status, 200);

    let row = finish_held_turn(&rig, session, turn).await;
    let stop = row
        .interrupted
        .expect("an older request cannot clear a newer 429");
    assert_eq!(stop.cause, InterruptionCause::UsageLimit);
    assert_eq!(stop.limit.unwrap().resets_at, Some(LIMIT_TEST_NOW + 3600));
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_retired_generation_429_does_not_stop_after_reconnect() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let started = Instant::now();
    let (pending, release) = hold_429_response(&stub, &route).await;
    rig.kernel.sessions.park(session).await.unwrap();
    rig.call(RequestBody::ResumeSession {
        id: session,
        scope: fleet_protocol::request::StopScope::Session,
    })
    .await
    .unwrap();
    let reopened = rig.last_open().endpoint.unwrap();
    assert_ne!(route.base_url, reopened.base_url);
    release.notify_one();
    assert_eq!(harness_reply(pending).await.status, 429);
    assert_eq!(
        rig.kernel
            .deps
            .endpoints
            .usage_limit_evidence(session, Some(started), None, None, Some("gemini-synthetic"))
            .0,
        None,
        "the retired route cannot put evidence in the new model cache"
    );
    let turn = start_held_turn(&rig, session, "!wait").await;
    assert_no_usage_stop(&rig, session, turn).await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_assistant_text_alone_does_not_stop() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, _) = agy_routed_limit_session(&rig).await;
    let warning =
        "⚠ RESOURCE_EXHAUSTED (code 429): Resource has been exhausted (e.g. check quota).";
    let turn = start_held_turn(&rig, session, &format!("!wait\n{warning}")).await;
    assert_no_usage_stop(&rig, session, turn).await;
    let items = rig
        .kernel
        .sessions
        .transcript(session, fleet_protocol::PageRequest::default())
        .await
        .unwrap();
    assert!(items.items.iter().any(|item| {
        matches!(&item.body, ItemBody::Message { role: Role::Assistant, content }
            if content.iter().any(|block| matches!(block, ContentBlock::Text { text } if text.contains(warning))))
    }));
    assert!(stub.seen().is_empty());
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_429_from_another_route_does_not_stop() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, _) = agy_routed_limit_session(&rig).await;
    let (other, other_route) = agy_routed_limit_session(&rig).await;
    let turn = start_held_turn(&rig, session, "!wait").await;
    let other_turn = start_held_turn(&rig, other, "!wait").await;
    stub.reply(429, "20261119120000-aa-cooldown");
    assert_eq!(
        harness_post(&other_route, AGY_GENERATE, &[]).await.status,
        429
    );
    assert_no_usage_stop(&rig, session, turn).await;
    finish_held_turn(&rig, other, other_turn).await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_delayed_429_from_previous_turn_does_not_stop() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let previous = start_held_turn(&rig, session, "!wait").await;
    let mut pending = send_harness_request(&route, "POST", AGY_GENERATE, &[], "").await;
    let endpoints = &rig.kernel.deps.endpoints;
    eventually(
        "the gateway accepts the previous turn's request",
        async || {
            endpoints
                .route_stats(session)
                .is_some_and(|route| route.in_flight == 1)
        },
    )
    .await;
    assert!(stub.seen().is_empty());
    assert_no_usage_stop(&rig, session, previous).await;

    let turn = start_held_turn(&rig, session, "!wait").await;
    stub.reply(429, "20261119120000-aa-late");
    pending.write_all(b"{}").await.unwrap();
    assert_eq!(harness_reply(pending).await.status, 429);
    assert_no_usage_stop(&rig, session, turn).await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_shutdown_completion_does_not_stop() {
    let (rig, stub) = agy_routed_limit_rig_with(AgyRoutedLimitFake {
        complete_on_interrupt: true,
        ..AgyRoutedLimitFake::default()
    })
    .await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let turn = start_held_turn(&rig, session, "!wait").await;
    stub.reply(429, "20261119120000-aa-cooldown");
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 429);

    rig.kernel.shutdown().await;
    let row = rig.kernel.sessions.get(session).await.unwrap();
    let ended = row.last_turn.unwrap();
    assert_eq!(ended.turn, turn);
    assert_eq!(ended.outcome, TurnOutcome::Completed);
    let interruption = row.interrupted.unwrap();
    assert_eq!(interruption.cause, InterruptionCause::Shutdown);
    assert!(interruption.limit.is_none());
    assert!(pending_usage_resume(&rig, session).await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_shutdown_before_write_keeps_outcome_and_stop_consistent() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let turn = start_held_turn(&rig, session, "!wait").await;
    stub.reply(429, "20261119120000-aa-cooldown");
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 429);
    let (at_write, release) = rig.kernel.sessions.turn_end_pause().arm(session);
    rig.call(RequestBody::Steer {
        session,
        input: TurnInput::text("finish"),
        source_label: None,
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), at_write)
        .await
        .unwrap()
        .unwrap();
    rig.kernel.deps.shutdown.cancel();
    release.send(()).unwrap();
    let row = wait_for_idle_turn(&rig, session, turn).await;
    assert_eq!(row.last_turn.unwrap().outcome, TurnOutcome::Completed);
    assert!(row.interrupted.is_none());
    assert!(pending_usage_resume(&rig, session).await.is_none());
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_person_interrupt_completion_does_not_stop() {
    let (rig, stub) = agy_routed_limit_rig_with(AgyRoutedLimitFake {
        complete_on_interrupt: true,
        ..AgyRoutedLimitFake::default()
    })
    .await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let turn = start_held_turn(&rig, session, "!wait").await;
    stub.reply(429, "20261119120000-aa-cooldown");
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 429);
    rig.call(RequestBody::Interrupt {
        session,
        scope: fleet_protocol::request::StopScope::Session,
    })
    .await
    .unwrap();
    let row = wait_for_idle_turn(&rig, session, turn).await;
    assert_eq!(row.last_turn.unwrap().outcome, TurnOutcome::Completed);
    assert!(row.interrupted.is_none());
    assert!(pending_usage_resume(&rig, session).await.is_none());
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_close_completion_does_not_stop() {
    let (rig, stub) = agy_routed_limit_rig_with(AgyRoutedLimitFake {
        complete_on_close: true,
        ..AgyRoutedLimitFake::default()
    })
    .await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let turn = start_held_turn(&rig, session, "!wait").await;
    stub.reply(429, "20261119120000-aa-cooldown");
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 429);
    rig.kernel.sessions.stop(session).await.unwrap();
    let row = rig.kernel.sessions.get(session).await.unwrap();
    let ended = row.last_turn.unwrap();
    assert_eq!((ended.turn, ended.outcome), (turn, TurnOutcome::Completed));
    assert!(
        row.interrupted
            .is_none_or(|stop| stop.cause != InterruptionCause::UsageLimit)
    );
    assert!(pending_usage_resume(&rig, session).await.is_none());
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_compaction_preserves_stop_and_retry() {
    Box::pin(assert_compaction_preserves_stop(false)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_structured_compaction_429_preserves_stop_and_retry() {
    Box::pin(assert_compaction_preserves_stop(true)).await;
}

async fn assert_compaction_preserves_stop(compact_limit: bool) {
    let release = Arc::new(tokio::sync::Notify::new());
    let (rig, stub) = agy_routed_limit_rig_with(AgyRoutedLimitFake {
        compact_release: Some(Arc::clone(&release)),
        compact_limit,
        ..AgyRoutedLimitFake::default()
    })
    .await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let turn = start_held_turn(&rig, session, "!wait").await;
    stub.reply_with_headers(
        429,
        "20261119120000-aa-original",
        &[("retry-after", "3600")],
    );
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 429);
    let stop = finish_held_turn(&rig, session, turn)
        .await
        .interrupted
        .unwrap();
    assert_eq!(stop.cause, InterruptionCause::UsageLimit);
    let retry = crate::wait::wait_for("original usage-limit continuation", || async {
        pending_usage_resume(&rig, session).await
    })
    .await;

    let ResponseBody::CompactStarted {
        turn,
        queued: false,
        ..
    } = rig
        .call(RequestBody::CompactSession {
            id: session,
            instructions: None,
            confirm: false,
            observe: false,
        })
        .await
        .unwrap()
    else {
        panic!("compaction did not start immediately");
    };
    eventually("the compaction is running", async || {
        rig.kernel.sessions.get(session).await.unwrap().state == (SessionState::Running { turn })
    })
    .await;
    stub.reply_with_headers(429, "20261119120000-aa-compact", &[("retry-after", "7200")]);
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 429);
    release.notify_one();

    let row = wait_for_idle_turn(&rig, session, turn).await;
    assert_eq!(row.interrupted.as_ref(), Some(&stop));
    assert_eq!(
        matches!(row.last_turn.unwrap().outcome, TurnOutcome::Failed { .. }),
        compact_limit
    );
    assert_eq!(pending_usage_resume(&rig, session).await, Some(retry));
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_accounts_follow_upstream_send_order() {
    let (rig, stub) = agy_routed_limit_rig_with(AgyRoutedLimitFake {
        quota: true,
        ..AgyRoutedLimitFake::default()
    })
    .await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let turn = start_held_turn(&rig, session, "!wait").await;
    let harness = rig.kernel.sessions.get(session).await.unwrap().harness;
    let mut first_upload = send_harness_request(&route, "POST", AGY_GENERATE, &[], "").await;
    let endpoints = &rig.kernel.deps.endpoints;
    let generations = || {
        stub.seen()
            .iter()
            .filter(|seen| seen.request_line.contains(AGY_GENERATE))
            .count()
    };
    eventually("the first upload is in flight", async || {
        endpoints
            .route_stats(session)
            .is_some_and(|route| route.in_flight == 1)
    })
    .await;
    assert_eq!(generations(), 0);

    stub.reply(200, "20261119120000-bb-first-upstream");
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 200);
    assert_eq!(generations(), 1);
    let first_account = endpoints.quota_account(session, &harness).unwrap();
    stub.reply(200, "20261119120000-aa-last-upstream");
    first_upload.write_all(b"{}").await.unwrap();
    assert_eq!(harness_reply(first_upload).await.status, 200);
    assert_eq!(generations(), 2);

    let last_account = endpoints.quota_account(session, &harness).unwrap();
    assert_ne!(
        last_account, first_account,
        "the last upstream send selects the quota account"
    );
    assert_no_usage_stop(&rig, session, turn).await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_model_reset_follows_upstream_send_order() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let harness_reset = LIMIT_TEST_NOW + 7200;
    let prompt = format!("!wait\n!limit 100 {harness_reset}\n!fail synthetic limit");
    let turn = start_held_turn(&rig, session, &prompt).await;
    let mut first_upload = send_harness_request(&route, "POST", AGY_GENERATE, &[], "").await;
    eventually("the first upload is in flight", async || {
        rig.kernel
            .deps
            .endpoints
            .route_stats(session)
            .is_some_and(|route| route.in_flight == 1)
    })
    .await;
    assert!(stub.seen().is_empty());

    stub.reply_body(
        429,
        r#"{"error":{"code":"model_cooldown","reset_seconds":3600}}"#,
        false,
    );
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 429);
    stub.reply_body(
        429,
        r#"{"error":{"code":"model_cooldown","reset_seconds":1800}}"#,
        false,
    );
    first_upload.write_all(b"{}").await.unwrap();
    assert_eq!(harness_reply(first_upload).await.status, 429);

    let row = finish_held_turn(&rig, session, turn).await;
    let stop = row.interrupted.expect("the harness reported a usage limit");
    assert_eq!(stop.cause, InterruptionCause::UsageLimit);
    assert_eq!(
        stop.limit.unwrap().resets_at,
        Some(LIMIT_TEST_NOW + 1800),
        "the per-model cache uses the last upstream send, not the last admission or the harness reset"
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_model_reset_excludes_previous_turn_upload() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let previous = start_held_turn(&rig, session, "!wait").await;
    let mut pending = send_harness_request(&route, "POST", AGY_GENERATE, &[], "").await;
    eventually("the old upload was admitted", async || {
        rig.kernel
            .deps
            .endpoints
            .route_stats(session)
            .is_some_and(|route| route.in_flight == 1)
    })
    .await;
    assert_no_usage_stop(&rig, session, previous).await;
    let harness_reset = LIMIT_TEST_NOW + 7200;
    let prompt = format!("!wait\n!limit 100 {harness_reset}\n!fail synthetic limit");
    let turn = start_held_turn(&rig, session, &prompt).await;
    stub.reply_body(
        429,
        r#"{"error":{"code":"model_cooldown","reset_seconds":3600}}"#,
        false,
    );
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 429);
    stub.reply_body(
        429,
        r#"{"error":{"code":"model_cooldown","reset_seconds":1800}}"#,
        false,
    );
    pending.write_all(b"{}").await.unwrap();
    assert_eq!(harness_reply(pending).await.status, 429);
    let row = finish_held_turn(&rig, session, turn).await;
    assert_eq!(
        row.interrupted.unwrap().limit.unwrap().resets_at,
        Some(LIMIT_TEST_NOW + 3600)
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_429_stops_when_model_cache_is_full() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let started = Instant::now();
    for model in 0..32 {
        let path = format!("/v1beta/models/synthetic-{model}:streamGenerateContent");
        stub.reply_with_headers(429, "20261119120000-aa-stale", &[("retry-after", "1800")]);
        assert_eq!(harness_post(&route, &path, &[]).await.status, 429);
    }

    let turn = start_held_turn(&rig, session, "!wait").await;
    stub.replies.lock().push_back(Canned {
        body: r#"{"error":{"code":"model_cooldown","reset_seconds":3600}}"#.into(),
        ..Canned::new(429, "20261119120000-aa-current")
    });
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 429);
    let cache_reset = |model| {
        rig.kernel
            .deps
            .endpoints
            .usage_limit_evidence(session, Some(started), None, None, Some(model))
            .0
    };
    assert_eq!(cache_reset("synthetic-31"), Some(LIMIT_TEST_NOW + 1800));
    assert_eq!(
        cache_reset("gemini-synthetic"),
        None,
        "the 33rd model cannot enter the reset cache"
    );

    let row = finish_held_turn(&rig, session, turn).await;
    let stop = row
        .interrupted
        .expect("the 33rd model's 429 stops the turn");
    assert_eq!(stop.cause, InterruptionCause::UsageLimit);
    let expected = Some(LIMIT_TEST_NOW + 3600);
    assert_eq!(stop.limit.unwrap().resets_at, expected);
    let resume = crate::wait::wait_for("usage-limit continuation for the 33rd model", || async {
        pending_usage_resume(&rig, session).await
    })
    .await;
    assert!(matches!(resume.created_by, ScheduledBy::UsageLimit {
        resets_at, stop_at: Some(at), ..
    } if resets_at == expected && at == stop.at));
    rig.kernel.shutdown().await;
}

const AGY_GENERATE: &str = "/v1beta/models/gemini-synthetic:streamGenerateContent";
const AGY_SIDE_GENERATE: &str =
    "/v1beta/models/gemini-3.1-flash-lite-preview:streamGenerateContent";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_acp_notice_without_matching_429_does_not_stop() {
    let (rig, stub) = agy_routed_limit_rig().await;
    for model in ["gemini-synthetic", "vendor/unmapped"] {
        let mut request = agy_routed_limit_request(rig.cwd.path());
        request.model = Some(model.into());
        let session = rig
            .kernel
            .sessions
            .create(&RequestCtx::internal(), request)
            .await
            .unwrap()
            .id;
        let route = rig.last_open().endpoint.unwrap();
        let turn = start_held_turn(&rig, session, "!wait\n!limit 100\n!fail ACP limit").await;
        assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 200);
        stub.reply(429, "20261119120000-aa-side");
        assert_eq!(
            harness_post(&route, AGY_SIDE_GENERATE, &[]).await.status,
            429
        );
        let row = finish_held_turn(&rig, session, turn).await;
        assert!(matches!(
            row.last_turn.unwrap().outcome,
            TurnOutcome::Failed { .. }
        ));
        assert!(
            row.interrupted.is_none(),
            "an ACP notice bypassed the routed slot for {model}"
        );
        assert!(pending_usage_resume(&rig, session).await.is_none());
    }

    let mut request = agy_routed_limit_request(rig.cwd.path());
    request.no_endpoint = true;
    let native = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap()
        .id;
    let turn = start_held_turn(&rig, native, "!wait\n!limit 100\n!fail ACP limit").await;
    let row = finish_held_turn(&rig, native, turn).await;
    assert_eq!(
        row.interrupted.unwrap().cause,
        InterruptionCause::UsageLimit
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_main_429_on_generic_failure_stops_and_retries() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    let turn = start_held_turn(&rig, session, "!wait\n!fail generic ACP failure").await;
    stub.reply_with_headers(429, "20261119120000-aa-limit", &[("retry-after", "3600")]);
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 429);

    let row = finish_held_turn(&rig, session, turn).await;
    let stop = row.interrupted.expect("the main 429 stops a failed turn");
    assert_eq!(stop.cause, InterruptionCause::UsageLimit);
    assert_eq!(
        row.last_turn.unwrap().outcome,
        TurnOutcome::Failed {
            message: "generic ACP failure".into(),
            retryable: false,
        }
    );
    let retry = crate::wait::wait_for("retry for failed main generation", || async {
        pending_usage_resume(&rig, session).await
    })
    .await;
    assert!(
        matches!(retry.created_by, ScheduledBy::UsageLimit { stop_at: Some(at), .. } if at == stop.at)
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_plain_gemini_gateway_registers_and_observes() {
    let (rig, stub) = agy_routed_limit_rig_with(AgyRoutedLimitFake {
        plain_gateway: true,
        ..Default::default()
    })
    .await;
    let mut request = agy_routed_limit_request(rig.cwd.path());
    request.endpoint = Some(fleet_daemon::endpoints::config_profile_id("plain-gemini"));
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap()
        .id;
    let route = rig.last_open().endpoint.unwrap();
    let turn = start_held_turn(&rig, session, "!wait").await;
    assert!(rig.kernel.deps.endpoints.has_routed_gemini_turn(session));
    stub.reply(429, "20261119120000-aa-limit");
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 429);
    let row = finish_held_turn(&rig, session, turn).await;
    assert_eq!(
        row.interrupted.unwrap().cause,
        InterruptionCause::UsageLimit
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_only_generation_posts_set_or_clear_evidence() {
    let mut stops = Vec::new();
    for plain_gateway in [false, true] {
        let (rig, stub) = agy_routed_limit_rig_with(AgyRoutedLimitFake {
            plain_gateway,
            ..Default::default()
        })
        .await;
        for (limited_method, recovery_method) in
            [("GET", None), ("POST", Some("GET")), ("POST", Some("POST"))]
        {
            let mut request = agy_routed_limit_request(rig.cwd.path());
            if plain_gateway {
                request.endpoint = Some(fleet_daemon::endpoints::config_profile_id("plain-gemini"));
            }
            let session = rig
                .kernel
                .sessions
                .create(&RequestCtx::internal(), request)
                .await
                .unwrap()
                .id;
            let route = rig.last_open().endpoint.unwrap();
            let turn = start_held_turn(&rig, session, "!wait").await;
            stub.reply(429, "20261119120000-aa-limit");
            assert_eq!(
                harness_request(&route, limited_method, AGY_GENERATE, &[])
                    .await
                    .status,
                429
            );
            if let Some(method) = recovery_method {
                stub.reply(200, "20261119120000-aa-recovery");
                assert_eq!(
                    harness_request(&route, method, AGY_GENERATE, &[])
                        .await
                        .status,
                    200
                );
            }
            let row = finish_held_turn(&rig, session, turn).await;
            stops.push(row.interrupted.map(|stop| stop.cause));
        }
        rig.kernel.shutdown().await;
    }
    let limited = Some(InterruptionCause::UsageLimit);
    assert_eq!(stops, [None, limited, None, None, limited, None]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_routed_limit_queued_stop_cancels_the_mark_recorded_before_acceptance() {
    let (rig, stub) = agy_routed_limit_rig().await;
    let (session, route) = agy_routed_limit_session(&rig).await;
    start_held_turn(&rig, session, "!wait").await;
    stub.reply(429, "20261119120000-aa-limit");
    assert_eq!(harness_post(&route, AGY_GENERATE, &[]).await.status, 429);
    let (before_mark, release) = rig.kernel.sessions.turn_end_pause().arm(session);
    rig.call(RequestBody::Steer {
        session,
        input: TurnInput::text("finish"),
        source_label: None,
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), before_mark)
        .await
        .unwrap()
        .unwrap();

    let no_mark = rig.kernel.scheduled.usage_mark(session);
    let mut stop = std::pin::pin!(rig.kernel.sessions.stop(session));
    assert!(futures::poll!(stop.as_mut()).is_pending());
    release.send(()).unwrap();
    stop.await.unwrap();

    assert_eq!(
        rig.kernel.sessions.get(session).await.unwrap().state,
        SessionState::Stopped
    );
    assert_eq!(rig.kernel.scheduled.usage_mark(session), no_mark);
    assert!(pending_usage_resume(&rig, session).await.is_none());
    rig.kernel.shutdown().await;
    assert!(pending_usage_resume(&rig, session).await.is_none());
}

#[derive(Default)]
struct AgyRoutedLimitFake {
    complete_on_interrupt: bool,
    complete_on_close: bool,
    compact_release: Option<Arc<tokio::sync::Notify>>,
    compact_limit: bool,
    quota: bool,
    dispatch_failure: Option<Arc<DispatchFailure>>,
    plain_gateway: bool,
}

async fn agy_routed_limit_rig() -> (Rig, Stub) {
    agy_routed_limit_rig_with(AgyRoutedLimitFake::default()).await
}

async fn agy_routed_limit_rig_with(fake: AgyRoutedLimitFake) -> (Rig, Stub) {
    let management = fake.quota.then(|| -> Management {
        (
            Arc::new(|_, _| r#"{"files":[]}"#.to_owned()),
            Duration::ZERO,
        )
    });
    let stub = Stub::start_with(management).await;
    let home = TempDir::new().unwrap();
    let mut proxy = proxy(&stub, true);
    if fake.quota {
        proxy.management_key = Some(key_file(home.path(), "synthetic-management-key"));
    }
    let recorder = Recorder {
        kind: Some(HarnessKind::Acp),
        inner: FakeDriver::new(fleet_harness::fake::FakeConfig {
            steer: true,
            compact: fake.compact_release.is_some(),
            ..Default::default()
        }),
        complete_on_interrupt: fake.complete_on_interrupt,
        complete_on_close: fake.complete_on_close,
        compact_release: fake.compact_release,
        compact_limit: fake.compact_limit,
        routed_model: true,
        dispatch_failure: fake.dispatch_failure,
        ..Recorder::default()
    };
    let opened = Arc::clone(&recorder.opened);
    let kernel = Kernel::open_with_routing_and_clock(
        Paths::new(home.path()),
        DaemonConfig::default(),
        DriverRegistry::new().with(Arc::new(recorder)),
        Supervisor::new(),
        RoutingConfig {
            endpoints: fake
                .plain_gateway
                .then(|| EndpointConfig {
                    api: EndpointApi::Gemini,
                    ..config_profile(
                        "plain-gemini",
                        &stub.url(),
                        EndpointAuth::None,
                        EndpointVia::Gateway,
                    )
                })
                .into_iter()
                .collect(),
            account_proxies: (!fake.plain_gateway).then_some(proxy).into_iter().collect(),
            antigravity_account_proxy: (!fake.plain_gateway).then(|| "cpa".into()),
            antigravity_quota_proxy: fake.quota.then(|| "cpa".into()),
            antigravity_quota_account: fake.quota.then(|| "aa".into()),
            ..RoutingConfig::default()
        },
        ManualClock::new(fleet_core::Timestamp(LIMIT_TEST_NOW * 1000)),
    )
    .await
    .unwrap();
    kernel.deps.usage_resume.set(Some(true)).await.unwrap();
    (
        Rig {
            kernel,
            opened,
            home,
            cwd: TempDir::new().unwrap(),
        },
        stub,
    )
}

fn agy_routed_limit_request(cwd: &Path) -> CreateSession {
    let mut request = create_req(cwd);
    request.harness = HarnessRef {
        kind: HarnessKind::Acp,
        agent: Some("antigravity".into()),
    };
    request.model = Some("gemini-synthetic".into());
    request
}

async fn agy_routed_limit_session(rig: &Rig) -> (SessionId, ResolvedEndpoint) {
    let session = rig
        .kernel
        .sessions
        .create(
            &RequestCtx::internal(),
            agy_routed_limit_request(rig.cwd.path()),
        )
        .await
        .unwrap();
    (session.id, rig.last_open().endpoint.unwrap())
}

async fn start_held_turn(rig: &Rig, session: SessionId, prompt: &str) -> TurnId {
    let ResponseBody::TurnStarted { turn } = rig
        .call(RequestBody::SendTurn {
            if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
            session,
            input: TurnInput::text(prompt),
            options: fleet_protocol::request::SendOptions::default(),
            source_label: None,
        })
        .await
        .unwrap()
    else {
        panic!("turn did not start");
    };
    turn
}

async fn finish_held_turn(rig: &Rig, session: SessionId, turn: TurnId) -> Session {
    rig.call(RequestBody::Steer {
        session,
        input: TurnInput::text("finish"),
        source_label: None,
    })
    .await
    .unwrap();
    wait_for_idle_turn(rig, session, turn).await
}

async fn wait_for_idle_turn(rig: &Rig, session: SessionId, turn: TurnId) -> Session {
    crate::wait::wait_for("finished turn's idle session", || async {
        let row = rig.kernel.sessions.get(session).await.unwrap();
        (row.state == SessionState::Idle
            && row.last_turn.as_ref().is_some_and(|last| last.turn == turn))
        .then_some(row)
    })
    .await
}

async fn assert_no_usage_stop(rig: &Rig, session: SessionId, turn: TurnId) {
    let row = finish_held_turn(rig, session, turn).await;
    assert_eq!(row.last_turn.unwrap().outcome, TurnOutcome::Completed);
    assert!(row.interrupted.is_none());
    assert!(pending_usage_resume(rig, session).await.is_none());
}

async fn pending_usage_resume(rig: &Rig, session: SessionId) -> Option<ScheduledSend> {
    let mut pending = rig
        .kernel
        .scheduled
        .list(
            Some(session),
            vec![ScheduledState::Pending],
            fleet_protocol::PageRequest::default(),
        )
        .await
        .unwrap()
        .items
        .into_iter()
        .filter(|send| matches!(send.created_by, ScheduledBy::UsageLimit { .. }));
    let retry = pending.next();
    assert!(
        pending.next().is_none(),
        "more than one usage-limit retry is pending"
    );
    retry
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gemini_delegate_inherits_only_a_compatible_endpoint() {
    let stub = Stub::start().await;
    let home = TempDir::new().unwrap();
    let kernel = Kernel::open_with(
        Paths::new(home.path()),
        DaemonConfig::default(),
        [HarnessKind::Acp, HarnessKind::Claude, HarnessKind::Codex]
            .into_iter()
            .fold(DriverRegistry::new(), |drivers, kind| {
                drivers.with(Arc::new(Recorder {
                    kind: Some(kind),
                    ..Recorder::default()
                }))
            }),
        Supervisor::new(),
        RoutingConfig {
            account_proxies: vec![proxy(&stub, true)],
            antigravity_account_proxy: Some("cpa".into()),
            claude_account_proxy: Some("cpa".into()),
            codex_account_proxy: Some("cpa".into()),
            ..RoutingConfig::default()
        },
    )
    .await
    .unwrap();
    let cwd = TempDir::new().unwrap();
    let mut request = create_req(cwd.path());
    request.harness = HarnessRef {
        kind: HarnessKind::Acp,
        agent: Some("antigravity".into()),
    };
    let parent = kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap();
    let host = kernel.broker.tool_host(parent.id);
    for (kind, agent, profile) in [
        ("acp", "antigravity", Some("cpa-gemini")),
        ("claude", "", Some("cpa-claude")),
        ("codex", "", Some("cpa-codex")),
        ("acp", "claude-acp", None),
    ] {
        let result = host
            .call(
                fleet_harness::ToolCallCtx::default(),
                "fleet_delegate",
                serde_json::json!({
                    "harness": kind, "agent": agent, "prompt": "hello"
                }),
            )
            .await;
        assert!(!result.is_error, "{kind}/{agent}: {}", result.text);
        let view: serde_json::Value = serde_json::from_str(&result.text).unwrap();
        let id = view["delegate"].as_str().unwrap().parse().unwrap();
        let child = kernel.sessions.get(id).await.unwrap();
        assert_eq!(
            child.endpoint,
            profile.map(fleet_daemon::endpoints::config_profile_id),
            "{kind}/{agent}"
        );
    }
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn antigravity_delegate_uses_proxy_only_without_a_root_opt_out() {
    let stub = Stub::start().await;
    let rig = rig_with_recorder(
        agy_lineage_routes(&stub),
        Recorder {
            kind: Some(HarnessKind::Acp),
            antigravity_preset: Some(Box::new(AcpAgentConfig::antigravity(
                "unused-test-binary",
                Path::new("."),
                "native",
                Some("routed"),
                false,
            ))),
            ..Recorder::default()
        },
    )
    .await;
    let proxy = fleet_daemon::endpoints::config_profile_id("cpa-gemini");
    for no_endpoint in [false, true] {
        let root = rig
            .create(|request| {
                request.harness = HarnessRef {
                    kind: HarnessKind::Acp,
                    agent: Some("antigravity".into()),
                };
                request.no_endpoint = no_endpoint;
            })
            .await
            .unwrap();
        let expected = (!no_endpoint).then_some(proxy);
        assert_eq!(root.endpoint, expected, "root no_endpoint={no_endpoint}");
        let (failed, view) = lineage_tool(
            &rig,
            root.id,
            "fleet_delegate",
            serde_json::json!({"harness": "acp", "agent": "antigravity", "prompt": "hello"}),
        )
        .await;
        assert!(!failed, "{view}");
        let child = lineage_child(&view);
        let row = rig.kernel.sessions.get(child).await.unwrap();
        let opened = rig.opened.lock();
        let launch = opened
            .iter()
            .find(|launch| launch.session == child)
            .unwrap();
        assert_eq!(launch.parent, Some(root.id));
        assert_eq!(
            (
                row.endpoint,
                launch.endpoint.as_ref().map(|route| route.name.as_str()),
                launch.antigravity_has_native_spawn_env,
            ),
            (
                expected,
                (!no_endpoint).then_some("cpa-gemini"),
                Some(no_endpoint)
            ),
            "delegate route and native spawn environment with root no_endpoint={no_endpoint}"
        );
    }
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gemini_delegates_keep_native_opt_out_across_generations_and_restart() {
    let stub = Stub::start().await;
    let open = async |home: &Path, opened: &Arc<Mutex<Vec<Opened>>>| {
        let drivers = [HarnessKind::Acp, HarnessKind::Claude].into_iter().fold(
            DriverRegistry::new(),
            |drivers, kind| {
                drivers.with(Arc::new(Recorder {
                    kind: Some(kind),
                    register_antigravity: kind == HarnessKind::Acp,
                    opened: Arc::clone(opened),
                    ..Recorder::default()
                }))
            },
        );
        let paths = Paths::new(home);
        let instance = fleet_daemon::server::InstanceLock::acquire(&paths)
            .await
            .unwrap();
        Kernel::open_after_sweep(
            paths,
            DaemonConfig::default(),
            drivers,
            Supervisor::new(),
            RoutingConfig {
                account_proxies: vec![proxy(&stub, true)],
                antigravity_account_proxy: Some("cpa".into()),
                claude_account_proxy: Some("cpa".into()),
                ..RoutingConfig::default()
            },
            &fleet_proc::SweepReport::default(),
            &instance,
        )
        .await
        .unwrap()
    };
    let home = TempDir::new().unwrap();
    let opened = Arc::new(Mutex::new(Vec::new()));
    let mut rig = Rig {
        kernel: open(home.path(), &opened).await,
        opened,
        home,
        cwd: TempDir::new().unwrap(),
    };
    let parent = rig
        .create(|request| {
            request.harness = HarnessRef {
                kind: HarnessKind::Acp,
                agent: Some("antigravity".into()),
            };
            request.no_endpoint = true;
        })
        .await
        .unwrap();
    let tool = async |kernel: &Kernel, caller, name: &str, args| {
        let result = kernel
            .broker
            .tool_host(caller)
            .call(fleet_harness::ToolCallCtx::default(), name, args)
            .await;
        (
            result.is_error,
            serde_json::from_str::<serde_json::Value>(&result.text).unwrap(),
        )
    };
    let spawn = async |kernel: &Kernel, caller, args| {
        let (failed, view) = tool(kernel, caller, "fleet_delegate", args).await;
        assert!(!failed, "{view}");
        view["delegate"]
            .as_str()
            .unwrap()
            .parse::<SessionId>()
            .unwrap()
    };
    let assert_native = async |rig: &Rig, session, reopened| {
        let row = rig.kernel.sessions.get(session).await.unwrap();
        assert_eq!(
            row.endpoint, None,
            "the Antigravity session must stay native"
        );
        assert_eq!(row.native_sign_in, Some(true));
        let opened = rig.opened.lock();
        let launch = opened
            .iter()
            .rev()
            .find(|launch| launch.session == session)
            .unwrap();
        assert!(
            launch.endpoint.is_none(),
            "the driver must not receive a route"
        );
        assert_eq!(launch.resume.is_some(), reopened);
    };
    let wait_settled = async |kernel: &Kernel, session, generation| {
        crate::wait::wait_for("delegate generation settled", || async {
            kernel
                .deps
                .store
                .read(move |conn| fleet_store::delegations::get(conn, session))
                .await
                .unwrap()
                .filter(|run| run.generation == generation && run.status.is_terminal())
        })
        .await;
    };
    let notices = rig.kernel.broker.pause_notice_claim_for_test().await;
    let child = spawn(
        &rig.kernel,
        parent.id,
        serde_json::json!({"prompt": "child"}),
    )
    .await;
    assert_native(&rig, child, false).await;
    wait_settled(&rig.kernel, child, 1).await;
    let grandchild = spawn(
        &rig.kernel,
        child,
        serde_json::json!({"prompt": "grandchild"}),
    )
    .await;
    assert_native(&rig, grandchild, false).await;

    let (failed, view) = tool(
        &rig.kernel,
        grandchild,
        "fleet_delegate",
        serde_json::json!({"prompt": "explicit route", "endpoint": "cpa-gemini"}),
    )
    .await;
    assert!(failed, "{view}");
    assert_eq!(view["error"]["code"], "invalid_request");
    assert!(
        view["error"]["message"]
            .as_str()
            .unwrap()
            .contains("native sign-in")
    );

    let intermediate = spawn(
        &rig.kernel,
        parent.id,
        serde_json::json!({"prompt": "different harness", "harness": "claude"}),
    )
    .await;
    assert_eq!(
        rig.kernel
            .sessions
            .get(intermediate)
            .await
            .unwrap()
            .endpoint,
        Some(fleet_daemon::endpoints::config_profile_id("cpa-claude"))
    );
    wait_settled(&rig.kernel, intermediate, 1).await;
    wait_settled(&rig.kernel, grandchild, 1).await;
    let (accepted, dispatch) = rig.kernel.sessions.dispatch_pause().arm(parent.id);
    let (_, child_dispatch) = rig.kernel.sessions.dispatch_pause().arm(child);
    drop(notices);
    tokio::time::timeout(Duration::from_secs(15), accepted)
        .await
        .expect("the parent must accept a completion report")
        .unwrap();
    let image = TempDir::new().unwrap();
    let source = Paths::new(rig.home.path()).db;
    let target = Paths::new(image.path()).db;
    tokio::task::spawn_blocking(move || {
        use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

        let conn = rusqlite::Connection::open_with_flags(
            source,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let owner = owner_snapshot(&conn, parent.id).unwrap().unwrap();
        assert_eq!(owner.phase, OwnerPhase::InputCommitted);
        assert!(owner.turn.is_some() && owner.dispatch_attempt.is_none() && !owner.slot_held);
        conn.execute("VACUUM INTO ?1", [target.to_str().unwrap()])
            .unwrap();
    })
    .await
    .unwrap();
    dispatch.send(()).unwrap();
    child_dispatch.send(()).unwrap();
    rig.kernel.shutdown().await;
    rig.opened.lock().clear();
    rig.kernel = open(image.path(), &rig.opened).await;

    for id in [parent.id, child, intermediate] {
        rig.call(RequestBody::ResumeSession {
            id,
            scope: StopScope::Session,
        })
        .await
        .unwrap();
    }
    assert_native(&rig, child, true).await;
    let after_restart = spawn(
        &rig.kernel,
        intermediate,
        serde_json::json!({"prompt": "after restart", "harness": "acp", "agent": "antigravity"}),
    )
    .await;
    assert_native(&rig, after_restart, false).await;
    rig.kernel.sessions.park(child).await.unwrap();
    rig.opened.lock().retain(|launch| launch.session != child);
    let (failed, view) = tool(
        &rig.kernel,
        parent.id,
        "fleet_delegate_message",
        serde_json::json!({"delegate": child, "message": "follow-up"}),
    )
    .await;
    assert!(!failed, "{view}");
    assert_eq!(view["generation"], 2);
    wait_settled(&rig.kernel, child, 2).await;
    assert_native(&rig, child, true).await;

    let mut legacy = rig.kernel.sessions.get(grandchild).await.unwrap();
    legacy.endpoint = Some(fleet_daemon::endpoints::config_profile_id("cpa-gemini"));
    legacy.native_sign_in = Some(false);
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(legacy))
        .await
        .unwrap();
    let error = rig
        .call(RequestBody::ResumeSession {
            id: grandchild,
            scope: StopScope::Session,
        })
        .await
        .expect_err("a delegate with the old proxy route must not reopen");
    assert_eq!(error.code, ErrorCode::Unsupported);
    assert!(error.message.contains("create a new delegate"));
    assert!(
        rig.opened
            .lock()
            .iter()
            .all(|launch| launch.session != grandchild)
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_lineage_respects_explicit_and_legacy_native_ancestors() {
    let rig = agy_lineage_rig(Limits::default(), None).await;
    let mut routes = Vec::new();
    for choice in [Some(false), Some(true), None] {
        let root = rig
            .create(|request| {
                request.harness = HarnessRef::new(HarnessKind::Claude);
                request.no_endpoint = choice == Some(true);
            })
            .await
            .unwrap();
        let (_, view) = lineage_tool(
            &rig,
            root.id,
            "fleet_delegate",
            serde_json::json!({"harness": "claude", "prompt": "intermediate"}),
        )
        .await;
        let middle = lineage_child(&view);
        if choice.is_none() {
            rig.kernel.sessions.park(root.id).await.unwrap();
            let mut legacy = rig.kernel.sessions.get(root.id).await.unwrap();
            assert_eq!(legacy.endpoint, None);
            legacy.native_sign_in = None;
            rig.kernel
                .deps
                .store
                .write(fleet_store::WriteCmd::UpsertSession(legacy))
                .await
                .unwrap();
        }
        let (failed, view) = lineage_tool(
            &rig,
            middle,
            "fleet_delegate",
            serde_json::json!({"harness": "acp", "prompt": "implicit ACP agent"}),
        )
        .await;
        assert!(!failed, "{choice:?}: {view}");
        let child = lineage_child(&view);
        let row = rig.kernel.sessions.get(child).await.unwrap();
        assert_eq!(row.harness.agent.as_deref(), Some("antigravity"));
        let opened = rig.opened.lock();
        let launch = opened
            .iter()
            .find(|launch| launch.session == child)
            .unwrap();
        assert_eq!(launch.endpoint.is_none(), row.endpoint.is_none());
        routes.push((choice, launch.endpoint.is_none()));
    }
    assert_eq!(
        routes,
        [(Some(false), false), (Some(true), true), (None, true)]
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_lineage_rechecks_a_spawn_queued_for_admission() {
    let rig = agy_lineage_rig(
        Limits {
            max_live_sessions: 2,
            ..Limits::default()
        },
        None,
    )
    .await;
    let (root, blocker) = hold_lineage_slot(&rig).await;
    let (failed, view) = lineage_tool(
        &rig,
        root,
        "fleet_delegate",
        serde_json::json!({"harness": "acp", "prompt": "wait for a live slot"}),
    )
    .await;
    assert!(!failed, "{view}");
    assert_eq!(view["waiting_on"], "max_live_sessions");
    let child = lineage_child(&view);
    rig.kernel
        .sessions
        .update_endpoint(root, None)
        .await
        .unwrap();
    rig.kernel.sessions.stop(blocker).await.unwrap();
    assert_lineage_native(&rig, child).await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_lineage_refuses_a_queued_endpoint_request_without_a_proxy_default() {
    let rig = agy_lineage_rig_with_routes(
        Limits {
            max_live_sessions: 2,
            ..Limits::default()
        },
        None,
        RoutingConfig::default(),
    )
    .await;
    let (root, blocker) = hold_lineage_slot(&rig).await;
    assert_eq!(stored_sign_in(&rig, root).await, Some(false));
    let (failed, view) = lineage_tool(
        &rig,
        root,
        "fleet_delegate",
        serde_json::json!({"harness": "acp", "prompt": "wait for a live slot", "endpoint": EndpointId::new()}),
    )
    .await;
    assert!(!failed, "{view}");
    assert_eq!(view["waiting_on"], "max_live_sessions");
    let child = lineage_child(&view);
    rig.kernel
        .sessions
        .update_endpoint(root, None)
        .await
        .unwrap();
    assert_eq!(stored_sign_in(&rig, root).await, Some(true));
    rig.kernel.sessions.stop(blocker).await.unwrap();

    let settled = settled_lineage_delegate(&rig, child).await;
    assert_eq!(settled.status, DelegationStatus::Failed, "{settled:?}");
    let reason = settled.reason.as_deref().unwrap();
    assert!(reason.starts_with("invalid_request:"), "{reason}");
    assert!(reason.contains("inherits native sign-in"), "{reason}");
    let row = rig.kernel.sessions.get(child).await.unwrap();
    assert_eq!((row.endpoint, row.native_sign_in), (None, Some(true)));
    assert!(
        !rig.opened
            .lock()
            .iter()
            .any(|launch| launch.session == child)
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_review_tree_queued_endpoint_refusal_records_native_choice() {
    let rig = agy_lineage_rig_with_routes(
        Limits {
            max_tree_concurrency: 1,
            ..Limits::default()
        },
        None,
        RoutingConfig::default(),
    )
    .await;
    let (root, blocker) = hold_lineage_slot(&rig).await;
    let args = serde_json::json!({"harness": "acp", "prompt": "Tree-queued task", "endpoint": EndpointId::new()});
    let (failed, view) = lineage_tool(&rig, root, "fleet_delegate", args.clone()).await;
    assert!(!failed, "{view}");
    assert_eq!(view["waiting_on"], "max_tree_concurrency");
    let child = lineage_child(&view);
    rig.kernel
        .sessions
        .update_endpoint(root, None)
        .await
        .unwrap();
    let (failed, view) = lineage_tool(&rig, root, "fleet_delegate", args).await;
    assert!(failed, "{view}");
    assert_eq!(view["error"]["code"], "invalid_request");
    assert!(view.get("delegate").is_none(), "{view}");
    let (failed, listing) =
        lineage_tool(&rig, root, "fleet_delegates", serde_json::json!({})).await;
    assert!(!failed, "{listing}");
    assert_eq!(
        listing["delegates"].as_array().unwrap().len(),
        2,
        "{listing}"
    );
    rig.kernel.sessions.stop(blocker).await.unwrap();
    let settled = settled_lineage_delegate(&rig, child).await;
    assert_eq!(settled.status, DelegationStatus::Failed);
    assert!(settled.reason.unwrap().starts_with("invalid_request:"));
    let row = rig.kernel.sessions.get(child).await.unwrap();
    assert_eq!((row.endpoint, row.native_sign_in), (None, Some(true)));
    assert!(
        !rig.opened
            .lock()
            .iter()
            .any(|launch| launch.session == child)
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn agy_review_delegate_replies_mark_only_unstarted_settings() {
    let gate = Arc::new(OpenGate::default());
    let rig = agy_lineage_rig(
        Limits {
            max_tree_concurrency: 1,
            ..Limits::default()
        },
        Some(Arc::clone(&gate)),
    )
    .await;
    let root = agy_lineage_root(&rig).await;
    let task = serde_json::json!({"harness": "acp", "prompt": "Wait for open"});
    let launch = lineage_tool(&rig, root, "fleet_delegate", task.clone());
    tokio::pin!(launch);
    tokio::select! {
        result = &mut launch => panic!("launch did not wait: {result:?}"),
        () = gate.entered.notified() => (),
    }
    let (failed, queued) = lineage_tool(&rig, root, "fleet_delegate", task).await;
    assert!(!failed, "{queued}");
    assert_eq!(queued["phase"], "queued");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(46)).await;
    let (failed, starting) = launch.await;
    tokio::time::resume();
    assert!(!failed, "{starting}");
    assert_eq!(starting["phase"], "starting");
    assert_eq!(
        (
            &queued["settings_provisional"],
            &starting["settings_provisional"]
        ),
        (&serde_json::json!(true), &serde_json::json!(true)),
        "queued: {queued}; starting: {starting}"
    );
    gate.release.notify_one();
    settled_lineage_delegate(&rig, lineage_child(&starting)).await;
    gate.entered.notified().await;
    gate.release.notify_one();
    settled_lineage_delegate(&rig, lineage_child(&queued)).await;
    crate::wait::wait_for("delegate slot released", || async {
        let stats = rig.kernel.broker.tree_stats(root);
        (stats.running == 0 && stats.queued == 0).then_some(())
    })
    .await;
    gate.release.notify_one();
    let (failed, running) = lineage_tool(
        &rig,
        root,
        "fleet_delegate",
        serde_json::json!({"harness": "acp", "prompt": "Start now"}),
    )
    .await;
    assert!(!failed, "{running}");
    assert_eq!(running["phase"], "running");
    assert!(running.get("settings_provisional").is_none(), "{running}");
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_review_queued_retunes_do_not_commit_an_unvalidated_pair() {
    let gate = Arc::new(OpenGate::default());
    let stub = Stub::start().await;
    let rig = agy_lineage_rig_with_gates(
        Limits {
            max_tree_concurrency: 1,
            ..Limits::default()
        },
        None,
        Some(Arc::clone(&gate)),
        agy_lineage_routes(&stub),
    )
    .await;
    let (root, blocker) = hold_lineage_slot(&rig).await;
    let (failed, view) = lineage_tool(
        &rig,
        root,
        "fleet_delegate",
        serde_json::json!({"harness": "acp", "prompt": "Edit while queued"}),
    )
    .await;
    assert!(!failed, "{view}");
    assert_eq!(view["phase"], "queued");
    let child = lineage_child(&view);
    let effort = lineage_tool(
        &rig,
        root,
        "fleet_delegate_message",
        serde_json::json!({"delegate": child, "message": "Set effort", "effort": "high"}),
    );
    tokio::pin!(effort);
    tokio::select! {
        result = &mut effort => panic!("effort did not wait for validation: {result:?}"),
        () = gate.entered.notified() => (),
    }
    let (failed, view) = lineage_tool(
        &rig,
        root,
        "fleet_delegate_message",
        serde_json::json!({"delegate": child, "message": "Set model", "model": "other-model"}),
    )
    .await;
    assert!(!failed, "{view}");
    assert_eq!(view["delivery"], "merged_into_queued_task");
    gate.release.notify_one();
    let (failed, view) = effort.await;
    assert!(failed, "{view}");
    assert_eq!(view["error"]["code"], "conflict");
    rig.kernel.sessions.stop(blocker).await.unwrap();
    let settled = settled_lineage_delegate(&rig, child).await;
    assert_eq!(settled.status, DelegationStatus::Completed, "{settled:?}");
    let row = rig.kernel.sessions.get(child).await.unwrap();
    assert_eq!(
        (row.model.as_deref(), row.reasoning_effort),
        (Some("other-model"), None)
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_review_shutdown_during_cold_route_wait_keeps_scheduled_send_pending() {
    let rig = agy_lineage_rig(Limits::default(), None).await;
    let root = agy_lineage_root(&rig).await;
    let mut request = create_req(rig.cwd.path());
    request.harness = HarnessRef::new(HarnessKind::Acp);
    let child = rig
        .kernel
        .sessions
        .create_child(&RequestCtx::internal(), root, request)
        .await
        .unwrap();
    assert!(child.endpoint.is_some());
    rig.kernel.sessions.park(child.id).await.unwrap();
    rig.kernel.sessions.park(root).await.unwrap();
    rig.opened.lock().clear();
    let (writing, release_write) = rig.kernel.sessions.endpoint_choice_write_pause().arm(root);
    let update = rig.kernel.sessions.update_endpoint(root, None);
    tokio::pin!(update);
    tokio::select! {
        result = &mut update => panic!("opt-out did not wait: {result:?}"),
        result = writing => result.unwrap(),
    }
    let ctx = RequestCtx::internal();
    let options = fleet_protocol::request::SendOptions::default();
    let (waiting, _release_cancelled) = rig.kernel.sessions.lineage_route_wait_pause().arm(root);
    let first = rig.kernel.sessions.send_turn_scheduled(
        &ctx,
        child.id,
        TurnInput::text("Cancel this delivery"),
        &options,
        fleet_core::event::Provenance::Human,
        TurnId::new(),
        None,
    );
    tokio::pin!(first);
    tokio::select! {
        result = &mut first => panic!("send did not wait: {result:?}"),
        result = waiting => result.unwrap(),
    }
    ctx.cancel.cancel();
    let cancelled = first.await.unwrap_err();
    assert!(cancelled.not_sent, "{cancelled:?}");
    assert!(!rig.kernel.is_shutting_down());

    let (waiting, _release_start) = rig.kernel.sessions.lineage_route_wait_pause().arm(root);
    let send = rig
        .kernel
        .scheduled
        .schedule(
            &RequestCtx::internal(),
            child.id,
            TurnInput::text("Keep this send pending"),
            options.clone(),
            fleet_core::Timestamp(fleet_core::Timestamp::now().as_millis() + 1_000),
            None,
        )
        .await
        .unwrap();
    rig.kernel.start_scheduled_sends();
    tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        rig.kernel.scheduled.get(send.id).await.unwrap().state,
        ScheduledState::Sending
    );
    rig.kernel.deps.shutdown.cancel();
    let current = crate::wait::wait_for("schedule settles after shutdown", || async {
        let current = rig.kernel.scheduled.get(send.id).await.unwrap();
        (current.state != ScheduledState::Sending).then_some(current)
    })
    .await;
    assert_eq!(current.state, ScheduledState::Pending, "{current:?}");
    assert!(current.turn.is_none());
    assert!(rig.opened.lock().is_empty());
    release_write.send(()).unwrap();
    update.await.unwrap();
    rig.kernel.shutdown().await;
    let restarted = Kernel::open(
        Paths::new(rig.home.path()),
        DaemonConfig::default(),
        DriverRegistry::new(),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let recovered = restarted.scheduled.get(send.id).await.unwrap();
    assert_eq!(recovered.state, ScheduledState::Pending);
    assert!(recovered.turn.is_none());
    restarted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_park_reply_allows_a_fork_of_settled_history() {
    use std::future::Future as _;
    use std::sync::mpsc;
    use std::task::{Context, Poll, Wake, Waker};

    const WAIT: Duration = Duration::from_secs(10);

    struct ParkReplyWake {
        ready: tokio::sync::Notify,
        release: Mutex<mpsc::Receiver<()>>,
        paused: AtomicBool,
    }

    impl Wake for ParkReplyWake {
        fn wake(self: Arc<Self>) {
            self.paused.store(true, Ordering::Release);
            self.ready.notify_one();
            let _ = self.release.lock().recv_timeout(WAIT);
            self.paused.store(false, Ordering::Release);
        }
    }

    let rig = rig(RoutingConfig::default()).await;
    let id = rig.create(|_| {}).await.unwrap().id;
    let turn = rig
        .kernel
        .sessions
        .send_turn(&RequestCtx::internal(), id, TurnInput::text("Fork source"))
        .await
        .unwrap();
    crate::wait::turn_ended(&rig.kernel, id, turn).await;

    let (slot_released, finish) = rig.kernel.sessions.slot_released_pause().arm(id);
    let (release, blocked) = mpsc::channel();
    let reply = Arc::new(ParkReplyWake {
        ready: tokio::sync::Notify::new(),
        release: Mutex::new(blocked),
        paused: AtomicBool::new(false),
    });
    let waker = Waker::from(Arc::clone(&reply));
    let park = rig.call(RequestBody::ParkSession { id });
    tokio::pin!(park);
    assert!(
        park.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    tokio::time::timeout(WAIT, slot_released)
        .await
        .unwrap()
        .unwrap();
    finish.send(()).unwrap();
    tokio::time::timeout(WAIT, reply.ready.notified())
        .await
        .unwrap();
    let parked = park.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    assert!(
        matches!(parked, Poll::Ready(Ok(ResponseBody::Ok))),
        "{parked:?}"
    );
    assert_eq!(
        rig.kernel.sessions.get(id).await.unwrap().state,
        SessionState::Parked
    );

    let fork = tokio::time::timeout(WAIT, rig.call(RequestBody::ForkSession { id })).await;
    let paused = reply.paused.load(Ordering::Acquire);
    release.send(()).unwrap();
    assert!(paused, "the park reply must still hold the actor");
    match fork.unwrap() {
        Ok(ResponseBody::Session(child)) => assert_ne!(child.id, id),
        result => panic!("fork after park did not succeed: {result:?}"),
    }
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_review_fork_uses_native_when_parked_source_changes_after_first_read() {
    let stub = Stub::start().await;
    let mut routes = agy_lineage_routes(&stub);
    routes.claude_account_proxy = Some("cpa".into());
    let rig = agy_lineage_rig_with_routes(Limits::default(), None, routes).await;
    let source = rig
        .kernel
        .sessions
        .get(agy_lineage_root(&rig).await)
        .await
        .unwrap();
    assert!(source.endpoint.is_some());
    settle_fork_source_turn(&rig, source.id).await;
    rig.kernel.sessions.park(source.id).await.unwrap();
    let (read, release) = rig.kernel.sessions.fork_held_pause().arm(source.id);
    let ctx = RequestCtx::internal();
    let fork = rig.kernel.sessions.fork(&ctx, source.id);
    tokio::pin!(fork);
    tokio::select! {
        result = &mut fork => panic!("fork did not wait: {result:?}"),
        result = read => result.unwrap(),
    }
    rig.call_as_person(RequestBody::UpdateSessionEndpoint {
        id: source.id,
        endpoint: None,
    })
    .await
    .unwrap();
    let native = rig.kernel.sessions.get(source.id).await.unwrap();
    assert_eq!((native.endpoint, native.native_sign_in), (None, Some(true)));
    release.send(()).unwrap();
    let fork = fork.await.unwrap();
    let endpoint = rig
        .opened
        .lock()
        .iter()
        .find(|open| open.session == fork.id)
        .unwrap()
        .endpoint
        .clone();
    assert!(endpoint.is_none(), "fork driver was opened on a proxy");
    assert_eq!((fork.endpoint, fork.native_sign_in), (None, Some(true)));
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_lineage_validates_queued_effort_against_the_new_choice() {
    let rig = agy_lineage_rig(
        Limits {
            max_tree_concurrency: 1,
            ..Limits::default()
        },
        None,
    )
    .await;
    let (root, blocker) = hold_lineage_slot(&rig).await;
    let (failed, view) = lineage_tool(
        &rig,
        root,
        "fleet_delegate",
        serde_json::json!({"harness": "acp", "prompt": "wait for a tree slot"}),
    )
    .await;
    assert!(!failed, "{view}");
    assert_eq!(view["waiting_on"], "max_tree_concurrency");
    let child = lineage_child(&view);
    for (effort, reject) in [("low", true), ("high", false)] {
        let (failed, view) = lineage_tool(
            &rig,
            root,
            "fleet_delegate_message",
            serde_json::json!({"delegate": child, "message": "think", "effort": effort}),
        )
        .await;
        assert_eq!(failed, reject, "routed {effort}: {view}");
    }
    rig.kernel
        .sessions
        .update_endpoint(root, None)
        .await
        .unwrap();
    for (effort, reject) in [("high", true), ("low", false)] {
        let (failed, view) = lineage_tool(
            &rig,
            root,
            "fleet_delegate_message",
            serde_json::json!({"delegate": child, "message": "think", "effort": effort}),
        )
        .await;
        assert_eq!(failed, reject, "{effort}: {view}");
        if reject {
            assert_eq!(view["error"]["code"], "invalid_request");
        } else {
            assert_eq!(view["delivery"], "merged_into_queued_task");
        }
    }
    rig.kernel.sessions.stop(blocker).await.unwrap();
    assert_lineage_native(&rig, child).await;
    let row = rig.kernel.sessions.get(child).await.unwrap();
    assert_eq!(row.reasoning_effort.as_deref(), Some("low"));
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_lineage_drops_only_inherited_settings_when_a_queued_spawn_switches_to_native() {
    let rig = agy_lineage_rig(
        Limits {
            max_tree_concurrency: 1,
            ..Limits::default()
        },
        None,
    )
    .await;
    let (root, parent) = routed_lineage_parent(
        &rig,
        "Hold slot\n!ask [{\"id\":\"gate\",\"prompt\":\"Continue?\",\"input\":{\"kind\":\"text\"}}]",
    ).await;

    let mut children = Vec::new();
    for model in [None, Some("synthetic-model")] {
        let (failed, view) = lineage_tool(
            &rig,
            parent,
            "fleet_delegate",
            serde_json::json!({"prompt": "Wait for a tree slot", "model": model}),
        )
        .await;
        assert!(!failed, "{view}");
        assert_eq!(view["waiting_on"], "max_tree_concurrency");
        assert_eq!(view["model"], "synthetic-model");
        assert_eq!(view["reasoning_effort"], "high");
        assert!(view["note"].as_str().unwrap().contains("provisional"));
        children.push(lineage_child(&view));
    }
    rig.kernel
        .sessions
        .update_endpoint(root, None)
        .await
        .unwrap();
    let (failed, view) = lineage_tool(
        &rig,
        parent,
        "fleet_delegate_message",
        serde_json::json!({"delegate": children[1], "message": "think", "effort": "low"}),
    )
    .await;
    assert!(!failed, "{view}");
    let request = crate::wait::wait_for("proxy parent's held question", || async {
        rig.kernel
            .sessions
            .detail(parent)
            .await
            .unwrap()
            .pending_approvals
            .into_iter()
            .next()
    })
    .await;
    rig.kernel
        .sessions
        .respond(
            parent,
            request.id,
            fleet_core::event::Decision::Answers {
                answers: vec![fleet_core::question::Answer {
                    question: "gate".into(),
                    reply: fleet_core::question::Reply::text("continue"),
                }],
            },
        )
        .await
        .unwrap();

    for (child, model, effort) in [
        (children[0], None, None),
        (children[1], Some("synthetic-model"), Some("low")),
    ] {
        assert_lineage_native(&rig, child).await;
        let row = rig.kernel.sessions.get(child).await.unwrap();
        assert_eq!(row.model.as_deref(), model);
        assert_eq!(row.reasoning_effort.as_deref(), effort);
    }
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_lineage_rechecks_prepared_cold_reopens() {
    let rig = agy_lineage_rig(Limits::default(), None).await;
    let root = agy_lineage_root(&rig).await;
    let mut request = create_req(rig.cwd.path());
    request.harness = HarnessRef::new(HarnessKind::Acp);
    let child = rig
        .kernel
        .sessions
        .create_child(&RequestCtx::internal(), root, request)
        .await
        .unwrap();
    assert!(child.endpoint.is_some());
    rig.kernel.sessions.park(child.id).await.unwrap();
    rig.kernel.sessions.park(root).await.unwrap();
    rig.opened.lock().clear();
    let (prepared, release) = rig.kernel.sessions.reopen_prepared_pause().arm(child.id);
    let reopen = rig.call(RequestBody::ResumeSession {
        id: child.id,
        scope: StopScope::Session,
    });
    tokio::pin!(reopen);
    tokio::select! {
        result = &mut reopen => panic!("reopened before the pause: {result:?}"),
        result = prepared => result.unwrap(),
    }
    rig.kernel
        .sessions
        .update_endpoint(root, None)
        .await
        .unwrap();
    release.send(()).unwrap();
    let error = reopen
        .await
        .expect_err("the proxy conversation must not reopen");
    assert_eq!(error.code, ErrorCode::Unsupported);
    assert!(rig.opened.lock().is_empty());
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_lineage_orders_opt_out_commit_with_an_in_progress_driver_open() {
    let gate = Arc::new(OpenGate::default());
    let rig = agy_lineage_rig(Limits::default(), Some(Arc::clone(&gate))).await;
    let root = agy_lineage_root(&rig).await;
    let launch = lineage_tool(
        &rig,
        root,
        "fleet_delegate",
        serde_json::json!({"harness": "acp", "prompt": "driver open waits"}),
    );
    tokio::pin!(launch);
    tokio::select! {
        result = &mut launch => panic!("launch returned before the gate: {result:?}"),
        () = gate.entered.notified() => {},
    }
    let update = rig.kernel.sessions.update_endpoint(root, None);
    tokio::pin!(update);
    let (waiting, release_commit) = rig.kernel.sessions.lineage_route_wait_pause().arm(root);
    tokio::select! {
        result = &mut update => panic!("opt-out committed during driver open: {result:?}"),
        result = waiting => result.unwrap(),
    }
    assert_eq!(stored_sign_in(&rig, root).await, Some(false));
    gate.release.notify_one();
    release_commit.send(()).unwrap();
    assert_eq!(update.await.unwrap().native_sign_in, Some(true));
    let (failed, view) = launch.await;
    assert!(!failed, "{view}");
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_lineage_waiting_driver_open_uses_the_committed_opt_out() {
    agy_waiting_for_opt_out(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn required_proxy_refuses_late_lineage_opt_out() {
    agy_waiting_for_opt_out(true).await;
}

async fn agy_waiting_for_opt_out(required: bool) {
    let stub = Stub::start().await;
    let flag = Arc::new(AtomicBool::new(false));
    let rig = agy_lineage_rig_with_requirement(
        Limits::default(),
        None,
        None,
        agy_lineage_routes(&stub),
        Arc::clone(&flag),
    )
    .await;
    let (root, parent) = routed_lineage_parent(&rig, "Proxy parent").await;
    flag.store(required, Ordering::Relaxed);
    let open_count = rig.opened.lock().len();
    let (writing, release_write) = rig.kernel.sessions.endpoint_choice_write_pause().arm(root);
    let update = rig.kernel.sessions.update_endpoint(root, None);
    tokio::pin!(update);
    tokio::select! {
        result = &mut update => panic!("opt-out returned before the write: {result:?}"),
        result = writing => result.unwrap(),
    }

    let (waiting, release_start) = rig.kernel.sessions.lineage_route_wait_pause().arm(root);
    let launch = lineage_tool(
        &rig,
        parent,
        "fleet_delegate",
        serde_json::json!({"prompt": "Driver open waits for the choice"}),
    );
    tokio::pin!(launch);
    tokio::select! {
        result = &mut launch => panic!("launch did not wait for the opt-out: {result:?}"),
        result = waiting => result.unwrap(),
    }
    assert_eq!(stored_sign_in(&rig, root).await, Some(false));
    let (failed, listing) =
        lineage_tool(&rig, parent, "fleet_delegates", serde_json::json!({})).await;
    assert!(!failed, "{listing}");
    let starting = &listing["delegates"][0];
    let child = lineage_child(starting);
    let (failed, output) = lineage_tool(
        &rig,
        parent,
        "fleet_delegate_output",
        serde_json::json!({"delegate": child}),
    )
    .await;
    assert!(!failed, "{output}");
    for view in [starting, &output] {
        assert_eq!(view["model"], "synthetic-model", "{view}");
        assert_eq!(view["reasoning_effort"], "high", "{view}");
        assert_eq!(view["settings_provisional"], true, "{view}");
    }
    release_write.send(()).unwrap();
    assert_eq!(update.await.unwrap().native_sign_in, Some(true));
    assert_eq!(stored_sign_in(&rig, root).await, Some(true));
    release_start.send(()).unwrap();

    let (failed, view) = launch.await;
    if required {
        assert!(failed, "{view}");
        assert_eq!(rig.opened.lock().len(), open_count);
        rig.kernel.shutdown().await;
        return;
    }
    assert!(!failed, "{view}");
    let child = lineage_child(&view);
    assert_lineage_native(&rig, child).await;
    let row = rig.kernel.sessions.get(child).await.unwrap();
    assert_eq!((row.model, row.reasoning_effort), (None, None));
    assert_eq!(view["phase"], "running", "{view}");
    assert!(view.get("model").is_none(), "{view}");
    assert!(view.get("reasoning_effort").is_none(), "{view}");
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_lineage_stopping_during_the_route_wait_never_opens_or_sends() {
    let rig = agy_lineage_rig(Limits::default(), None).await;
    let root = agy_lineage_root(&rig).await;
    let (writing, release_write) = rig.kernel.sessions.endpoint_choice_write_pause().arm(root);
    let update = rig.kernel.sessions.update_endpoint(root, None);
    tokio::pin!(update);
    tokio::select! {
        result = &mut update => panic!("opt-out did not wait: {result:?}"),
        result = writing => result.unwrap(),
    }
    let (waiting, release_start) = rig.kernel.sessions.lineage_route_wait_pause().arm(root);
    let launch = lineage_tool(
        &rig,
        root,
        "fleet_delegate",
        serde_json::json!({"harness": "acp", "prompt": "Not sent"}),
    );
    tokio::pin!(launch);
    tokio::select! {
        result = &mut launch => panic!("launch did not wait: {result:?}"),
        result = waiting => result.unwrap(),
    }
    let (failed, listing) =
        lineage_tool(&rig, root, "fleet_delegates", serde_json::json!({})).await;
    assert!(!failed, "{listing}");
    let child = lineage_child(&listing["delegates"][0]);
    let (failed, stop) = lineage_tool(
        &rig,
        root,
        "fleet_delegate_stop",
        serde_json::json!({"delegate": child}),
    )
    .await;
    assert!(!failed, "{stop}");
    assert_eq!(stop["stopped"], true, "{stop}");
    let (failed, refused) = tokio::time::timeout(Duration::from_secs(8), launch)
        .await
        .expect("stop must end the start while the writer still holds the route permit");
    assert!(failed, "{refused}");
    let _ = release_start.send(());
    release_write.send(()).unwrap();
    update.await.unwrap();
    let settled = settled_lineage_delegate(&rig, child).await;
    assert_eq!(settled.status, DelegationStatus::Stopped);
    assert!(rig.opened.lock().iter().all(|open| open.session != child));
    assert!(
        rig.kernel
            .sessions
            .get(child)
            .await
            .unwrap()
            .last_turn
            .is_none()
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_lineage_route_wait_does_not_hold_the_global_starting_slot() {
    let rig = agy_lineage_rig(
        Limits {
            max_starting: 1,
            ..Limits::default()
        },
        None,
    )
    .await;
    let root = agy_lineage_root(&rig).await;
    let other_root = agy_lineage_root(&rig).await;
    let (writing, release_write) = rig.kernel.sessions.endpoint_choice_write_pause().arm(root);
    let update = rig.kernel.sessions.update_endpoint(root, None);
    tokio::pin!(update);
    tokio::select! {
        result = &mut update => panic!("opt-out did not wait: {result:?}"),
        result = writing => result.unwrap(),
    }
    let (waiting, release_start) = rig.kernel.sessions.lineage_route_wait_pause().arm(root);
    let launch = lineage_tool(
        &rig,
        root,
        "fleet_delegate",
        serde_json::json!({"harness": "acp", "prompt": "Wait for route"}),
    );
    tokio::pin!(launch);
    tokio::select! {
        result = &mut launch => panic!("launch did not wait: {result:?}"),
        result = waiting => result.unwrap(),
    }
    let (failed, other) = tokio::time::timeout(
        Duration::from_secs(8),
        lineage_tool(
            &rig,
            other_root,
            "fleet_delegate",
            serde_json::json!({"harness": "acp", "prompt": "Different tree"}),
        ),
    )
    .await
    .expect("another tree must start while the writer still holds the first tree's permit");
    assert!(!failed, "{other}");
    assert_eq!(other["phase"], "running", "{other}");
    assert!(
        rig.opened
            .lock()
            .iter()
            .any(|open| open.session == lineage_child(&other))
    );
    assert_eq!(stored_sign_in(&rig, root).await, Some(false));
    release_write.send(()).unwrap();
    update.await.unwrap();
    release_start.send(()).unwrap();
    let (failed, child) = launch.await;
    assert!(!failed, "{child}");
    assert_lineage_native(&rig, lineage_child(&child)).await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agy_fork_uses_the_native_choice_instead_of_the_proxy_default_or_a_stale_route() {
    let rig = agy_lineage_rig(Limits::default(), None).await;
    let routed = rig
        .create(|req| req.harness = HarnessRef::new(HarnessKind::Acp))
        .await
        .unwrap();
    assert!(routed.endpoint.is_some());
    let native = rig
        .create(|req| {
            req.harness = HarnessRef::new(HarnessKind::Acp);
            req.no_endpoint = true;
        })
        .await
        .unwrap();
    settle_fork_source_turn(&rig, native.id).await;
    for stale in [false, true] {
        if stale {
            rig.kernel.sessions.park(native.id).await.unwrap();
            let mut source = rig.kernel.sessions.get(native.id).await.unwrap();
            source.endpoint = routed.endpoint;
            assert_eq!(source.native_sign_in, Some(true));
            rig.kernel
                .deps
                .store
                .write(fleet_store::WriteCmd::UpsertSession(source))
                .await
                .unwrap();
        }
        let fork = rig
            .kernel
            .sessions
            .fork(&RequestCtx::internal(), native.id)
            .await
            .unwrap();
        assert_eq!(fork.root, fork.id);
        assert_eq!(
            (fork.endpoint, fork.native_sign_in),
            (None, Some(true)),
            "stale route: {stale}"
        );
        let opened = rig.opened.lock();
        let launch = opened.iter().find(|open| open.session == fork.id).unwrap();
        assert!(launch.endpoint.is_none());
    }
    rig.kernel.shutdown().await;
}

async fn settle_fork_source_turn(rig: &Rig, session: SessionId) {
    let mut events = rig.subscribe();
    let turn = rig
        .kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            session,
            TurnInput::text("Fork source"),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(delivery) = events.next().await {
            if let Delivery::Event(envelope) = delivery
                && let fleet_protocol::event::EventBody::Session { event, .. } = &*envelope.body
                && event.session == session
                && matches!(event.kind, EventKind::TurnEnded { turn: ended, .. } if ended == turn)
            {
                return;
            }
        }
        panic!("the session event stream closed before the turn settled");
    })
    .await
    .expect("the fork source turn settles");
}

async fn agy_lineage_rig(limits: Limits, gate: Option<Arc<OpenGate>>) -> Rig {
    let stub = Stub::start().await;
    agy_lineage_rig_with_routes(limits, gate, agy_lineage_routes(&stub)).await
}

fn agy_lineage_routes(stub: &Stub) -> RoutingConfig {
    RoutingConfig {
        account_proxies: vec![proxy(stub, true)],
        antigravity_account_proxy: Some("cpa".into()),
        ..RoutingConfig::default()
    }
}

async fn agy_lineage_rig_with_routes(
    limits: Limits,
    gate: Option<Arc<OpenGate>>,
    routes: RoutingConfig,
) -> Rig {
    agy_lineage_rig_with_gates(limits, gate, None, routes).await
}

async fn agy_lineage_rig_with_gates(
    limits: Limits,
    open_gate: Option<Arc<OpenGate>>,
    model_gate: Option<Arc<OpenGate>>,
    routes: RoutingConfig,
) -> Rig {
    agy_lineage_rig_with_requirement(limits, open_gate, model_gate, routes, Arc::default()).await
}

async fn agy_lineage_rig_with_requirement(
    limits: Limits,
    open_gate: Option<Arc<OpenGate>>,
    model_gate: Option<Arc<OpenGate>>,
    routes: RoutingConfig,
    require_proxy: Arc<AtomicBool>,
) -> Rig {
    let home = TempDir::new().unwrap();
    let opened = Arc::new(Mutex::new(Vec::new()));
    let drivers = DriverRegistry::new()
        .with(Arc::new(Recorder {
            kind: Some(HarnessKind::Acp),
            default_antigravity: Arc::new(AtomicBool::new(true)),
            require_proxy,
            lineage_open_gate: open_gate,
            lineage_model_gate: model_gate,
            opened: Arc::clone(&opened),
            ..Recorder::default()
        }))
        .with(Arc::new(Recorder {
            kind: Some(HarnessKind::Claude),
            opened: Arc::clone(&opened),
            ..Recorder::default()
        }));
    let kernel = Kernel::open_with(
        Paths::new(home.path()),
        DaemonConfig {
            limits: limits.into(),
            ..DaemonConfig::default()
        },
        drivers,
        Supervisor::new(),
        routes,
    )
    .await
    .unwrap();
    Rig {
        kernel,
        opened,
        home,
        cwd: TempDir::new().unwrap(),
    }
}

async fn agy_lineage_root(rig: &Rig) -> SessionId {
    rig.create(|request| request.harness = HarnessRef::new(HarnessKind::Claude))
        .await
        .unwrap()
        .id
}

async fn routed_lineage_parent(rig: &Rig, prompt: &str) -> (SessionId, SessionId) {
    let root = agy_lineage_root(rig).await;
    let (failed, view) = lineage_tool(
        rig,
        root,
        "fleet_delegate",
        serde_json::json!({"harness": "acp", "model": "synthetic-model", "effort": "high", "prompt": prompt}),
    ).await;
    assert!(!failed, "{view}");
    assert_eq!(view["model"], "synthetic-model");
    assert_eq!(view["reasoning_effort"], "high");
    let parent = lineage_child(&view);
    let row = rig.kernel.sessions.get(parent).await.unwrap();
    assert!(row.endpoint.is_some());
    assert_eq!(row.model.as_deref(), Some("synthetic-model"));
    assert_eq!(row.reasoning_effort.as_deref(), Some("high"));
    (root, parent)
}

async fn hold_lineage_slot(rig: &Rig) -> (SessionId, SessionId) {
    let root = agy_lineage_root(rig).await;
    let (failed, view) = lineage_tool(
        rig,
        root,
        "fleet_delegate",
        serde_json::json!({"prompt": "Hold slot\n!ask [{\"id\":\"gate\",\"prompt\":\"Continue?\",\"input\":{\"kind\":\"text\"}}]"}),
    )
    .await;
    assert!(!failed, "{view}");
    (root, lineage_child(&view))
}

async fn lineage_tool(
    rig: &Rig,
    caller: SessionId,
    name: &str,
    args: serde_json::Value,
) -> (bool, serde_json::Value) {
    let result = rig
        .kernel
        .broker
        .tool_host(caller)
        .call(fleet_harness::ToolCallCtx::default(), name, args)
        .await;
    (result.is_error, serde_json::from_str(&result.text).unwrap())
}

fn lineage_child(view: &serde_json::Value) -> SessionId {
    view["delegate"]
        .as_str()
        .unwrap_or_else(|| panic!("{view}"))
        .parse()
        .unwrap()
}

async fn settled_lineage_delegate(rig: &Rig, child: SessionId) -> Delegation {
    crate::wait::wait_for("delegate settled", || async {
        rig.kernel
            .deps
            .store
            .read(move |conn| fleet_store::delegations::get(conn, child))
            .await
            .unwrap()
            .filter(|row| row.status.is_terminal())
    })
    .await
}

async fn assert_lineage_native(rig: &Rig, child: SessionId) {
    let settled = settled_lineage_delegate(rig, child).await;
    assert_eq!(settled.status, DelegationStatus::Completed, "{settled:?}");
    let row = rig.kernel.sessions.get(child).await.unwrap();
    assert_eq!((row.endpoint, row.native_sign_in), (None, Some(true)));
    let opened = rig.opened.lock();
    let launch = opened
        .iter()
        .find(|launch| launch.session == child)
        .unwrap();
    assert!(launch.endpoint.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gemini_and_native_antigravity_cannot_switch_auth_homes() {
    let stub = Stub::start().await;
    let rig = rig_with_config(
        RoutingConfig {
            account_proxies: vec![proxy(&stub, true)],
            antigravity_account_proxy: Some("cpa".into()),
            ..RoutingConfig::default()
        },
        Recorder {
            kind: Some(HarnessKind::Acp),
            default_antigravity: Arc::new(AtomicBool::new(true)),
            ..Recorder::default()
        },
        DaemonConfig {
            agent_env: vec![("CARGO_BUILD_JOBS".into(), Some("8".into()))],
            ..DaemonConfig::default()
        },
    )
    .await;
    let gemini = Some(fleet_daemon::endpoints::config_profile_id("cpa-gemini"));
    let ResponseBody::Endpoints(profiles) = rig.call(RequestBody::ListEndpoints).await.unwrap()
    else {
        panic!("expected endpoint profiles");
    };
    assert!(profiles.iter().any(|info| {
        Some(info.profile.id) == gemini
            && info
                .default_for_agents
                .contains(&HarnessRef::new(HarnessKind::Acp))
    }));
    let home_chain = std::env::join_paths(rig.kernel.deps.credentials.agent_homes()).unwrap();
    let expected_env = [
        ("CARGO_BUILD_JOBS".into(), Some("8".into())),
        (SESSION_CREDENTIAL_ENV.into(), None),
        (SESSION_ID_ENV.into(), None),
        (
            SESSION_HOME_ENV.into(),
            Some(home_chain.into_string().unwrap()),
        ),
    ];
    for (opt_out, initial, target) in [(true, None, gemini), (false, gemini, None)] {
        let session = rig
            .create(|request| {
                request.harness.kind = HarnessKind::Acp;
                request.no_endpoint = opt_out;
            })
            .await
            .unwrap();
        assert_eq!(session.endpoint, initial);
        if opt_out {
            assert_eq!(
                rig.last_open().native_antigravity_env.as_deref(),
                Some(expected_env.as_slice())
            );
        }
        let refused = rig
            .call_as_person(RequestBody::UpdateSessionEndpoint {
                id: session.id,
                endpoint: target,
            })
            .await
            .unwrap_err();
        assert_eq!(refused.code, ErrorCode::Unsupported);
        assert!(refused.message.contains("separate homes"));
        assert_eq!(
            rig.kernel.sessions.get(session.id).await.unwrap().endpoint,
            initial
        );
    }
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn routed_bearer_collision_claude() {
    routed_bearer_collision(HarnessKind::Claude).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn routed_bearer_collision_claude_acp() {
    routed_bearer_collision(HarnessKind::Acp).await;
}

async fn routed_bearer_collision(kind: HarnessKind) {
    let home = TempDir::new().unwrap();
    if std::env::var(BEARER_SOURCE).as_deref() != Ok("synthetic-upstream") {
        let status = tokio::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(std::thread::current().name().unwrap())
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", home.path())
            .env(BEARER_SOURCE, "synthetic-upstream")
            .status()
            .await
            .unwrap();
        assert!(status.success());
        return;
    }
    let binary = home.path().join("synthetic-recorder");
    std::fs::write(&binary, r#"#!/bin/sh
if [ "${ANTHROPIC_FLEET_TEST_SYNTHETIC_BEARER:-}" = synthetic-upstream ]; then
    printf 'inherited%s' "${FLEET_TEST_SYNTHETIC_EXPECTED:+-on-route}"
elif [ -z "${ANTHROPIC_FLEET_TEST_SYNTHETIC_BEARER+x}" ] && [ -n "${FLEET_TEST_SYNTHETIC_EXPECTED:-}" ] && [ "${ANTHROPIC_AUTH_TOKEN:-}" = "$FLEET_TEST_SYNTHETIC_EXPECTED" ]; then
    printf match
else
    printf missing
fi > "$0.seen"
"#).unwrap();
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
    let probe: Arc<dyn HarnessDriver> = match kind {
        HarnessKind::Claude => Arc::new(fleet_harness_claude::ClaudeDriver::new(
            fleet_harness_claude::ClaudeConfig {
                binary,
                ..Default::default()
            },
            Supervisor::new(),
        )),
        HarnessKind::Acp => Arc::new(fleet_harness_acp::AcpDriver::new(
            fleet_harness_acp::AcpDriverConfig::new()
                .agent(
                    AcpAgentConfig::new("synthetic", binary)
                        .inherit_env(fleet_harness_acp::CLAUDE_ACP_INHERIT.iter().copied())
                        .endpoint_mapping(fleet_harness_acp::EndpointEnvMapping::Claude),
                )
                .default_agent("synthetic"),
        )),
        _ => unreachable!(),
    };
    let rig = rig_with_recorder(
        RoutingConfig::default(),
        Recorder {
            kind: Some(kind),
            bearer_probe: Some(probe.clone()),
            ..Default::default()
        },
    )
    .await;
    let seen = home.path().join("synthetic-recorder.seen");
    if kind == HarnessKind::Acp {
        assert!(
            rig.create(|request| {
                request.harness.kind = kind;
                request.no_endpoint = true;
            })
            .await
            .is_err()
        );
        assert_eq!(std::fs::read_to_string(&seen).unwrap(), "inherited");
    }
    let endpoint = rig
        .kernel
        .deps
        .endpoints
        .put(EndpointProfile {
            auth: EndpointAuth::Bearer {
                secret: SecretRef(format!("env:{BEARER_SOURCE}").into()),
            },
            ..profile(
                "synthetic-route",
                "http://127.0.0.1:9",
                EndpointVia::Gateway,
            )
        })
        .await
        .unwrap();
    assert!(
        rig.create(|request| {
            request.harness.kind = kind;
            request.endpoint = Some(endpoint.profile.id);
        })
        .await
        .is_err()
    );
    probe.shutdown().await;
    rig.kernel.shutdown().await;
    assert_eq!(std::fs::read_to_string(seen).unwrap(), "match");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gemini_launch_removes_the_environment_credential_source() {
    const ENV_NAME: &str = ROUTED_SOURCE;
    const FAKE_KEY: &str = "obvious-fake-gemini-key";
    if std::env::var(ENV_NAME).as_deref() != Ok(FAKE_KEY) {
        let child = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "endpoints::gemini_launch_removes_the_environment_credential_source",
            ])
            .env(ENV_NAME, FAKE_KEY)
            .output()
            .await
            .unwrap();
        assert!(
            child.status.success(),
            "credential fixture subprocess failed"
        );
        return;
    }
    let rig = rig_with_config(
        RoutingConfig::default(),
        Recorder {
            kind: Some(HarnessKind::Acp),
            ..Recorder::default()
        },
        DaemonConfig {
            agent_env: vec![(ENV_NAME.into(), Some("synthetic-session-literal".into()))],
            ..DaemonConfig::default()
        },
    )
    .await;
    let endpoint = rig
        .kernel
        .deps
        .endpoints
        .put(EndpointProfile {
            api: EndpointApi::Gemini,
            auth: EndpointAuth::Bearer {
                secret: SecretRef(format!("env:{ENV_NAME}").into()),
            },
            ..profile(
                "env-gemini",
                "https://gemini.example.test",
                EndpointVia::Gateway,
            )
        })
        .await
        .unwrap();
    let session = rig
        .create(|request| {
            request.harness = HarnessRef {
                kind: HarnessKind::Acp,
                agent: Some("antigravity".into()),
            };
            request.endpoint = Some(endpoint.profile.id);
        })
        .await
        .unwrap();
    let assert_launch = |opened: Opened| {
        assert!(
            opened.routed_source_filtered,
            "inherited source must be filtered"
        );
        assert!(
            opened.routed_literal_present,
            "explicit routed assignment must survive"
        );
    };
    assert_launch(rig.last_open());
    settle_fork_source_turn(&rig, session.id).await;
    let fork = rig
        .kernel
        .sessions
        .fork(&RequestCtx::internal(), session.id)
        .await
        .unwrap();
    let child = rig.last_open();
    assert_eq!(child.session, fork.id);
    assert_launch(child);
    rig.kernel.sessions.park(session.id).await.unwrap();
    rig.kernel
        .sessions
        .resume(
            &RequestCtx::internal(),
            session.id,
            fleet_protocol::request::StopScope::Session,
        )
        .await
        .unwrap();
    assert_launch(rig.last_open());
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gemini_resume_refuses_direct_credentials_for_a_resolved_antigravity_agent() {
    let recorder = Recorder {
        kind: Some(HarnessKind::Acp),
        ..Recorder::default()
    };
    let default_antigravity = Arc::clone(&recorder.default_antigravity);
    let rig = rig_with_recorder(RoutingConfig::default(), recorder).await;
    let direct = EndpointProfile {
        api: EndpointApi::Gemini,
        auth: EndpointAuth::Bearer {
            secret: key_file(rig.home.path(), "synthetic-upstream-key"),
        },
        ..profile(
            "direct-gemini",
            "https://gemini.example.test",
            EndpointVia::Direct,
        )
    };
    let endpoint = rig.kernel.deps.endpoints.put(direct).await.unwrap();
    let session = rig
        .create(|request| {
            request.harness = HarnessRef::new(HarnessKind::Acp);
            request.endpoint = Some(endpoint.profile.id);
        })
        .await
        .unwrap();
    assert_eq!(session.harness.agent, None);
    rig.kernel.sessions.park(session.id).await.unwrap();
    let opens = rig.opened.lock().len();
    default_antigravity.store(true, Ordering::Relaxed);
    let create_error = rig
        .create(|request| {
            request.harness = HarnessRef::new(HarnessKind::Acp);
            request.endpoint = Some(endpoint.profile.id);
        })
        .await
        .unwrap_err();
    assert_eq!(create_error.code, ErrorCode::InvalidRequest);
    assert!(create_error.message.contains("require gateway routing"));
    let result = rig
        .kernel
        .sessions
        .resume(
            &RequestCtx::internal(),
            session.id,
            fleet_protocol::request::StopScope::Session,
        )
        .await;
    assert_eq!(
        rig.opened.lock().len(),
        opens,
        "a refused route must not open the harness"
    );
    let error = result.unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidRequest);
    assert!(error.message.contains("require gateway routing"));
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gemini_usage_stop_uses_the_confirmed_model() {
    let stub = Stub::start().await;
    let rig = rig_with_recorder(
        RoutingConfig {
            account_proxies: vec![proxy(&stub, true)],
            antigravity_account_proxy: Some("cpa".into()),
            ..RoutingConfig::default()
        },
        Recorder {
            kind: Some(HarnessKind::Acp),
            applied_model: Some("models/canonical-model"),
            routed_model: true,
            inner: FakeDriver::new(fleet_harness::fake::FakeConfig {
                steer: true,
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await;
    let now = fleet_core::Timestamp::now().as_millis() / 1000;
    let mut events = rig.subscribe();
    let session = rig
        .create(|request| {
            request.harness.kind = HarnessKind::Acp;
            request.harness.agent = Some("antigravity".into());
            request.model = Some("friendly alias".into());
            request.initial_prompt = Some(fleet_core::event::TurnInput::text(format!(
                "!wait\n!limit 100 {}\n!fail synthetic limit",
                now + 7200
            )));
        })
        .await
        .unwrap();
    let route = rig.last_open().endpoint.unwrap();
    let turn = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(Delivery::Event(event)) = events.next().await
                && let fleet_protocol::EventBody::Session { event, .. } = &*event.body
                && event.session == session.id
                && let fleet_core::EventKind::TurnStarted { turn, .. } = event.kind
            {
                break turn;
            }
        }
    })
    .await
    .unwrap();
    for (model, seconds) in [("canonical-model", 3600), ("title-model", 240)] {
        stub.replies.lock().push_back(Canned {
            body: format!(r#"{{"error":{{"code":"model_cooldown","reset_seconds":{seconds}}}}}"#),
            ..Canned::new(429, "20261119120000-aa-cooldown")
        });
        assert_eq!(
            harness_post(
                &route,
                &format!("/v1beta/models/{model}:streamGenerateContent"),
                &[]
            )
            .await
            .status,
            429
        );
    }
    rig.call(RequestBody::Steer {
        session: session.id,
        input: fleet_core::event::TurnInput::text("continue"),
        source_label: None,
    })
    .await
    .unwrap();
    crate::wait::turn_ended(&rig.kernel, session.id, turn).await;
    eventually("Gemini usage-limit stop", async || {
        rig.kernel
            .sessions
            .get(session.id)
            .await
            .unwrap()
            .interrupted
            .is_some()
    })
    .await;
    let stop = rig
        .kernel
        .sessions
        .get(session.id)
        .await
        .unwrap()
        .interrupted
        .unwrap()
        .limit
        .unwrap();
    let reset = stop.resets_at.unwrap();
    assert!(
        (now + 3600..now + 3660).contains(&reset),
        "expected the confirmed model's reset, got {} seconds",
        reset - now
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn account_proxy_429_sets_the_usage_stop_and_reset_based_retry() {
    let stub = Stub::start().await;
    let clock = ManualClock::new(fleet_core::Timestamp(1_700_000_000_000));
    let recorder = Recorder {
        kind: Some(HarnessKind::Fake),
        ..Recorder::default()
    };
    let opened = Arc::clone(&recorder.opened);
    let home = TempDir::new().unwrap();
    let kernel = Kernel::open_with_routing_and_clock(
        Paths::new(home.path()),
        DaemonConfig::default(),
        DriverRegistry::new().with(Arc::new(recorder)),
        Supervisor::new(),
        RoutingConfig {
            account_proxies: vec![proxy(&stub, true)],
            claude_account_proxy: Some("cpa".into()),
            ..RoutingConfig::default()
        },
        clock.clone(),
    )
    .await
    .expect("kernel opens");
    kernel.deps.usage_resume.set(Some(true)).await.unwrap();
    let rig = Rig {
        kernel,
        opened,
        home,
        cwd: TempDir::new().unwrap(),
    };
    let mut events = rig.subscribe();
    let resets_at = 1_700_003_600;
    let harness_resets_at = 1_700_007_200;
    let session = rig
        .create(|request| {
            request.harness.agent = Some("fake:steer=1".into());
            request.endpoint = Some(fleet_daemon::endpoints::config_profile_id("cpa-claude"));
            request.initial_prompt = Some(fleet_core::event::TurnInput::text(format!(
                "!wait\n!limit 100 {harness_resets_at}\n!fail synthetic account limit"
            )));
        })
        .await
        .unwrap();
    let endpoint = rig.last_open().endpoint.expect("account proxy route");
    let turn_started = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let Some(Delivery::Event(event)) = events.next().await else {
                continue;
            };
            if let fleet_protocol::EventBody::Session {
                event: session_event,
                ..
            } = &*event.body
                && session_event.session == session.id
                && let fleet_core::EventKind::TurnStarted { turn, .. } = &session_event.kind
            {
                break *turn;
            }
        }
    })
    .await
    .expect("the initial turn started");
    let turn_started_at = Instant::now();

    stub.reply_with_headers(
        429,
        "20261119120000-aa-test1",
        &[
            ("anthropic-ratelimit-unified-status", "rejected"),
            ("anthropic-ratelimit-unified-reset", "1700003600"),
        ],
    );
    let response = harness_post(&endpoint, "/v1/messages", &[]).await;
    assert_eq!(response.status, 429);
    assert_eq!(
        rig.kernel.deps.endpoints.usage_limit_evidence(
            session.id,
            Some(turn_started_at),
            None,
            None,
            None,
        ),
        (Some(resets_at), UsageLimitKind::Account, false),
        "the gateway observer captures 429 evidence before attribution delivery"
    );
    assert_eq!(
        rig.kernel.deps.endpoints.usage_limit_evidence(
            session.id,
            Some(Instant::now() + Duration::from_secs(3600)),
            None,
            None,
            None,
        ),
        (None, UsageLimitKind::Unknown, false),
        "a capture from before the turn start is stale"
    );

    assert!(matches!(
        rig.call(RequestBody::Steer {
            session: session.id,
            input: fleet_core::event::TurnInput::text("continue"),
            source_label: None,
        })
        .await
        .unwrap(),
        ResponseBody::Ok
    ));
    crate::wait::turn_ended(&rig.kernel, session.id, turn_started).await;
    eventually("usage-limit stop persistence", async || {
        rig.kernel.sessions.get(session.id).await.is_ok_and(|row| {
            row.interrupted
                .as_ref()
                .is_some_and(|stop| stop.cause == fleet_core::model::InterruptionCause::UsageLimit)
        })
    })
    .await;

    let stopped = rig.kernel.sessions.get(session.id).await.unwrap();
    let stop = stopped.interrupted.expect("usage-limit stop is stored");
    assert_eq!(stop.cause, fleet_core::model::InterruptionCause::UsageLimit);
    assert_eq!(
        stop.limit,
        Some(fleet_core::model::UsageLimitStop {
            resets_at: Some(resets_at),
            kind: UsageLimitKind::Account,
            endpoint: stopped.endpoint,
            short_retry: false,
        })
    );
    eventually("reset-based usage retry", async || {
        rig.kernel
            .scheduled
            .list(
                Some(session.id),
                Vec::new(),
                fleet_protocol::PageRequest::default(),
            )
            .await
            .is_ok_and(|page| {
                page.items.iter().any(|send| {
                    matches!(
                        &send.created_by,
                        fleet_core::scheduled::ScheduledBy::UsageLimit { .. }
                    )
                })
            })
    })
    .await;
    let resume = rig
        .kernel
        .scheduled
        .list(
            Some(session.id),
            Vec::new(),
            fleet_protocol::PageRequest::default(),
        )
        .await
        .unwrap()
        .items
        .into_iter()
        .find(|send| {
            matches!(
                &send.created_by,
                fleet_core::scheduled::ScheduledBy::UsageLimit { .. }
            )
        })
        .expect("a reset-based usage retry is pending");
    let expected_retry = resume.clone();
    let staggered_start = resets_at * 1000 + 60_000;
    assert!(
        (staggered_start..staggered_start + 120_000).contains(&resume.due_at.as_millis()),
        "due_at {} must be reset + 60s + the session stagger",
        resume.due_at.as_millis()
    );
    assert!(matches!(
        &resume.created_by,
        fleet_core::scheduled::ScheduledBy::UsageLimit {
            resets_at: Some(at),
            limit_kind: UsageLimitKind::Account,
            stop_at: Some(_),
            ..
        } if *at == resets_at
    ));

    let native = rig
        .kernel
        .sessions
        .update_endpoint(session.id, None)
        .await
        .unwrap();
    assert_eq!(native.endpoint, None);
    assert_eq!(
        native.interrupted.as_deref(),
        Some(stop.as_ref()),
        "switching to native keeps the exact usage-limit stop"
    );
    let retry_after_switch = rig
        .kernel
        .scheduled
        .list(
            Some(session.id),
            Vec::new(),
            fleet_protocol::PageRequest::default(),
        )
        .await
        .unwrap()
        .items
        .into_iter()
        .find(|send| send.id == resume.id)
        .expect("switching to native keeps the pending usage retry");
    assert_eq!(
        retry_after_switch, expected_retry,
        "switching to native keeps the exact usage-limit retry"
    );

    let bare = rig
        .create(|request| {
            request.harness.agent = Some("fake:steer=1".into());
            request.endpoint = Some(fleet_daemon::endpoints::config_profile_id("cpa-claude"));
        })
        .await
        .unwrap();
    let bare_endpoint = rig.last_open().endpoint.expect("account proxy route");
    let ResponseBody::TurnStarted { turn } = rig
        .call(RequestBody::SendTurn {
            if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
            session: bare.id,
            input: fleet_core::event::TurnInput::text("!wait\n!limit 100\n!fail bare 429"),
            options: fleet_protocol::request::SendOptions::default(),
            source_label: None,
        })
        .await
        .unwrap()
    else {
        panic!("the bare 429 turn did not start");
    };
    stub.reply(429, "20261119120000-aa-test2");
    assert_eq!(
        harness_post(&bare_endpoint, "/v1/messages", &[])
            .await
            .status,
        429
    );
    rig.call(RequestBody::Steer {
        session: bare.id,
        input: fleet_core::event::TurnInput::text("continue"),
        source_label: None,
    })
    .await
    .unwrap();
    crate::wait::turn_ended(&rig.kernel, bare.id, turn).await;
    let unknown = crate::wait::wait_for("bare 429 retry", || async {
        rig.kernel
            .scheduled
            .list(
                Some(bare.id),
                Vec::new(),
                fleet_protocol::PageRequest::default(),
            )
            .await
            .unwrap()
            .items
            .into_iter()
            .next()
    })
    .await;
    assert!(matches!(
        unknown.created_by,
        fleet_core::scheduled::ScheduledBy::UsageLimit {
            attempt: 1,
            resets_at: None,
            limit_kind: UsageLimitKind::Unknown,
            stop_at: Some(_),
        }
    ));
    let ladder_start = 1_700_000_000_000 + 300_000;
    assert!((ladder_start..ladder_start + 30_000).contains(&unknown.due_at.as_millis()));

    rig.kernel.shutdown().await;
    assert_eq!(
        rig.kernel.deps.endpoints.usage_limit_evidence(
            session.id,
            Some(turn_started_at),
            None,
            None,
            None,
        ),
        (None, UsageLimitKind::Unknown, false),
        "a retired route has no captured gateway evidence"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delayed_previous_turn_429_is_not_current_turn_evidence() {
    let (rig, stub) = limit_test_rig().await;
    let (session, endpoint) = limit_test_session(&rig).await;
    let ResponseBody::TurnStarted { turn: old_turn } = rig
        .call(RequestBody::SendTurn {
            if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
            session: session.id,
            input: fleet_core::event::TurnInput::text("!wait"),
            options: fleet_protocol::request::SendOptions::default(),
            source_label: None,
        })
        .await
        .unwrap()
    else {
        panic!("previous turn did not start");
    };

    let release = Arc::new(tokio::sync::Notify::new());
    stub.replies.lock().push_back(Canned {
        headers: vec![("retry-after".into(), "1800".into())],
        release: Some(Arc::clone(&release)),
        ..Canned::new(429, "20261119120000-aa-late")
    });
    let old_endpoint = endpoint.clone();
    let old_response = tokio::spawn(async move {
        harness_post(&old_endpoint, LIMIT_TURN_PATH, &[])
            .await
            .status
    });
    eventually("previous turn request reached upstream", async || {
        !stub.seen().is_empty()
    })
    .await;

    rig.call(RequestBody::Steer {
        session: session.id,
        input: fleet_core::event::TurnInput::text("finish the previous turn"),
        source_label: None,
    })
    .await
    .unwrap();
    crate::wait::turn_ended(&rig.kernel, session.id, old_turn).await;

    let turn = start_limit_turn(&rig, session.id).await;
    respond_with_headers(&stub, &endpoint, 429, &[]).await;
    release.notify_one();
    assert_eq!(old_response.await.unwrap(), 429);

    let retry = finish_limit_turn(&rig, session.id, turn).await;
    rig.kernel.shutdown().await;
    let fleet_core::scheduled::ScheduledBy::UsageLimit { resets_at, .. } = retry.created_by else {
        panic!("retry was not created by a usage limit");
    };
    assert_eq!(
        resets_at, None,
        "a previous turn's delayed 429 supplied this turn's reset"
    );
}

/// A 200 that answers the previous turn's request, released after this
/// turn's 429, must not clear this turn's evidence: only a success sent
/// after the 429's request proves the limit is over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delayed_previous_turn_success_keeps_current_turn_evidence() {
    let (rig, stub) = limit_test_rig().await;
    let (session, endpoint) = limit_test_session(&rig).await;
    let ResponseBody::TurnStarted { turn: old_turn } = rig
        .call(RequestBody::SendTurn {
            if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
            session: session.id,
            input: fleet_core::event::TurnInput::text("!wait"),
            options: fleet_protocol::request::SendOptions::default(),
            source_label: None,
        })
        .await
        .unwrap()
    else {
        panic!("previous turn did not start");
    };

    let release = Arc::new(tokio::sync::Notify::new());
    stub.replies.lock().push_back(Canned {
        release: Some(Arc::clone(&release)),
        ..Canned::new(200, "20261119120000-aa-late-ok")
    });
    let old_endpoint = endpoint.clone();
    let old_response = tokio::spawn(async move {
        harness_post(&old_endpoint, LIMIT_TURN_PATH, &[])
            .await
            .status
    });
    eventually("previous turn request reached upstream", async || {
        !stub.seen().is_empty()
    })
    .await;

    rig.call(RequestBody::Steer {
        session: session.id,
        input: fleet_core::event::TurnInput::text("finish the previous turn"),
        source_label: None,
    })
    .await
    .unwrap();
    crate::wait::turn_ended(&rig.kernel, session.id, old_turn).await;

    let turn = start_limit_turn(&rig, session.id).await;
    respond_with_headers(&stub, &endpoint, 429, &[("retry-after", "1800")]).await;
    release.notify_one();
    assert_eq!(old_response.await.unwrap(), 200);

    let retry = finish_limit_turn(&rig, session.id, turn).await;
    rig.kernel.shutdown().await;
    let fleet_core::scheduled::ScheduledBy::UsageLimit { resets_at, .. } = retry.created_by else {
        panic!("retry was not created by a usage limit");
    };
    assert_eq!(
        resets_at,
        Some(LIMIT_TEST_NOW + 1800),
        "a previous turn's delayed 200 erased this turn's 429"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_same_turn_429_sent_before_success_is_discarded() {
    let (rig, stub) = limit_test_rig().await;
    let (session, endpoint) = limit_test_session(&rig).await;
    let turn = start_limit_turn(&rig, session.id).await;

    let release = Arc::new(tokio::sync::Notify::new());
    stub.replies.lock().push_back(Canned {
        headers: vec![
            (
                "anthropic-ratelimit-unified-status".into(),
                "rejected".into(),
            ),
            (
                "anthropic-ratelimit-unified-reset".into(),
                "1700003600".into(),
            ),
        ],
        release: Some(Arc::clone(&release)),
        ..Canned::new(429, "20261119120000-aa-same-turn-late")
    });
    let old_endpoint = endpoint.clone();
    let old_response = tokio::spawn(async move {
        harness_post(&old_endpoint, LIMIT_TURN_PATH, &[])
            .await
            .status
    });
    eventually("older same-turn request reached upstream", async || {
        stub.seen().len() == 1
    })
    .await;

    stub.reply(200, "20261119120000-aa-same-turn-ok");
    assert_eq!(
        harness_post(&endpoint, LIMIT_TURN_PATH, &[]).await.status,
        200
    );
    release.notify_one();
    assert_eq!(old_response.await.unwrap(), 429);

    let retry = finish_limit_turn(&rig, session.id, turn).await;
    rig.kernel.shutdown().await;
    let fleet_core::scheduled::ScheduledBy::UsageLimit { resets_at, .. } = retry.created_by else {
        panic!("retry was not created by a usage limit");
    };
    assert_eq!(
        resets_at, None,
        "a same-turn 429 sent before success supplied its obsolete reset"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_429_sent_before_success_does_not_override_a_newer_429() {
    let (rig, stub) = limit_test_rig().await;
    let (session, endpoint) = limit_test_session(&rig).await;
    let turn = start_limit_turn(&rig, session.id).await;

    let release = Arc::new(tokio::sync::Notify::new());
    stub.replies.lock().push_back(Canned {
        headers: vec![
            (
                "anthropic-ratelimit-unified-status".into(),
                "rejected".into(),
            ),
            (
                "anthropic-ratelimit-unified-reset".into(),
                "1700003600".into(),
            ),
        ],
        release: Some(Arc::clone(&release)),
        ..Canned::new(429, "20261119120000-aa-old-limit")
    });
    let old_endpoint = endpoint.clone();
    let old_response = tokio::spawn(async move {
        harness_post(&old_endpoint, LIMIT_TURN_PATH, &[])
            .await
            .status
    });
    eventually("older same-turn request reached upstream", async || {
        stub.seen().len() == 1
    })
    .await;

    stub.reply(200, "20261119120000-aa-limit-cleared");
    assert_eq!(
        harness_post(&endpoint, LIMIT_TURN_PATH, &[]).await.status,
        200
    );
    release.notify_one();
    assert_eq!(old_response.await.unwrap(), 429);

    respond_with_headers(
        &stub,
        &endpoint,
        429,
        &[("anthropic-ratelimit-requests-limit", "100")],
    )
    .await;

    let retry = finish_limit_turn(&rig, session.id, turn).await;
    rig.kernel.shutdown().await;
    let fleet_core::scheduled::ScheduledBy::UsageLimit {
        resets_at,
        limit_kind,
        ..
    } = retry.created_by
    else {
        panic!("retry was not created by a usage limit");
    };
    assert_eq!(
        (resets_at, limit_kind),
        (None, UsageLimitKind::Rate),
        "only the post-success 429 should determine kind and reset"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retry_hint_preserves_gateway_account_evidence() {
    let (rig, stub) = limit_test_rig().await;
    let (session, endpoint) = limit_test_session(&rig).await;
    let turn = start_held_turn(&rig, session.id, "!wait\n!limit 100\n!fail-retry 429").await;
    let reset = LIMIT_TEST_NOW + 3600;
    respond_with_headers(
        &stub,
        &endpoint,
        429,
        &[
            ("anthropic-ratelimit-unified-status", "rejected"),
            ("anthropic-ratelimit-unified-reset", &reset.to_string()),
        ],
    )
    .await;

    let retry = finish_limit_turn(&rig, session.id, turn).await;
    rig.kernel.shutdown().await;
    let floor = (reset + 60) * 1000;
    assert!(
        (floor..floor + 120_000).contains(&retry.due_at.as_millis()),
        "due {:?} must be in [{floor}, {})",
        retry.due_at,
        floor + 120_000
    );
    assert!(matches!(
        retry.created_by,
        fleet_core::scheduled::ScheduledBy::UsageLimit {
            resets_at: Some(at),
            limit_kind: UsageLimitKind::Account,
            ..
        } if at == reset
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bare_429_uses_the_exhausted_serving_account_reset() {
    let reset = LIMIT_TEST_NOW + 3 * 3600;
    let answer = Arc::new(move |line: &str, body: &str| {
        if line.starts_with("GET /v8/management/") {
            return serde_json::json!({"files": [
                {"auth_index": "0aa0", "provider": "claude"},
                {"auth_index": "0bb0", "provider": "claude"}
            ]})
            .to_string();
        }
        let call: serde_json::Value = serde_json::from_str(body).unwrap();
        let at = if call["auth_index"] == "0bb0" {
            reset
        } else {
            LIMIT_TEST_NOW + 3600
        };
        let usage = serde_json::json!({"seven_day": {
            "utilization": 100.0,
            "resets_at": jiff::Timestamp::from_second(at).unwrap().to_string()
        }});
        serde_json::json!({"status_code": 200, "header": {}, "body": usage.to_string()}).to_string()
    });
    let stub = Stub::start_with(Some((answer, Duration::ZERO))).await;
    let home = TempDir::new().unwrap();
    let recorder = Recorder {
        kind: Some(HarnessKind::Claude),
        ..Recorder::default()
    };
    let opened = Arc::clone(&recorder.opened);
    let kernel = Kernel::open_with_routing_and_clock(
        Paths::new(home.path()),
        DaemonConfig::default(),
        DriverRegistry::new().with(Arc::new(recorder)),
        Supervisor::new(),
        RoutingConfig {
            account_proxies: vec![AccountProxyConfig {
                management_key: Some(key_file(home.path(), "test-management-key")),
                ..proxy(&stub, true)
            }],
            claude_quota_proxy: Some("cpa".into()),
            ..RoutingConfig::default()
        },
        ManualClock::new(fleet_core::Timestamp(LIMIT_TEST_NOW * 1000)),
    )
    .await
    .unwrap();
    kernel.deps.usage_resume.set(Some(true)).await.unwrap();
    let rig = Rig {
        kernel,
        opened,
        home,
        cwd: TempDir::new().unwrap(),
    };
    let session = rig
        .create(|request| {
            request.harness.kind = HarnessKind::Claude;
            request.harness.agent = Some("fake:steer=1".into());
            request.endpoint = Some(fleet_daemon::endpoints::config_profile_id("cpa-claude"));
        })
        .await
        .unwrap();
    let route = rig.last_open().endpoint.unwrap();
    stub.reply(200, "20261119120000-0aa0-r1");
    assert_eq!(harness_post(&route, LIMIT_TURN_PATH, &[]).await.status, 200);

    let turn = start_held_turn(&rig, session.id, "!wait\n!fail-retry 429").await;
    let since = Some(Instant::now());
    stub.reply(429, "20261119120000-0bb0-r2");
    assert_eq!(harness_post(&route, LIMIT_TURN_PATH, &[]).await.status, 429);
    eventually(
        "the reset for the account that served the turn",
        async || {
            rig.kernel
                .deps
                .endpoints
                .quota_reset(session.id, &session.harness, None, since)
                == Some(reset)
        },
    )
    .await;
    let retry = finish_limit_turn(&rig, session.id, turn).await;
    let limit = rig
        .kernel
        .sessions
        .get(session.id)
        .await
        .unwrap()
        .interrupted
        .unwrap()
        .limit
        .unwrap();
    rig.kernel.shutdown().await;

    assert_eq!(
        (limit.kind, limit.resets_at),
        (UsageLimitKind::Account, Some(reset)),
        "Use the reset for the account that served the turn."
    );
    assert!(
        matches!(retry.created_by, ScheduledBy::UsageLimit { resets_at: Some(at), limit_kind: UsageLimitKind::Account, .. } if at == reset)
    );
    let first_due = (reset + 60) * 1000;
    assert!((first_due..first_due + 120_000).contains(&retry.due_at.as_millis()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn later_429_without_reset_keeps_the_latest_valid_reset() {
    let (rig, stub) = limit_test_rig().await;
    let (session, endpoint) = limit_test_session(&rig).await;
    let turn = start_limit_turn(&rig, session.id).await;

    for reset in ["1700001800", "1700003600", "garbage"] {
        respond_with_headers(
            &stub,
            &endpoint,
            429,
            &[
                ("anthropic-ratelimit-unified-status", "rejected"),
                ("anthropic-ratelimit-unified-reset", reset),
            ],
        )
        .await;
    }

    let retry = finish_limit_turn(&rig, session.id, turn).await;
    rig.kernel.shutdown().await;
    let fleet_core::scheduled::ScheduledBy::UsageLimit { resets_at, .. } = retry.created_by else {
        panic!("retry was not created by a usage limit");
    };
    assert_eq!(
        resets_at,
        Some(LIMIT_TEST_NOW + 3600),
        "the latest valid reset in this turn was erased by a later invalid reset"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delegates_send_the_parent_id_and_the_chat_stays_on_one_account() {
    let stub = Stub::start().await;
    let rig = rig(RoutingConfig {
        account_proxies: vec![AccountProxyConfig {
            client_key: None,
            ..proxy(&stub, true)
        }],
        ..RoutingConfig::default()
    })
    .await;
    let ResponseBody::Endpoints(list) = rig.call(RequestBody::ListEndpoints).await.unwrap() else {
        panic!()
    };
    let profile_id = list[0].profile.id;
    let parent = rig.create(|r| r.endpoint = Some(profile_id)).await.unwrap();
    let child = rig
        .kernel
        .sessions
        .create_child(&RequestCtx::internal(), parent.id, {
            let mut req = create_req(rig.cwd.path());
            req.endpoint = Some(profile_id);
            req
        })
        .await
        .unwrap();
    let opened = rig.opened.lock().clone();
    let child_open = opened.iter().find(|o| o.session == child.id).unwrap();
    assert_eq!(child_open.parent, Some(parent.id));
    harness_post(child_open.endpoint.as_ref().unwrap(), "/v1/messages", &[]).await;
    let parent_open = opened.iter().find(|o| o.session == parent.id).unwrap();
    harness_post(parent_open.endpoint.as_ref().unwrap(), "/v1/messages", &[]).await;
    let seen = stub.seen();
    let child_seen = &seen[0];
    let parent_seen = &seen[1];
    // No client key configured: no Authorization toward an open server.
    assert_eq!(child_seen.header("authorization"), None);
    // The delegate names its parent with the parent's own hashed id.
    assert_eq!(
        child_seen.header("x-parent-session-id"),
        parent_seen.header("x-session-id")
    );
    assert_ne!(
        child_seen.header("x-session-id"),
        parent_seen.header("x-session-id")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn per_harness_switch_per_session_choice_and_opt_out() {
    let stub = Stub::start().await;
    // The fake harness is neither Claude nor Codex, so the defaults are driven
    // through an explicit endpoint here; the switch itself is validated at
    // startup and covered by `invalid_routing_config_...`.
    let rig = rig(RoutingConfig {
        account_proxies: vec![AccountProxyConfig {
            client_key: None,
            ..proxy(&stub, false)
        }],
        claude_account_proxy: Some("cpa".into()),
        ..RoutingConfig::default()
    })
    .await;
    // Fake sessions have no default: unrouted unless asked.
    let plain = rig.create(|_| {}).await.unwrap();
    assert!(plain.endpoint.is_none());
    assert!(rig.last_open().endpoint.is_none());
    let ResponseBody::Endpoints(list) = rig.call(RequestBody::ListEndpoints).await.unwrap() else {
        panic!()
    };
    let id = list[0].profile.id;
    let routed = rig.create(|r| r.endpoint = Some(id)).await.unwrap();
    assert_eq!(routed.endpoint, Some(id));
    // keep_chat_on_one_account = false: no affinity headers at all.
    let ep = rig.last_open().endpoint.unwrap();
    harness_post(&ep, "/v1/messages", &[]).await;
    let seen = stub.seen();
    assert_eq!(seen[0].header("x-session-id"), None);
    assert_eq!(seen[0].header("x-parent-session-id"), None);
    // The route is decided once and recorded: a parked session resumes onto
    // a fresh route of the same profile.
    rig.kernel.sessions.park(routed.id).await.unwrap();
    eventually("the first route to be revoked", async || {
        harness_post(&ep, "/v1/messages", &[]).await.status == 404
    })
    .await;
    rig.kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            routed.id,
            fleet_core::event::TurnInput::text("again"),
        )
        .await
        .unwrap();
    let resumed = rig.last_open().endpoint.unwrap();
    assert_ne!(
        resumed.base_url, ep.base_url,
        "a resume registers a new route"
    );
    assert_eq!(
        harness_post(&resumed, "/v1/messages", &[]).await.status,
        200
    );
    assert_eq!(rig.kernel.sessions.stats().routes_registered, 2);
}

async fn stored_sign_in(rig: &Rig, id: fleet_core::SessionId) -> Option<bool> {
    rig.kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, id))
        .await
        .unwrap()
        .unwrap()
        .native_sign_in
}

/// `Session.native_sign_in` keeps all three values (explicit native, a
/// profile, unknown on a row from before the field) across a fork and a
/// park and resume, in memory and in the store; and a live row from before
/// the field records a profile picked again without a restart (the sign-in
/// intent a harness handoff reads).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_sign_in_survives_fork_resume_and_a_live_repick() {
    use fleet_core::model::SessionState;
    use fleet_protocol::request::StopScope;

    let stub = Stub::start().await;
    let rig = rig(RoutingConfig {
        account_proxies: vec![proxy(&stub, true)],
        ..RoutingConfig::default()
    })
    .await;
    let ResponseBody::Endpoints(profiles) = rig.call(RequestBody::ListEndpoints).await.unwrap()
    else {
        panic!()
    };
    let endpoint = profiles[0].profile.id;
    let native = rig.create(|r| r.no_endpoint = true).await.unwrap();
    let routed = rig.create(|r| r.endpoint = Some(endpoint)).await.unwrap();
    let legacy = rig.create(|r| r.endpoint = Some(endpoint)).await.unwrap();
    assert_eq!(native.native_sign_in, Some(true));
    assert_eq!(routed.native_sign_in, Some(false));
    // Make `legacy` a row from before the field: park it, drop the value in
    // the store, and open it again from there.
    rig.kernel.sessions.park(legacy.id).await.unwrap();
    let mut row = rig.kernel.sessions.get(legacy.id).await.unwrap();
    row.native_sign_in = None;
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(row))
        .await
        .unwrap();
    rig.kernel
        .sessions
        .resume(&RequestCtx::internal(), legacy.id, StopScope::Session)
        .await
        .unwrap();

    for (id, want) in [
        (native.id, Some(true)),
        (routed.id, Some(false)),
        (legacy.id, None),
    ] {
        settle_fork_source_turn(&rig, id).await;
        assert_eq!(
            rig.kernel.sessions.get(id).await.unwrap().native_sign_in,
            want
        );
        let fork = rig
            .kernel
            .sessions
            .fork(&RequestCtx::internal(), id)
            .await
            .unwrap();
        assert_eq!(fork.native_sign_in, want, "fork of {id}");
        assert_eq!(
            stored_sign_in(&rig, fork.id).await,
            want,
            "stored fork of {id}"
        );
        rig.kernel.sessions.park(id).await.unwrap();
        rig.kernel
            .sessions
            .resume(&RequestCtx::internal(), id, StopScope::Session)
            .await
            .unwrap();
        assert_eq!(
            rig.kernel.sessions.get(id).await.unwrap().native_sign_in,
            want
        );
        assert_eq!(stored_sign_in(&rig, id).await, want, "stored after resume");
    }

    // A live legacy row: picking its profile again records the choice in
    // place, with no park and no new harness process.
    let opened = rig.opened.lock().len();
    let again = rig
        .kernel
        .sessions
        .update_endpoint(legacy.id, Some(endpoint))
        .await
        .unwrap();
    assert_eq!(
        (again.native_sign_in, again.state),
        (Some(false), SessionState::Idle)
    );
    assert_eq!(rig.opened.lock().len(), opened);
    assert_eq!(stored_sign_in(&rig, legacy.id).await, Some(false));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_endpoint_requires_a_person_to_replace_native_sign_in() {
    let stub = Stub::start().await;
    let rig = rig(RoutingConfig {
        account_proxies: vec![proxy(&stub, true)],
        ..RoutingConfig::default()
    })
    .await;
    let ResponseBody::Endpoints(profiles) = rig.call(RequestBody::ListEndpoints).await.unwrap()
    else {
        panic!()
    };
    let endpoint = profiles[0].profile.id;
    let caller = rig.create(|_| {}).await.unwrap();
    let mut agent = RequestCtx::internal();
    agent.caller = Caller::Session(SessionCaller {
        session: Some(caller.id),
        harness: None,
        evidence: Evidence::Credential,
    });
    for cold in [false, true] {
        let target = rig
            .create(|req| {
                req.no_endpoint = true;
                req.permission_mode = Some(fleet_core::model::PermissionMode::Plan);
            })
            .await
            .unwrap();
        if cold {
            rig.kernel.sessions.park(target.id).await.unwrap();
        }
        let change = || RequestBody::UpdateSessionEndpoint {
            id: target.id,
            endpoint: Some(endpoint),
        };
        let refused = rig.kernel.handle(&agent, change()).await.unwrap_err();
        assert_eq!(refused.code, ErrorCode::Unauthorized);
        let unchanged = rig.kernel.sessions.get(target.id).await.unwrap();
        assert_eq!(unchanged.endpoint, None);
        assert_eq!(unchanged.native_sign_in, Some(true));

        let ResponseBody::Session(routed) = rig.call_as_person(change()).await.unwrap() else {
            panic!()
        };
        assert_eq!(routed.endpoint, Some(endpoint));
        assert_eq!(routed.native_sign_in, Some(false));

        let ResponseBody::Session(native) = rig
            .kernel
            .handle(
                &agent,
                RequestBody::UpdateSessionEndpoint {
                    id: target.id,
                    endpoint: None,
                },
            )
            .await
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(native.endpoint, None);
        assert_eq!(native.native_sign_in, Some(true));
    }
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_endpoint_switch_preserves_native_conversation_and_revokes_old_route() {
    use fleet_core::model::SessionState;
    use fleet_protocol::request::StopScope;

    let stub = Stub::start().await;
    let rig = rig(RoutingConfig {
        account_proxies: vec![proxy(&stub, true)],
        ..RoutingConfig::default()
    })
    .await;
    let ResponseBody::Endpoints(profiles) = rig.call(RequestBody::ListEndpoints).await.unwrap()
    else {
        panic!()
    };
    let endpoint = profiles[0].profile.id;
    let original = rig.create(|_| {}).await.unwrap();
    let first = rig
        .kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            original.id,
            fleet_core::event::TurnInput::text("remember our existing conversation"),
        )
        .await
        .unwrap();
    eventually("original turn ends", async || {
        rig.kernel
            .sessions
            .get(original.id)
            .await
            .unwrap()
            .last_turn
            .is_some_and(|t| t.turn == first)
    })
    .await;
    assert!(original.native.id.is_some());
    let unchanged = rig
        .kernel
        .sessions
        .update_endpoint(original.id, None)
        .await
        .unwrap();
    assert_eq!(unchanged.state, SessionState::Idle);
    assert_eq!(rig.opened.lock().len(), 1);
    // An explicit native choice is recorded without a restart (a handoff
    // keeps it), and survives in the store.
    assert_eq!(
        (original.native_sign_in, unchanged.native_sign_in),
        (Some(false), Some(true))
    );
    let id = original.id;
    let stored = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.native_sign_in, Some(true), "read from the store");

    let ResponseBody::Session(switched) = rig
        .call_as_person(RequestBody::UpdateSessionEndpoint {
            id: original.id,
            endpoint: Some(endpoint),
        })
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(switched.state, SessionState::Parked);
    assert_eq!(switched.native, original.native);
    assert_eq!(switched.endpoint, Some(endpoint));
    assert_eq!(switched.native_sign_in, Some(false));
    // A row from before the field, parked on a profile: picking the same
    // profile again records the choice without changing the route.
    let mut legacy = switched.clone();
    legacy.native_sign_in = None;
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(legacy))
        .await
        .unwrap();
    let again = rig
        .kernel
        .sessions
        .update_endpoint(original.id, Some(endpoint))
        .await
        .unwrap();
    assert_eq!(
        (again.endpoint, again.native_sign_in, again.state),
        (Some(endpoint), Some(false), SessionState::Parked)
    );
    let stored = rig
        .kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.native_sign_in, Some(false), "read from the store");
    assert_eq!(
        rig.kernel.sessions.get(original.id).await.unwrap(),
        switched
    );
    rig.kernel
        .sessions
        .resume(&RequestCtx::internal(), original.id, StopScope::Session)
        .await
        .unwrap();
    let routed = rig.last_open();
    assert_eq!(routed.resume, Some(original.native.clone()));
    let old_route = routed.endpoint.unwrap();
    assert_eq!(
        harness_post(&old_route, "/v1/messages", &[]).await.status,
        200
    );

    let native = rig
        .kernel
        .sessions
        .update_endpoint(original.id, None)
        .await
        .unwrap();
    assert_eq!(native.state, SessionState::Parked);
    assert_eq!(native.native, original.native);
    assert_eq!(native.endpoint, None);
    assert_eq!(native.native_sign_in, Some(true));
    assert_eq!(rig.kernel.sessions.stats().routes_active, 0);
    assert_eq!(
        harness_post(&old_route, "/v1/messages", &[]).await.status,
        404
    );
    let turn = rig
        .kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            original.id,
            fleet_core::event::TurnInput::text("continue the same conversation"),
        )
        .await
        .unwrap();
    assert!(rig.last_open().endpoint.is_none());
    assert_eq!(rig.last_open().resume, Some(original.native.clone()));
    eventually("resumed native turn ends", async || {
        rig.kernel
            .sessions
            .get(original.id)
            .await
            .unwrap()
            .last_turn
            .is_some_and(|t| t.turn == turn)
    })
    .await;
    rig.kernel.sessions.stop(original.id).await.unwrap();
    let stopped = rig
        .kernel
        .sessions
        .update_endpoint(original.id, Some(endpoint))
        .await
        .unwrap();
    assert_eq!(stopped.state, SessionState::Stopped);
    assert_eq!(stopped.native, original.native);
    assert_eq!(stopped.endpoint, Some(endpoint));
    rig.kernel
        .sessions
        .update_endpoint(original.id, None)
        .await
        .unwrap();
    assert_eq!(
        rig.kernel.sessions.get(original.id).await.unwrap().endpoint,
        None
    );
    rig.kernel.shutdown().await;
    let recorder = Recorder::default();
    let reopened = Arc::clone(&recorder.opened);
    let restarted = Kernel::open_with(
        Paths::new(rig.home.path()),
        DaemonConfig::default(),
        DriverRegistry::new().with(Arc::new(recorder)),
        Supervisor::new(),
        RoutingConfig::default(),
    )
    .await
    .unwrap();
    let persisted = restarted.sessions.get(original.id).await.unwrap();
    assert_eq!(persisted.endpoint, None);
    assert_eq!(persisted.native, original.native);
    restarted
        .sessions
        .resume(&RequestCtx::internal(), original.id, StopScope::Session)
        .await
        .unwrap();
    let reopened = reopened.lock().last().unwrap().clone();
    assert_eq!(reopened.resume, Some(original.native));
    assert!(reopened.endpoint.is_none());
    restarted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_endpoint_rejects_invalid_profile_credentials_and_busy_work_without_mutation() {
    use fleet_core::event::TurnInput;
    use fleet_core::model::SessionState;

    let rig = rig(RoutingConfig::default()).await;
    let p = profile("valid", "http://127.0.0.1:1", EndpointVia::Direct);
    rig.call(RequestBody::PutEndpoint { profile: p.clone() })
        .await
        .unwrap();
    let session = rig
        .create(|r| r.harness.agent = Some("fake:tools=1,approval=1".into()))
        .await
        .unwrap();
    let missing = rig
        .kernel
        .sessions
        .update_endpoint(session.id, Some(EndpointId::new()))
        .await
        .unwrap_err();
    assert_eq!(missing.code, ErrorCode::NotFound);
    let mut bad = profile("missing-key", "http://127.0.0.1:1", EndpointVia::Direct);
    bad.auth = EndpointAuth::Bearer {
        secret: SecretRef(format!("file:{}", rig.home.path().join("missing.key").display()).into()),
    };
    rig.call(RequestBody::PutEndpoint {
        profile: bad.clone(),
    })
    .await
    .unwrap();
    assert!(
        rig.kernel
            .sessions
            .update_endpoint(session.id, Some(bad.id))
            .await
            .is_err()
    );
    assert_eq!(rig.kernel.sessions.get(session.id).await.unwrap(), session);
    assert_eq!(rig.opened.lock().len(), 1);

    rig.kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("wait for approval"),
        )
        .await
        .unwrap();
    eventually("approval is pending", async || {
        matches!(
            rig.kernel.sessions.get(session.id).await.unwrap().state,
            SessionState::AwaitingApproval { .. }
        )
    })
    .await;
    let busy = rig
        .kernel
        .sessions
        .update_endpoint(session.id, Some(p.id))
        .await
        .unwrap_err();
    assert_eq!(busy.code, ErrorCode::Conflict);
    assert_eq!(
        rig.kernel.sessions.get(session.id).await.unwrap().endpoint,
        None
    );
    rig.kernel.sessions.stop(session.id).await.unwrap();

    let background = rig.create(|_| {}).await.unwrap();
    let turn = rig
        .kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            background.id,
            TurnInput::text("!background shell long-lived task"),
        )
        .await
        .unwrap();
    let before = crate::wait::wait_for_within(
        "background session is idle after the turn ends",
        Duration::from_secs(10),
        || async {
            let row = rig.kernel.sessions.get(background.id).await.unwrap();
            (row.state == SessionState::Idle
                && row
                    .last_turn
                    .as_ref()
                    .is_some_and(|ended| ended.turn == turn))
            .then_some(row)
        },
    )
    .await;
    assert_eq!(before.background.len(), 1);
    assert_eq!(
        rig.kernel
            .sessions
            .update_endpoint(background.id, Some(p.id))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    assert_eq!(
        rig.kernel.sessions.get(background.id).await.unwrap(),
        before
    );
    rig.kernel.sessions.stop(background.id).await.unwrap();
    let cannot_resume = rig
        .create(|r| r.harness.agent = Some("fake:resume=0".into()))
        .await
        .unwrap();
    assert_eq!(
        rig.kernel
            .sessions
            .update_endpoint(cannot_resume.id, Some(p.id))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unsupported
    );
    assert_eq!(
        rig.kernel.sessions.get(cannot_resume.id).await.unwrap(),
        cannot_resume
    );
    rig.kernel.sessions.stop(cannot_resume.id).await.unwrap();

    let unload_failure = rig
        .create(|r| {
            r.harness.agent = Some("fake:close_error=1".into());
            r.endpoint = Some(p.id);
        })
        .await
        .unwrap();
    let failed = rig
        .kernel
        .sessions
        .update_endpoint(unload_failure.id, None)
        .await
        .unwrap_err();
    assert_eq!(failed.code, ErrorCode::Unavailable);
    assert!(failed.message.contains("injected harness unload failure"));
    let unchanged = rig.kernel.sessions.get(unload_failure.id).await.unwrap();
    assert_eq!(unchanged.endpoint, Some(p.id));
    assert_eq!(unchanged.native, unload_failure.native);
    assert!(matches!(unchanged.state, SessionState::Failed { .. }));
    assert_eq!(
        rig.kernel
            .sessions
            .update_endpoint(unload_failure.id, None)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );

    let failed_park = rig
        .create(|r| r.harness.agent = Some("fake:close_error=1".into()))
        .await
        .unwrap();
    let failure = rig.kernel.sessions.park(failed_park.id).await.unwrap_err();
    assert_eq!(failure.code, ErrorCode::Unavailable);
    assert!(failure.message.contains("injected harness unload failure"));
    assert!(matches!(
        rig.kernel.sessions.get(failed_park.id).await.unwrap().state,
        SessionState::Failed { .. }
    ));
    assert_eq!(
        rig.kernel
            .sessions
            .update_endpoint(failed_park.id, Some(p.id))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    let failed_stop = rig
        .create(|r| r.harness.agent = Some("fake:close_error=1".into()))
        .await
        .unwrap();
    let failure = rig.kernel.sessions.stop(failed_stop.id).await.unwrap_err();
    assert_eq!(failure.code, ErrorCode::Unavailable);
    assert!(failure.message.contains("injected harness unload failure"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_endpoint_rejects_codex_after_an_unexpected_shared_thread_error() {
    let rig = rig_for(RoutingConfig::default(), HarnessKind::Codex).await;
    let session = rig
        .create(|r| {
            r.harness.kind = HarnessKind::Codex;
            r.harness.agent = Some("fake:unexpected_exit=1".into());
        })
        .await
        .unwrap();
    rig.kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            session.id,
            fleet_core::event::TurnInput::text("finish and abandon shared thread"),
        )
        .await
        .unwrap();
    eventually("unexpected Codex exit fails the row", async || {
        matches!(
            rig.kernel.sessions.get(session.id).await.unwrap().state,
            fleet_core::model::SessionState::Failed { .. }
        )
    })
    .await;
    assert_eq!(
        rig.kernel
            .sessions
            .update_endpoint(session.id, Some(EndpointId::new()))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    assert_eq!(
        rig.kernel.sessions.get(session.id).await.unwrap().endpoint,
        None
    );
}

#[tokio::test]
async fn session_endpoint_requires_confirmed_exit_and_rejects_a_cold_retry_after_timeout() {
    use fleet_core::model::SessionState;

    let rig = rig(RoutingConfig::default()).await;
    let p = profile("direct", "http://127.0.0.1:1", EndpointVia::Direct);
    rig.call(RequestBody::PutEndpoint { profile: p.clone() })
        .await
        .unwrap();
    let session = rig
        .create(|r| r.harness.agent = Some("fake:no_exit=1".into()))
        .await
        .unwrap();
    let parking = rig
        .create(|r| r.harness.agent = Some("fake:no_exit=1".into()))
        .await
        .unwrap();
    let mut sub = rig.subscribe();
    let request = tokio::spawn({
        let kernel = Arc::clone(&rig.kernel);
        async move {
            kernel
                .sessions
                .update_endpoint(session.id, Some(p.id))
                .await
        }
    });
    let park = tokio::spawn({
        let kernel = Arc::clone(&rig.kernel);
        async move { kernel.sessions.park(parking.id).await }
    });
    notice(&mut sub, "test_missing_exit").await;
    notice(&mut sub, "test_missing_exit").await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(11)).await;
    let error = request.await.unwrap().unwrap_err();
    assert_eq!(error.code, ErrorCode::Unavailable);
    let park_error = park.await.unwrap().unwrap_err();
    assert_eq!(park_error.code, ErrorCode::Unavailable);
    assert!(park_error.message.contains("harness did not confirm exit"));
    assert!(matches!(
        rig.kernel.sessions.get(parking.id).await.unwrap().state,
        SessionState::Failed { .. }
    ));
    let row = rig.kernel.sessions.get(session.id).await.unwrap();
    assert!(matches!(row.state, SessionState::Failed { .. }));
    assert_eq!(row.endpoint, None);
    assert_eq!(row.native, session.native);
    assert_eq!(
        rig.kernel
            .sessions
            .update_endpoint(session.id, Some(p.id))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_endpoint_store_failure_keeps_the_old_choice_after_revoking_its_route() {
    use fleet_core::model::SessionState;

    let stub = Stub::start().await;
    let rig = rig(RoutingConfig {
        account_proxies: vec![proxy(&stub, true)],
        ..RoutingConfig::default()
    })
    .await;
    let ResponseBody::Endpoints(profiles) = rig.call(RequestBody::ListEndpoints).await.unwrap()
    else {
        panic!()
    };
    let endpoint = profiles[0].profile.id;
    let session = rig.create(|r| r.endpoint = Some(endpoint)).await.unwrap();
    let old_route = rig.last_open().endpoint.unwrap();
    let database = rusqlite::Connection::open(&rig.kernel.deps.paths.db).unwrap();
    database.execute_batch("CREATE TRIGGER reject_endpoint_switch BEFORE UPDATE ON sessions WHEN json_extract(NEW.data, '$.endpoint') IS NULL AND json_extract(OLD.data, '$.endpoint') IS NOT NULL BEGIN SELECT RAISE(ABORT, 'injected endpoint write failure'); END;").unwrap();
    assert!(
        rig.kernel
            .sessions
            .update_endpoint(session.id, None)
            .await
            .is_err()
    );
    let after = rig.kernel.sessions.get(session.id).await.unwrap();
    assert_eq!(after.state, SessionState::Parked);
    assert_eq!(after.endpoint, Some(endpoint));
    assert_eq!(after.native, session.native);
    assert_eq!(rig.kernel.sessions.stats().routes_active, 0);
    assert_eq!(
        harness_post(&old_route, "/v1/messages", &[]).await.status,
        404
    );
    database
        .execute_batch("DROP TRIGGER reject_endpoint_switch;")
        .unwrap();
    assert_eq!(
        rig.kernel
            .sessions
            .update_endpoint(session.id, None)
            .await
            .unwrap()
            .endpoint,
        None
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn accepted_endpoint_switch_finishes_when_the_request_is_cancelled() {
    use fleet_core::model::SessionState;

    let rig = rig(RoutingConfig::default()).await;
    let p = profile("direct", "http://127.0.0.1:1", EndpointVia::Direct);
    rig.call(RequestBody::PutEndpoint { profile: p.clone() })
        .await
        .unwrap();
    let session = rig.create(|_| {}).await.unwrap();
    let (accepted, observed) = tokio::sync::oneshot::channel();
    let request = tokio::spawn({
        let kernel = Arc::clone(&rig.kernel);
        async move {
            let update = kernel.sessions.update_endpoint(session.id, Some(p.id));
            tokio::pin!(update);
            assert!(futures::poll!(&mut update).is_pending());
            accepted.send(()).unwrap();
            update.await
        }
    });
    observed.await.unwrap();
    request.abort();
    let _ = request.await;
    rig.kernel
        .sessions
        .update(session.id, Some("renamed during switch".into()), None, None)
        .await
        .unwrap();
    eventually("accepted endpoint choice commits", async || {
        let row = rig.kernel.sessions.get(session.id).await.unwrap();
        row.endpoint == Some(p.id) && row.state == SessionState::Parked
    })
    .await;
    assert_eq!(
        rig.kernel.sessions.get(session.id).await.unwrap().native,
        session.native
    );
    assert_eq!(
        rig.kernel.sessions.get(session.id).await.unwrap().title,
        "renamed during switch"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejected_key_and_old_proxy_are_reported_on_the_session() {
    let stub = Stub::start().await;
    *stub.version.lock() = "7.4.0".to_owned();
    let rig = rig(RoutingConfig {
        account_proxies: vec![AccountProxyConfig {
            client_key: None,
            ..proxy(&stub, true)
        }],
        ..RoutingConfig::default()
    })
    .await;
    let mut sub = rig.subscribe();
    let ResponseBody::Endpoints(list) = rig.call(RequestBody::ListEndpoints).await.unwrap() else {
        panic!()
    };
    let id = list[0].profile.id;
    let session = rig.create(|r| r.endpoint = Some(id)).await.unwrap();
    let ep = rig.last_open().endpoint.unwrap();
    stub.reply(401, "20260101120000-aa-req1");
    assert_eq!(harness_post(&ep, "/v1/messages", &[]).await.status, 401);
    let old = notice(&mut sub, "account_proxy_version").await;
    assert!(old.contains("7.4.0"), "{old}");
    let rejected = notice(&mut sub, "account_proxy_credential_rejected").await;
    assert!(rejected.contains("client key"), "{rejected}");
    let ResponseBody::SessionRoute(Some(route)) = rig
        .call(RequestBody::GetSessionRoute { id: session.id })
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(route.credential_rejections, 1);
    assert_eq!(route.client_errors, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_endpoint_goes_through_the_resolved_route() {
    let stub = Stub::start().await;
    let rig = rig(RoutingConfig {
        account_proxies: vec![AccountProxyConfig {
            client_key: None,
            ..proxy(&stub, true)
        }],
        ..RoutingConfig::default()
    })
    .await;
    let ResponseBody::Endpoints(list) = rig.call(RequestBody::ListEndpoints).await.unwrap() else {
        panic!()
    };
    stub.reply(200, "20260101120000-cc-req9");
    let ResponseBody::EndpointTest(t) = rig
        .call(RequestBody::TestEndpoint {
            id: list[0].profile.id,
        })
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(t.ok, "{t:?}");
    assert_eq!(t.status, Some(200));
    assert_eq!(t.path, "/v1/models");
    assert!(
        t.attribution
            .iter()
            .any(|a| a.last_value.as_deref() == Some("20260101120000-cc-req9")),
        "{t:?}"
    );
    assert!(stub.seen()[0].request_line.starts_with("GET /v1/models"));

    // An upstream that refuses connections is a failed test, not an error.
    // Bound, but it does not listen: it refuses, and nobody else gets the port.
    let dead = tokio::net::TcpSocket::new_v4().unwrap();
    dead.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let dead_url = format!("http://{}", dead.local_addr().unwrap());
    let down = profile("down", &dead_url, EndpointVia::Gateway);
    rig.call(RequestBody::PutEndpoint {
        profile: down.clone(),
    })
    .await
    .unwrap();
    let ResponseBody::EndpointTest(t) = rig
        .call(RequestBody::TestEndpoint { id: down.id })
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(!t.ok);
    assert_eq!(
        t.status,
        Some(502),
        "the gateway reports the refused connection: {t:?}"
    );

    // An unreadable secret is reported by name.
    let mut broken = profile("broken", &stub.url(), EndpointVia::Gateway);
    broken.auth = EndpointAuth::Bearer {
        secret: SecretRef("env:FLEET_TEST_DEFINITELY_UNSET_VARIABLE".into()),
    };
    rig.call(RequestBody::PutEndpoint {
        profile: broken.clone(),
    })
    .await
    .unwrap();
    let ResponseBody::EndpointTest(t) = rig
        .call(RequestBody::TestEndpoint { id: broken.id })
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(
        !t.ok
            && t.error
                .as_deref()
                .is_some_and(|e| e.contains("environment variable is not set")
                    && !e.contains("FLEET_TEST_DEFINITELY_UNSET_VARIABLE"))
    );
    assert_eq!(
        rig.call(RequestBody::TestEndpoint {
            id: EndpointId::new()
        })
        .await
        .unwrap_err()
        .code,
        ErrorCode::NotFound
    );
}

/// `test_endpoint` of profile `id`.
async fn test_of(rig: &Rig, id: EndpointId) -> EndpointTest {
    let ResponseBody::EndpointTest(t) = rig.call(RequestBody::TestEndpoint { id }).await.unwrap()
    else {
        panic!("expected an endpoint test")
    };
    // Upstream bodies (which may echo a credential) never reach the result.
    let wire = serde_json::to_string(&t).unwrap();
    assert!(!wire.contains("sk-echoed"), "{wire}");
    t
}

/// A stored generic gateway profile (no retries, unlike the account proxy's).
async fn stored_profile(rig: &Rig, name: &str, base_url: &str) -> EndpointId {
    let p = profile(name, base_url, EndpointVia::Gateway);
    rig.call(RequestBody::PutEndpoint { profile: p.clone() })
        .await
        .unwrap();
    p.id
}

fn models_json(count: usize) -> String {
    let items: Vec<String> = (0..count)
        .map(|i| format!(r#"{{"id":"model-{i}","object":"model"}}"#))
        .collect();
    format!(r#"{{"object":"list","data":[{}]}}"#, items.join(","))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_endpoint_reports_models_and_the_proxy_version() {
    let stub = Stub::start().await;
    let rig = rig(RoutingConfig {
        account_proxies: vec![proxy(&stub, true)],
        ..RoutingConfig::default()
    })
    .await;
    let ResponseBody::Endpoints(list) = rig.call(RequestBody::ListEndpoints).await.unwrap() else {
        panic!()
    };
    let id = list[0].profile.id;

    stub.reply_body(200, &models_json(3), false);
    let t = test_of(&rig, id).await;
    assert!(t.ok && t.failure.is_none() && t.error.is_none(), "{t:?}");
    assert_eq!(t.models, ["model-0", "model-1", "model-2"]);
    assert_eq!(t.models_total, 3);
    assert_eq!(t.proxy_version.as_deref(), Some("8.0.27"));

    // The gateway relays the body as the upstream framed it: chunked too.
    stub.reply_body(200, &models_json(5), true);
    let t = test_of(&rig, id).await;
    assert!(t.ok, "{t:?}");
    assert_eq!((t.models.len(), t.models_total), (5, 5));
    assert_eq!(t.models[4], "model-4");

    // More than the cap: the first 64 in served order, the full count.
    stub.reply_body(200, &models_json(100), true);
    let t = test_of(&rig, id).await;
    assert_eq!((t.models.len(), t.models_total), (64, 100), "{t:?}");
    assert_eq!(t.models[0], "model-0");
    assert_eq!(t.models[63], "model-63");

    // A body that is not a model list is still a success.
    stub.reply_body(200, "<html>welcome</html>", false);
    let t = test_of(&rig, id).await;
    assert!(t.ok && t.failure.is_none(), "{t:?}");
    assert!(t.models.is_empty() && t.models_total == 0);
    assert_eq!(t.proxy_version.as_deref(), Some("8.0.27"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_endpoint_classifies_failures_without_echoing_the_answer() {
    let stub = Stub::start().await;
    let rig = rig(RoutingConfig::default()).await;
    let id = stored_profile(&rig, "generic", &stub.url()).await;
    // An upstream may echo the credential it was sent; it must not surface.
    let echo = r#"{"error":{"message":"bad key sk-echoed-secret-value"}}"#;

    stub.reply_body(401, echo, false);
    let t = test_of(&rig, id).await;
    assert!(!t.ok);
    assert_eq!(
        (t.status, t.failure),
        (Some(401), Some(TestFailure::Unauthorized))
    );
    assert_eq!(t.models, Vec::<String>::new());

    stub.reply_body(404, echo, false);
    let t = test_of(&rig, id).await;
    assert_eq!(
        (t.status, t.failure),
        (Some(404), Some(TestFailure::NotFound))
    );
    let error = t.error.as_deref().unwrap();
    assert!(
        error.contains("/v1/models") && error.contains("proxy root"),
        "{error}"
    );

    stub.reply_body(429, echo, true);
    let t = test_of(&rig, id).await;
    assert_eq!(t.failure, Some(TestFailure::Rejected));

    stub.reply_body(503, echo, false);
    let t = test_of(&rig, id).await;
    assert_eq!(
        (t.status, t.failure),
        (Some(503), Some(TestFailure::ServerError))
    );

    stub.reply_body(302, echo, false);
    let t = test_of(&rig, id).await;
    assert_eq!((t.status, t.failure), (Some(302), Some(TestFailure::Other)));

    // A refused connection: the gateway's own 502 becomes `unreachable`,
    // naming the address the profile points at.
    // Bound, but it does not listen: it refuses, and nobody else gets the port.
    let dead = tokio::net::TcpSocket::new_v4().unwrap();
    dead.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let dead_addr = dead.local_addr().unwrap().to_string();
    let down = stored_profile(&rig, "down", &format!("http://{dead_addr}")).await;
    let t = test_of(&rig, down).await;
    assert_eq!(
        (t.status, t.failure),
        (Some(502), Some(TestFailure::Unreachable))
    );
    let error = t.error.as_deref().unwrap();
    assert!(
        error.contains(&dead_addr) && error.contains("http/https"),
        "{error}"
    );

    // An unreadable secret names its source only.
    let mut broken = profile("broken", &stub.url(), EndpointVia::Gateway);
    broken.auth = EndpointAuth::Bearer {
        secret: SecretRef("env:FLEET_TEST_DEFINITELY_UNSET_VARIABLE".into()),
    };
    rig.call(RequestBody::PutEndpoint {
        profile: broken.clone(),
    })
    .await
    .unwrap();
    let t = test_of(&rig, broken.id).await;
    assert_eq!(
        (t.status, t.failure),
        (None, Some(TestFailure::Credentials))
    );
    assert!(
        t.error
            .as_deref()
            .is_some_and(|e| e.contains("environment variable is not set")
                && !e.contains("FLEET_TEST_DEFINITELY_UNSET_VARIABLE"))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn listings_say_which_profile_is_a_default_and_which_connection_it_came_from() {
    let stub = Stub::start().await;
    let rig = rig(RoutingConfig {
        account_proxies: vec![proxy(&stub, true)],
        endpoints: vec![config_profile(
            "gw",
            "https://gw.example.test",
            EndpointAuth::None,
            EndpointVia::Gateway,
        )],
        defaults: EndpointDefaults {
            claude: None,
            codex: Some("gw".into()),
        },
        claude_account_proxy: Some("cpa".into()),
        antigravity_account_proxy: Some("cpa".into()),
        ..RoutingConfig::default()
    })
    .await;
    let stored = stored_profile(&rig, "mine", "https://mine.example.test").await;
    let ResponseBody::Endpoints(list) = rig.call(RequestBody::ListEndpoints).await.unwrap() else {
        panic!()
    };
    let by_name = |name: &str| list.iter().find(|e| e.profile.name == name).unwrap();
    let gemini = serde_json::to_value(by_name("cpa-gemini")).unwrap();
    assert_eq!(
        gemini["default_for_agents"],
        serde_json::json!([{"kind":"acp","agent":"antigravity"}])
    );
    let ResponseBody::AccountProxy(Some(proxy)) =
        rig.call(RequestBody::GetAccountProxy).await.unwrap()
    else {
        panic!("expected account-proxy summary");
    };
    assert_eq!(proxy.routes, [HarnessKind::Claude, HarnessKind::Acp]);
    let claude = by_name("cpa-claude");
    assert_eq!(claude.default_for, [HarnessKind::Claude]);
    assert_eq!(claude.connection.as_deref(), Some("cpa"));
    let codex = by_name("cpa-codex");
    assert!(codex.default_for.is_empty(), "{codex:?}");
    assert_eq!(codex.connection.as_deref(), Some("cpa"));
    let gw = by_name("gw");
    assert_eq!(gw.default_for, [HarnessKind::Codex]);
    assert_eq!(gw.connection, None);
    let mine = by_name("mine");
    assert!(mine.default_for.is_empty() && mine.connection.is_none());
    assert_eq!(mine.profile.id, stored);
    // A client that saves a profile gets the same fields back.
    let ResponseBody::Endpoint(put) = rig
        .call(RequestBody::PutEndpoint {
            profile: profile("other", "https://o.example.test", EndpointVia::Gateway),
        })
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(put.default_for.is_empty() && put.connection.is_none());
    // Lookups by id and by name agree with the listing.
    let svc = &rig.kernel.deps.endpoints;
    let got = svc.get(claude.profile.id).await.unwrap().unwrap();
    assert_eq!(
        (got.default_for, got.connection),
        (claude.default_for.clone(), claude.connection.clone())
    );
    let found = svc.find_by_name("gw").await.unwrap().unwrap();
    assert_eq!(found.default_for, [HarnessKind::Codex]);
}

// ---- generic profiles: privacy ----------------------------------------------------

/// A generic (non account-proxy) gateway profile must not hand the upstream
/// fleet's own session ids: the affinity headers carry the same hash the
/// account proxy gets.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generic_gateway_profiles_send_hashed_affinity_ids() {
    let stub = Stub::start().await;
    let rig = rig(RoutingConfig::default()).await;
    let p = profile("generic", &stub.url(), EndpointVia::Gateway);
    rig.call(RequestBody::PutEndpoint { profile: p.clone() })
        .await
        .unwrap();
    let parent = rig.create(|r| r.endpoint = Some(p.id)).await.unwrap();
    let child = rig
        .kernel
        .sessions
        .create_child(&RequestCtx::internal(), parent.id, {
            let mut req = create_req(rig.cwd.path());
            req.endpoint = Some(p.id);
            req
        })
        .await
        .unwrap();
    let opened = rig.opened.lock().clone();
    for who in [parent.id, child.id] {
        let open = opened.iter().find(|o| o.session == who).unwrap();
        harness_post(open.endpoint.as_ref().unwrap(), "/v1/messages", &[]).await;
    }
    let seen = stub.seen();
    assert_eq!(seen.len(), 2);
    let (parent_seen, child_seen) = (&seen[0], &seen[1]);
    for (s, id) in [(parent_seen, parent.id), (child_seen, child.id)] {
        let sid = s.header("x-session-id").expect("affinity header");
        assert!(
            sid.starts_with("fleet-") && !sid.contains(&id.to_string()),
            "{sid}"
        );
    }
    let psid = child_seen.header("x-parent-session-id").expect("parent id");
    assert_eq!(Some(psid), parent_seen.header("x-session-id"));
    assert!(!psid.contains(&parent.id.to_string()), "{psid}");
}

/// Profile `headers` are free text and may hold tokens: listings and `put`
/// results show a placeholder, a client that sends a listing back keeps the
/// stored values, and the real values still reach the upstream.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn profile_header_values_are_never_returned() {
    let stub = Stub::start().await;
    let rig = rig(RoutingConfig::default()).await;
    let mut p = profile("hdr", &stub.url(), EndpointVia::Gateway);
    p.headers
        .insert("X-Team-Token".into(), "tok-super-secret".into());
    let ResponseBody::Endpoint(saved) = rig
        .call(RequestBody::PutEndpoint { profile: p.clone() })
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(saved.profile.headers["X-Team-Token"], "<redacted>");
    let list = rig.call(RequestBody::ListEndpoints).await.unwrap();
    let put_result = ResponseBody::Endpoint(saved);
    for response in [&put_result, &list] {
        let text = format!("{response:?}");
        assert!(!text.contains("tok-super-secret"), "{text}");
        let json = serde_json::to_string(response).unwrap();
        assert!(!json.contains("tok-super-secret"), "{json}");
        assert!(json.contains("X-Team-Token"), "{json}");
    }

    // Editing a listed profile (placeholder sent back) keeps the stored value.
    let ResponseBody::Endpoints(listed) = list else {
        panic!()
    };
    let mut edited = listed[0].profile.clone();
    edited.base_url = stub.url();
    rig.call(RequestBody::PutEndpoint { profile: edited })
        .await
        .unwrap();
    // A placeholder with nothing stored behind it is refused.
    let mut orphan = profile("orphan", &stub.url(), EndpointVia::Gateway);
    orphan.headers.insert("X-Other".into(), "<redacted>".into());
    let err = rig
        .call(RequestBody::PutEndpoint { profile: orphan })
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);

    // The upstream still receives the real value.
    rig.create(|r| r.endpoint = Some(p.id)).await.unwrap();
    harness_post(&rig.last_open().endpoint.unwrap(), "/v1/messages", &[]).await;
    assert_eq!(
        stub.seen()[0].header("x-team-token"),
        Some("tok-super-secret")
    );
}

// ---- account quota of routed sessions ------------------

#[derive(Debug)]
struct QuotaClockPause {
    reached: tokio::sync::oneshot::Sender<()>,
    resume: std::sync::mpsc::Receiver<()>,
}

#[derive(Debug)]
struct QuotaClock {
    time: Arc<ManualClock>,
    pause: Mutex<Option<QuotaClockPause>>,
}

impl Clock for QuotaClock {
    fn now(&self) -> fleet_core::Timestamp {
        let pause = self.pause.lock().take();
        if let Some(pause) = pause {
            tokio::task::block_in_place(|| {
                pause.reached.send(()).unwrap();
                pause.resume.recv_timeout(Duration::from_secs(5)).unwrap();
            });
        }
        self.time.now()
    }

    fn sleep_until(&self, at: fleet_core::Timestamp) -> futures::future::BoxFuture<'_, ()> {
        self.time.sleep_until(at)
    }
}

/// One usage notice: window, percent, change, message, reset.
type UsageNotice = (
    String,
    Option<u8>,
    Option<fleet_core::event::LimitChange>,
    String,
    Option<i64>,
);

/// The usage notices of `session` that arrive until the bus is quiet; every
/// delivery's `Debug` goes into `text`.
async fn usage_notices(
    events: &mut Subscription,
    session: SessionId,
    text: &mut String,
) -> Vec<UsageNotice> {
    let mut out = Vec::new();
    while let Ok(Some(delivery)) =
        tokio::time::timeout(Duration::from_millis(500), events.next()).await
    {
        let _ = write!(text, "{delivery:?}");
        if let Delivery::Event(e) = &delivery
            && let fleet_protocol::event::EventBody::Session { event, .. } = &*e.body
            && event.session == session
            && let fleet_core::EventKind::Notice { notice } = &event.kind
            && let Some(limit) = &notice.limit
        {
            out.push((
                limit.window.to_string(),
                limit.percent,
                limit.change,
                notice.message.clone(),
                limit.resets_at,
            ));
        }
    }
    out
}

async fn usage_changes_until(
    events: &mut Subscription,
    session: SessionId,
    text: &mut String,
    until: impl Fn(&EventKind) -> bool,
) -> Vec<(String, fleet_core::event::LimitChange)> {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut changes = Vec::new();
        while let Some(delivery) = events.next().await {
            let _ = write!(text, "{delivery:?}");
            if let Delivery::Event(envelope) = delivery
                && let fleet_protocol::EventBody::Session { event, .. } = &*envelope.body
                && event.session == session
            {
                if until(&event.kind) {
                    return changes;
                }
                if let EventKind::Notice { notice } = &event.kind
                    && let Some(limit) = &notice.limit
                    && let Some(change) = limit.change
                {
                    changes.push((limit.window.to_string(), change));
                }
            }
        }
        panic!("event stream closed before the turn event");
    })
    .await
    .expect("turn event")
}

/// Runs one turn of `session` with the fake's `script` (which `!wait`s for
/// the steer) to its end.
async fn script_turn(rig: &Rig, session: SessionId, script: &str) {
    let ResponseBody::TurnStarted { turn } = rig
        .call(RequestBody::SendTurn {
            if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
            session,
            input: fleet_core::event::TurnInput::text(script),
            options: fleet_protocol::request::SendOptions::default(),
            source_label: None,
        })
        .await
        .unwrap()
    else {
        panic!("no started turn");
    };
    rig.call(RequestBody::Steer {
        session,
        input: fleet_core::event::TurnInput::text("continue"),
        source_label: None,
    })
    .await
    .unwrap();
    crate::wait::turn_ended(&rig.kernel, session, turn).await;
}

/// Runs one `!wait` turn of `session` to its end.
async fn plain_turn(rig: &Rig, session: SessionId) {
    script_turn(rig, session, "!wait").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_endpoint_switch_resets_usage_before_the_next_actor() {
    use fleet_core::event::LimitChange::{Crossed, Reset};
    use fleet_protocol::event::EventBody;
    use futures::FutureExt as _;

    let rig = rig_with_recorder(
        RoutingConfig::default(),
        Recorder {
            inner: FakeDriver::new(fleet_harness::fake::FakeConfig {
                steer: true,
                ..Default::default()
            }),
            ..Recorder::default()
        },
    )
    .await;
    let endpoint = stored_profile(&rig, "synthetic-route", "http://127.0.0.1:1").await;
    let session = rig.create(|_| {}).await.unwrap().id;
    let mut events = rig.subscribe();
    let mut text = String::new();
    script_turn(&rig, session, "!wait\n!limit 85").await;
    let raised = usage_notices(&mut events, session, &mut text).await;
    assert_eq!(raised.len(), 1);
    assert_eq!(raised[0].2, Some(Crossed));

    rig.kernel
        .sessions
        .update_endpoint(session, None)
        .await
        .unwrap();
    rig.kernel
        .sessions
        .update_endpoint(session, Some(EndpointId::new()))
        .await
        .unwrap_err();
    assert_eq!(
        usage_notices(&mut events, session, &mut text).await,
        [],
        "no reset without a committed endpoint change"
    );

    let (released, finish) = rig.kernel.sessions.slot_released_pause().arm(session);
    let update = rig.kernel.sessions.update_endpoint(session, Some(endpoint));
    let resume_at_release = async {
        released.await.unwrap();
        let mut reset_seq = None;
        let mut upserted = false;
        while let Some(Some(delivery)) = events.next().now_or_never() {
            let delivery = match delivery {
                Delivery::Event(delivery) => delivery,
                Delivery::Deltas { .. } => continue,
                Delivery::Lagged => panic!("the endpoint event subscription lagged"),
            };
            match &*delivery.body {
                EventBody::Session { event, .. } if event.session == session => {
                    if let EventKind::Notice { notice } = &event.kind
                        && let Some(limit) = &notice.limit
                        && limit.change == Some(Reset)
                    {
                        assert_eq!(limit.window, raised[0].0.as_str());
                        reset_seq = Some(event.seq);
                    }
                }
                EventBody::SessionUpserted(row)
                    if row.id == session && row.endpoint == Some(endpoint) =>
                {
                    assert!(
                        reset_seq.is_some(),
                        "reset must precede the endpoint upsert"
                    );
                    upserted = true;
                }
                _ => {}
            }
        }
        let reset_seq = reset_seq.expect("reset must precede slot release");
        assert!(upserted, "the endpoint upsert must precede slot release");
        let floor = rig
            .kernel
            .deps
            .store
            .read(move |conn| fleet_store::sessions::event_seq_floor(conn, session))
            .await
            .unwrap();
        assert!(
            floor >= reset_seq,
            "the next actor must not reuse the reset sequence"
        );

        script_turn(&rig, session, "!wait\n!limit 85").await;
        finish.send(()).unwrap();
    };
    let (updated, ()) = Box::pin(tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(update, resume_at_release)
    }))
    .await
    .expect("the next actor must start while the switch reply is blocked");
    assert_eq!(updated.unwrap().endpoint, Some(endpoint));

    let raised_again = usage_notices(&mut events, session, &mut text).await;
    assert_eq!(raised_again.len(), 1);
    assert_eq!(raised_again[0].2, Some(Crossed));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routed_antigravity_does_not_use_the_sign_in_accounts_quota() {
    let reset = jiff::Timestamp::now().as_second() + 7200;
    let management = Arc::new(move |line: &str, body: &str| {
        if line.starts_with("GET /v8/management/credentials ") {
            return serde_json::json!({"files": [
                {"auth_index": "0aa0", "provider": "antigravity", "project_id": "synthetic-project"}
            ]})
            .to_string();
        }
        let call: serde_json::Value = serde_json::from_str(body).unwrap();
        assert_eq!(call["auth_index"], "0aa0");
        let summary = serde_json::json!({"groups": [{
            "displayName": "Gemini Models",
            "buckets": [{"bucketId": "gemini-5h", "window": "5h", "remainingFraction": 0,
                         "resetTime": jiff::Timestamp::from_second(reset).unwrap().to_string()}]
        }]});
        serde_json::json!({"status_code": 200, "header": {}, "body": summary.to_string()})
            .to_string()
    });
    let stub = Stub::start_with(Some((management, Duration::ZERO))).await;
    let credentials = TempDir::new().unwrap();
    let rig = rig_with_recorder(
        RoutingConfig {
            account_proxies: vec![AccountProxyConfig {
                management_key: Some(key_file(credentials.path(), "synthetic-management-key")),
                ..proxy(&stub, true)
            }],
            antigravity_account_proxy: Some("cpa".into()),
            antigravity_quota_proxy: Some("cpa".into()),
            antigravity_quota_account: Some("0aa0".into()),
            ..RoutingConfig::default()
        },
        Recorder {
            kind: Some(HarnessKind::Acp),
            routed_model: true,
            inner: FakeDriver::new(fleet_harness::fake::FakeConfig {
                steer: true,
                ..Default::default()
            }),
            ..Recorder::default()
        },
    )
    .await;
    let harness = HarnessRef {
        kind: HarnessKind::Acp,
        agent: Some("antigravity".into()),
    };
    let native = rig
        .create(|request| {
            request.harness = harness.clone();
            request.no_endpoint = true;
        })
        .await
        .unwrap();
    assert!(native.endpoint.is_none());
    // `no_endpoint` is an explicit native choice, kept on the row for a
    // later harness handoff.
    assert_eq!(native.native_sign_in, Some(true));
    let endpoints = &rig.kernel.deps.endpoints;
    eventually(
        "the configured sign-in account's exhausted quota",
        async || {
            endpoints
                .account_quota(native.id, &harness)
                .is_some_and(|quota| quota.quota.windows.iter().any(|window| window.exhausted))
        },
    )
    .await;
    let mut events = rig.subscribe();
    plain_turn(&rig, native.id).await;
    let mut text = String::new();
    let notices = usage_notices(&mut events, native.id, &mut text).await;
    assert!(notices.iter().any(|notice| {
        notice.0 == "gemini-5h" && notice.1 == Some(100) && notice.4 == Some(reset)
    }));

    let routed = rig
        .create(|request| {
            request.harness = harness.clone();
            request.model = Some("gemini-synthetic".into());
        })
        .await
        .unwrap();
    assert_eq!(routed.native_sign_in, Some(false));
    let route = rig
        .last_open()
        .endpoint
        .expect("Gemini account proxy route");
    let turn = start_limit_turn(&rig, routed.id).await;
    stub.reply(429, "20261119120000-0bb0-r1");
    assert_eq!(
        harness_post(
            &route,
            "/v1beta/models/gemini-synthetic:streamGenerateContent",
            &[]
        )
        .await
        .status,
        429
    );
    rig.call(RequestBody::Steer {
        session: routed.id,
        input: fleet_core::event::TurnInput::text("continue"),
        source_label: None,
    })
    .await
    .unwrap();
    crate::wait::turn_ended(&rig.kernel, routed.id, turn).await;
    let stopped = crate::wait::wait_for("routed usage-limit stop", || async {
        rig.kernel
            .sessions
            .get(routed.id)
            .await
            .unwrap()
            .interrupted
    })
    .await;
    assert_eq!(
        stopped.cause,
        fleet_core::model::InterruptionCause::UsageLimit
    );
    let limit = stopped.limit.unwrap();
    assert_eq!(limit.endpoint, routed.endpoint);
    let notices = usage_notices(&mut events, routed.id, &mut text).await;
    let showed_sign_in_quota = notices.iter().any(|notice| notice.0 == "gemini-5h");
    assert_eq!((showed_sign_in_quota, limit.resets_at), (false, None));
    rig.kernel.shutdown().await;
}

/// A Claude or Codex session routed through the quota's `[[account_proxy]]`
/// takes the quota of the account that serves it (from `X-CPA-TRACE-ID`),
/// never another of the pool: its used-up window is the reset of a stop that
/// named none, and its windows become the session's usage banners. A quota
/// read newer than a banner takes it down; a banner newer than the read is
/// left alone. After a switch away from the proxy the session has no quota.
/// The management key, the inventory's tokens and the workspace id show in no
/// event or `Debug`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routed_sessions_take_the_serving_accounts_quota() {
    use fleet_core::event::LimitChange::{Crossed, Held, Reset};

    const KEY: &str = "cpa-quota-management-key-routed-0123";
    let now = LIMIT_TEST_NOW;
    // The account that serves the session, and one it does not.
    let (served, other, third) = ("0aa0", "0bb0", "0dd0");
    // `served`: both windows reset in 2 hours. `other`: the 5-hour one (at
    // 90 percent) in 1 hour, the weekly one in 3 hours.
    let (served_reset, other_five_hour, other_reset) = (now + 7200, now + 3600, now + 10_800);
    for (kind, provider, profile, turn_path) in [
        (HarnessKind::Claude, "claude", "cpa-claude", "/v1/messages"),
        (HarnessKind::Codex, "codex", "cpa-codex", "/responses"),
    ] {
        let answer = Arc::new(move |line: &str, body: &str| {
            if line.starts_with("GET /v8/management/credentials ") {
                return serde_json::json!({"files": [
                    {"auth_index": other, "provider": provider},
                    {"auth_index": served, "provider": provider,
                     "id_token": {"chatgpt_account_id": "ws-synthetic"},
                     "access_token": "inventory-token-never-read"},
                    // A third account: `other`'s windows, the same resets.
                    {"auth_index": third, "provider": provider}]})
                .to_string();
            }
            let call: serde_json::Value = serde_json::from_str(body).unwrap();
            // The weekly window is used up on both accounts.
            let (five_hour, five_hour_reset, weekly_reset) = if call["auth_index"] == served {
                (40, served_reset, served_reset)
            } else {
                (90, other_five_hour, other_reset)
            };
            let usage = if provider == "claude" {
                let at = |s: i64| jiff::Timestamp::from_second(s).unwrap().to_string();
                serde_json::json!({
                    "five_hour": {"utilization": five_hour, "resets_at": at(five_hour_reset)},
                    "seven_day": {"utilization": 100.0, "resets_at": at(weekly_reset)}})
            } else {
                serde_json::json!({"rate_limit": {
                    "primary_window": {"used_percent": five_hour, "reset_at": five_hour_reset, "limit_window_seconds": 18_000},
                    "secondary_window": {"used_percent": 100, "reset_at": weekly_reset, "limit_window_seconds": 604_800}}})
            };
            serde_json::json!({"status_code": 200, "header": {}, "body": usage.to_string()})
                .to_string()
        });
        // Slow enough that turn 1 ends before the read does.
        let stub = Stub::start_with(Some((answer, Duration::from_millis(500)))).await;
        let home = TempDir::new().unwrap();
        let recorder = Recorder {
            kind: Some(kind),
            ..Recorder::default()
        };
        let opened = Arc::clone(&recorder.opened);
        let clock = ManualClock::new(fleet_core::Timestamp(now * 1000));
        let quota_clock = Arc::new(QuotaClock {
            time: Arc::clone(&clock),
            pause: Mutex::new(None),
        });
        let kernel = Kernel::open_with_routing_and_clock(
            Paths::new(home.path()),
            DaemonConfig::default(),
            DriverRegistry::new().with(Arc::new(recorder)),
            Supervisor::new(),
            RoutingConfig {
                account_proxies: vec![AccountProxyConfig {
                    management_key: Some(key_file(home.path(), KEY)),
                    ..proxy(&stub, true)
                }],
                claude_quota_proxy: Some("cpa".into()),
                codex_quota_proxy: Some("cpa".into()),
                ..RoutingConfig::default()
            },
            quota_clock.clone(),
        )
        .await
        .expect("kernel opens");
        kernel.deps.usage_resume.set(Some(true)).await.unwrap();
        let rig = Rig {
            kernel,
            opened,
            home,
            cwd: TempDir::new().unwrap(),
        };
        let endpoints = &rig.kernel.deps.endpoints;
        let mut events = rig.subscribe();
        let mut text = String::new();
        let harness = HarnessRef {
            kind,
            agent: Some("fake:steer=1".into()),
        };
        let session = rig
            .create(|request| {
                request.harness = harness.clone();
                request.endpoint = Some(fleet_daemon::endpoints::config_profile_id(profile));
            })
            .await
            .unwrap()
            .id;
        let endpoint = rig.last_open().endpoint.expect("account proxy route");

        // Turn 1 ends with a warning at 85 percent on the 5-hour window,
        // while the quota read its start began is still running.
        let ResponseBody::TurnStarted { turn } = rig
            .call(RequestBody::SendTurn {
                if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
                session,
                input: fleet_core::event::TurnInput::text("!wait\n!limit 85"),
                options: fleet_protocol::request::SendOptions::default(),
                source_label: None,
            })
            .await
            .unwrap()
        else {
            panic!("no started turn");
        };
        // A non-turn answer from another account of the pool.
        stub.reply(200, &format!("20261119120000-{other}-r0"));
        let count = format!("{turn_path}/count_tokens");
        assert_eq!(harness_post(&endpoint, &count, &[]).await.status, 200);
        rig.call(RequestBody::Steer {
            session,
            input: fleet_core::event::TurnInput::text("continue"),
            source_label: None,
        })
        .await
        .unwrap();
        crate::wait::turn_ended(&rig.kernel, session, turn).await;
        let turn_one = usage_notices(&mut events, session, &mut text).await;
        assert_eq!(
            turn_one
                .iter()
                .map(|n| (n.0.as_str(), n.1, n.2))
                .collect::<Vec<_>>(),
            [("five_hour", Some(85), Some(Crossed))],
            "{kind:?}: the harness's warning, no quota yet: {turn_one:?}"
        );
        // The read is done; the session's account is still not known (not
        // the pool's busiest one).
        eventually("the quota read of both accounts", async || {
            stub.seen()
                .iter()
                .filter(|s| s.request_line.contains("/requests/api-call"))
                .count()
                >= 2
        })
        .await;
        // `served`'s call (the second) has reached the stub: its reading is
        // stamped no later than now, not when the whole read ended (500 ms on).
        let second_call_seen = std::time::Instant::now();
        eventually("the third account's read", async || {
            stub.seen()
                .iter()
                .filter(|s| s.request_line.contains("/requests/api-call"))
                .count()
                >= 3
        })
        .await;
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert!(endpoints.account_quota(session, &harness).is_none());

        // The proxy serves a turn request from `served`.
        stub.reply(200, &format!("20261119120000-{served}-r1"));
        assert_eq!(harness_post(&endpoint, turn_path, &[]).await.status, 200);
        let quota = endpoints
            .account_quota(session, &harness)
            .expect("the serving account's quota");
        assert!(
            quota.read_at <= second_call_seen,
            "{kind:?}: a reading carries its own fetch time"
        );

        // Turn 2: its start shows `served`'s reading, newer than the warning.
        let before_turn_two = std::time::Instant::now();
        let turn = start_limit_turn(&rig, session).await;
        let start_two = usage_notices(&mut events, session, &mut text).await;
        assert_eq!(
            start_two
                .iter()
                .map(|n| (n.0.as_str(), n.2))
                .collect::<Vec<_>>(),
            [("five_hour", Some(Reset)), ("seven_day", Some(Crossed))],
            "{kind:?}: the newer healthy read takes the warning down: {start_two:?}"
        );
        assert_eq!(start_two[1].3, "Weekly quota: 100% used. Resets in 2 hours");
        assert_eq!(
            start_two[1].4,
            Some(served_reset),
            "one clock: the reset is kept"
        );
        // The turn's request runs on `other`, which refuses it with a bare
        // 429 (`served` stays the session's account).
        stub.reply(429, &format!("20261119120000-{other}-r2"));
        assert_eq!(harness_post(&endpoint, turn_path, &[]).await.status, 429);
        // It ends with the harness's 5-hour limit, newer than the reading,
        // and a stop that names no reset: the reset of the account the
        // stopped turn ran on.
        let send = finish_limit_turn(&rig, session, turn).await;
        assert!(
            matches!(
                &send.created_by,
                fleet_core::scheduled::ScheduledBy::UsageLimit {
                    resets_at: Some(at),
                    limit_kind: UsageLimitKind::Account,
                    ..
                } if *at == other_reset
            ),
            "{kind:?}: the stopped turn's account's reset: {:?}",
            send.created_by
        );
        let stop = rig.kernel.sessions.get(session).await.unwrap().interrupted;
        assert_eq!(
            stop.and_then(|s| s.limit).and_then(|l| l.resets_at),
            Some(other_reset)
        );
        let end_two = usage_notices(&mut events, session, &mut text).await;
        assert_eq!(
            end_two
                .iter()
                .map(|n| (n.0.as_str(), n.1, n.2))
                .collect::<Vec<_>>(),
            [("five_hour", Some(100), Some(Crossed))],
            "{kind:?}: the older reading never overrides the newer limit: {end_two:?}"
        );
        // A turn that sent no request has no account: no quota reset.
        let since = Some(std::time::Instant::now());
        assert_eq!(endpoints.quota_reset(session, &harness, None, since), None);
        assert_eq!(
            endpoints.quota_reset(session, &harness, None, Some(before_turn_two)),
            Some(other_reset)
        );

        // The session moves to `other`: the next turn's start takes every
        // banner of `served` down, then shows `other`'s quota, older reading
        // or not.
        stub.reply(200, &format!("20261119120000-{other}-r3"));
        assert_eq!(harness_post(&endpoint, turn_path, &[]).await.status, 200);
        plain_turn(&rig, session).await;
        let switched = usage_notices(&mut events, session, &mut text).await;
        assert_eq!(
            switched
                .iter()
                .map(|n| (n.0.as_str(), n.1, n.2, n.4))
                .collect::<Vec<_>>(),
            [
                ("five_hour", Some(0), Some(Reset), None),
                ("seven_day", Some(0), Some(Reset), None),
                ("five_hour", Some(90), Some(Crossed), Some(other_five_hour)),
                ("seven_day", Some(100), Some(Crossed), Some(other_reset))
            ],
            "{kind:?}: the new account's quota starts afresh, so a dismissal of \
             the old account's banner cannot hide it: {switched:?}"
        );
        assert_eq!(switched[3].3, "Weekly quota: 100% used. Resets in 3 hours");

        // Past the 5-hour window's reset (before the retry is due): the
        // banner its reading raised goes; the weekly one stays.
        clock.advance(Duration::from_secs(3601));
        // The turn also ends with an allowed usage event for the weekly
        // window that says nothing new: the quota keeps that banner.
        script_turn(&rig, session, "!wait\n!limit-allowed seven_day").await;
        let expired = usage_notices(&mut events, session, &mut text).await;
        assert_eq!(
            expired
                .iter()
                .map(|n| (n.0.as_str(), n.2))
                .collect::<Vec<_>>(),
            [("five_hour", Some(Reset))],
            "{kind:?}: an expired window's banner is cleared: {expired:?}"
        );

        // A turn answer without a valid trace header: the session's account
        // is unknown, so no quota; the banner the quota raised stays as it
        // is (a `Reset` would forget a person's dismissal).
        stub.reply(200, "");
        assert_eq!(harness_post(&endpoint, turn_path, &[]).await.status, 200);
        assert!(endpoints.account_quota(session, &harness).is_none());
        plain_turn(&rig, session).await;
        let unknown = usage_notices(&mut events, session, &mut text).await;
        assert_eq!(
            unknown,
            [],
            "{kind:?}: no known account, no quota notice: {unknown:?}"
        );
        // Known again: the weekly banner is held, not crossed again, so a
        // dismissal of it would stand. The turn ends with the harness's own
        // 5-hour warning.
        stub.reply(200, &format!("20261119120000-{other}-r4"));
        assert_eq!(harness_post(&endpoint, turn_path, &[]).await.status, 200);
        script_turn(&rig, session, "!wait\n!limit 85").await;
        let known = usage_notices(&mut events, session, &mut text).await;
        assert_eq!(
            known
                .iter()
                .map(|n| (n.0.as_str(), n.2))
                .collect::<Vec<_>>(),
            [("seven_day", Some(Held)), ("five_hour", Some(Crossed))],
            "{kind:?}: the dismissal survives a brief unknown: {known:?}"
        );
        // Gate re-check item 3: in the next turn the session moves to an
        // account with no reading (not in the inventory). Before the
        // harness's next warning is classified, every banner of `other` goes,
        // the harness's one too, so the same warning crosses again: a
        // dismissal never hides it.
        let ResponseBody::TurnStarted { turn } = rig
            .call(RequestBody::SendTurn {
                if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
                session,
                input: fleet_core::event::TurnInput::text("!wait\n!limit 85"),
                options: fleet_protocol::request::SendOptions::default(),
                source_label: None,
            })
            .await
            .unwrap()
        else {
            panic!("no started turn");
        };
        stub.reply(200, "20261119120000-0cc0-r5");
        assert_eq!(harness_post(&endpoint, turn_path, &[]).await.status, 200);
        rig.call(RequestBody::Steer {
            session,
            input: fleet_core::event::TurnInput::text("continue"),
            source_label: None,
        })
        .await
        .unwrap();
        crate::wait::turn_ended(&rig.kernel, session, turn).await;
        let mut unread = usage_notices(&mut events, session, &mut text).await;
        if unread.len() >= 2 {
            unread[..2].sort_by(|a, b| a.0.cmp(&b.0));
        }
        assert_eq!(
            unread
                .iter()
                .map(|n| (n.0.as_str(), n.2))
                .collect::<Vec<_>>(),
            [
                ("five_hour", Some(Reset)),
                ("seven_day", Some(Reset)),
                ("five_hour", Some(Crossed))
            ],
            "{kind:?}: a known switch, then a harness warning: {unread:?}"
        );
        // A known switch to another account with no reading before a turn:
        // its start takes the harness's banner down.
        stub.reply(200, "20261119120000-0ee0-r6");
        assert_eq!(harness_post(&endpoint, turn_path, &[]).await.status, 200);
        plain_turn(&rig, session).await;
        let unread = usage_notices(&mut events, session, &mut text).await;
        assert_eq!(
            unread
                .iter()
                .map(|n| (n.0.as_str(), n.2))
                .collect::<Vec<_>>(),
            [("five_hour", Some(Reset))],
            "{kind:?}: a known switch with no reading: {unread:?}"
        );
        // Another account whose weekly window has the same reset: its notice
        // still crosses, so a dismissal of an older account's banner cannot
        // hide it.
        stub.reply(200, &format!("20261119120000-{third}-r5"));
        assert_eq!(harness_post(&endpoint, turn_path, &[]).await.status, 200);
        plain_turn(&rig, session).await;
        let third_account = usage_notices(&mut events, session, &mut text).await;
        assert_eq!(
            third_account
                .iter()
                .map(|n| (n.0.as_str(), n.2, n.4))
                .collect::<Vec<_>>(),
            [("seven_day", Some(Crossed), Some(other_reset))],
            "{kind:?}: another account, the same reset: {third_account:?}"
        );
        stub.reply(200, "");
        assert_eq!(harness_post(&endpoint, turn_path, &[]).await.status, 200);
        stub.reply(200, &format!("20261119120000-{third}-r7"));
        assert_eq!(harness_post(&endpoint, turn_path, &[]).await.status, 200);
        let (reached, snapshot) = tokio::sync::oneshot::channel();
        let (resume, paused) = std::sync::mpsc::sync_channel(1);
        *quota_clock.pause.lock() = Some(QuotaClockPause {
            reached,
            resume: paused,
        });
        tokio::join!(plain_turn(&rig, session), async {
            tokio::time::timeout(Duration::from_secs(5), snapshot)
                .await
                .unwrap()
                .unwrap();
            stub.reply(200, "20261119120000-0ee0-r8");
            assert_eq!(harness_post(&endpoint, turn_path, &[]).await.status, 200);
            resume.send(()).unwrap();
        });
        let during_switch = usage_notices(&mut events, session, &mut text).await;
        assert_eq!(
            during_switch
                .iter()
                .map(|notice| (notice.0.as_str(), notice.2))
                .collect::<Vec<_>>(),
            [("seven_day", Some(Reset))],
            "{kind:?}: a batch from before the switch must not undo the reset"
        );
        stub.reply(200, &format!("20261119120000-{third}-r9"));
        assert_eq!(harness_post(&endpoint, turn_path, &[]).await.status, 200);
        let ResponseBody::TurnStarted { turn } = rig
            .call(RequestBody::SendTurn {
                if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
                session,
                input: TurnInput::text("!wait"),
                options: fleet_protocol::request::SendOptions::default(),
                source_label: None,
            })
            .await
            .unwrap()
        else {
            panic!("no started turn");
        };
        let raised = usage_changes_until(
            &mut events,
            session,
            &mut text,
            |event| matches!(event, EventKind::TurnStarted { turn: id, .. } if *id == turn),
        )
        .await;
        assert_eq!(raised, [("seven_day".to_owned(), Crossed)], "{kind:?}");

        let (reached, snapshot) = tokio::sync::oneshot::channel();
        let (resume, paused) = std::sync::mpsc::sync_channel(1);
        *quota_clock.pause.lock() = Some(QuotaClockPause {
            reached,
            resume: paused,
        });
        let (steered, ()) = tokio::join!(
            rig.call(RequestBody::Steer {
                session,
                input: TurnInput::text("continue"),
                source_label: None,
            }),
            async {
                tokio::time::timeout(Duration::from_secs(5), snapshot)
                    .await
                    .unwrap()
                    .unwrap();
                clock.advance(Duration::from_secs(
                    u64::try_from(other_reset - now - 3601 + 1).unwrap(),
                ));
                stub.replies.lock().push_back(Canned {
                    trace: None,
                    ..Canned::new(200, "")
                });
                assert_eq!(harness_post(&endpoint, turn_path, &[]).await.status, 200);
                assert!(endpoints.quota_account(session, &harness).is_none());
                resume.send(()).unwrap();
            }
        );
        steered.unwrap();
        let expired_unknown = usage_changes_until(
            &mut events,
            session,
            &mut text,
            |event| matches!(event, EventKind::TurnEnded { turn: id, .. } if *id == turn),
        )
        .await;
        assert_eq!(
            expired_unknown,
            [("seven_day".to_owned(), Reset)],
            "{kind:?}: a stale batch must not skip expired-banner cleanup"
        );

        // A stopped turn whose latest answer has no valid trace header: its
        // account is unknown, so no quota reset, though an earlier answer of
        // the same turn named `other`.
        let turn = start_limit_turn(&rig, session).await;
        let _ = usage_notices(&mut events, session, &mut text).await;
        stub.reply(200, &format!("20261119120000-{other}-r5"));
        assert_eq!(harness_post(&endpoint, turn_path, &[]).await.status, 200);
        stub.reply(429, "");
        assert_eq!(harness_post(&endpoint, turn_path, &[]).await.status, 429);
        let _ = finish_limit_turn(&rig, session, turn).await;
        // This stop's retry: newer than turn 2's stop (which may still be
        // listed, at the start time).
        let turn_two_stop = fleet_core::Timestamp(now * 1000);
        let send = crate::wait::wait_for("this stop's retry", || async {
            rig.kernel
                .scheduled
                .list(
                    Some(session),
                    Vec::new(),
                    fleet_protocol::PageRequest::default(),
                )
                .await
                .unwrap()
                .items
                .into_iter()
                .find(|send| {
                    matches!(
                        &send.created_by,
                        fleet_core::scheduled::ScheduledBy::UsageLimit {
                            stop_at: Some(at),
                            ..
                        } if *at > turn_two_stop
                    )
                })
        })
        .await;
        assert!(
            matches!(
                &send.created_by,
                fleet_core::scheduled::ScheduledBy::UsageLimit {
                    resets_at: None,
                    ..
                }
            ),
            "{kind:?}: an unknown account gives no quota reset: {:?}",
            send.created_by
        );

        // A switch away from the proxy: no quota, no reset.
        rig.kernel
            .sessions
            .update_endpoint(session, None)
            .await
            .unwrap();
        assert!(endpoints.account_quota(session, &harness).is_none());
        assert_eq!(
            endpoints.quota_reset(session, &harness, None, Some(before_turn_two)),
            None
        );

        let _ = write!(text, "{endpoints:?}");
        for secret in [KEY, "inventory-token-never-read", "ws-synthetic"] {
            assert!(
                !text.contains(secret),
                "{kind:?}: `{secret}` in an event or Debug"
            );
        }
        // The key went only to the management API, never on a turn request.
        for seen in stub.seen() {
            let management = seen.request_line.contains(" /v8/management/");
            assert_eq!(
                seen.header("authorization") == Some(&*format!("Bearer {KEY}")),
                management,
                "{}",
                seen.request_line
            );
        }
    }
}

/// A handoff to Antigravity keeps a native choice made in the lineage
///: a delegate of a native parent, left to fleet's default
/// itself, opens Antigravity natively, never through the proxy default.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_native_lineage_handed_off_to_antigravity_stays_native() {
    let stub = Stub::start().await;
    let agy_opens = Arc::new(Mutex::new(Vec::new()));
    let home = TempDir::new().unwrap();
    let kernel = Kernel::open_with(
        Paths::new(home.path()),
        DaemonConfig::default(),
        DriverRegistry::new()
            .with(Arc::new(Recorder {
                kind: Some(HarnessKind::Fake),
                ..Recorder::default()
            }))
            .with(Arc::new(Recorder {
                kind: Some(HarnessKind::Acp),
                opened: Arc::clone(&agy_opens),
                ..Recorder::default()
            })),
        Supervisor::new(),
        RoutingConfig {
            account_proxies: vec![proxy(&stub, true)],
            antigravity_account_proxy: Some("cpa".into()),
            ..RoutingConfig::default()
        },
    )
    .await
    .expect("kernel opens");
    let cwd = TempDir::new().unwrap();
    let mut native = create_req(cwd.path());
    native.no_endpoint = true;
    let parent = kernel
        .sessions
        .create(&RequestCtx::internal(), native)
        .await
        .unwrap();
    assert_eq!(parent.native_sign_in, Some(true));
    let child = kernel
        .sessions
        .create_child_with(
            &RequestCtx::internal(),
            parent.id,
            create_req(cwd.path()),
            ChildSpec::default(),
        )
        .await
        .unwrap();
    assert_ne!(
        child.native_sign_in,
        Some(true),
        "the delegate left it to fleet"
    );
    kernel
        .sessions
        .queue_handoff(
            true,
            child.id,
            fleet_protocol::HandoffChange::Queue {
                harness: HarnessRef {
                    kind: HarnessKind::Acp,
                    agent: Some("antigravity".into()),
                },
                force: false,
                covers: None,
            },
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
        )
        .await
        .unwrap();
    kernel
        .sessions
        .send_turn(&RequestCtx::internal(), child.id, TurnInput::text("go"))
        .await
        .unwrap();
    let opened = agy_opens
        .lock()
        .last()
        .cloned()
        .expect("Antigravity opened");
    assert!(
        opened.endpoint.is_none(),
        "routed through the proxy: {:?}",
        opened.endpoint.map(|e| e.name)
    );
    let row = kernel.sessions.get(child.id).await.unwrap();
    assert_eq!(row.harness.agent.as_deref(), Some("antigravity"));
    assert_eq!(row.endpoint, None);
    kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ri_handoff_without_replacement_route_is_not_sent() {
    for (via, native_sign_in, headers) in [
        (EndpointVia::Direct, Some(false), true),
        (EndpointVia::Gateway, Some(false), false),
        (EndpointVia::Gateway, None, false),
    ] {
        assert_handoff_route(HandoffRoute::Ri, via, native_sign_in, headers).await;
    }
}

#[tokio::test]
async fn a_saved_handoff_selects_the_route_for_its_resolved_agent() {
    assert_handoff_route(
        HandoffRoute::Resolved,
        EndpointVia::Gateway,
        Some(false),
        false,
    )
    .await;
}

#[tokio::test]
async fn saved_handoff_to_a_required_proxy_agent_is_refused() {
    let target = HandoffRoute::Proxy;
    assert_handoff_route(target, EndpointVia::Gateway, Some(false), false).await;
}

#[derive(PartialEq)]
enum HandoffRoute {
    Proxy,
    Ri,
    Resolved,
}

#[cfg(all(unix, feature = "test-support"))]
#[tokio::test]
async fn a_guarded_open_keeps_the_adapter_build_check_live() {
    use fleet_daemon::config::{AgentBuild, FerricInstall};
    use std::os::unix::fs::symlink;
    let build = TempDir::new().unwrap();
    let bin = build.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    for name in ["cargo", "ferric"] {
        symlink("/bin/sh", bin.join(name)).unwrap();
    }
    let recorder = Recorder {
        kind: Some(HarnessKind::Acp),
        ..Recorder::default()
    };
    let config = DaemonConfig {
        agent_build: AgentBuild::Ferric(FerricInstall::inspect(build.path()).unwrap()),
        ..DaemonConfig::default()
    };
    let rig = rig_with_config(RoutingConfig::default(), recorder, config).await;
    let mut ctx = RequestCtx::internal();
    ctx.caller = Caller::Unverified {
        conflicting_session_evidence: false,
    };
    let mut req = create_req(rig.cwd.path());
    req.harness = HarnessRef::new(HarnessKind::Acp);
    req.permission_mode = Some(PermissionMode::Plan);
    rig.kernel
        .handle(&ctx, RequestBody::CreateSession(req))
        .await
        .unwrap();
    let opened = rig.last_open();
    let check = opened.check_open.unwrap();
    rig.kernel.sessions.lower_an_authority_floor();
    assert!(matches!(
        opened.launch_check.unwrap()(),
        Err(HarnessError::AuthorityChanged)
    ));
    check().unwrap();
    std::fs::rename(bin.join("cargo"), bin.join("retired")).unwrap();
    assert!(matches!(check(), Err(HarnessError::Unavailable(_))));
    rig.kernel.shutdown().await;
}

async fn assert_handoff_route(
    target: HandoffRoute,
    via: EndpointVia,
    native_sign_in: Option<bool>,
    headers: bool,
) {
    let recorder = Recorder {
        kind: Some(HarnessKind::Acp),
        ..Recorder::default()
    };
    let default = Arc::clone(&recorder.default_antigravity);
    let required = Arc::clone(&recorder.require_proxy);
    let mut routes = RoutingConfig::default();
    if target == HandoffRoute::Proxy {
        routes = agy_lineage_routes(&Stub::start().await);
    }
    let rig = rig_with_recorder(routes, recorder).await;
    let ri = target == HandoffRoute::Ri;
    let mut route = profile("route", "https://chat.example.test/v1", via);
    route.api = if ri {
        EndpointApi::OpenAiChat
    } else {
        EndpointApi::Gemini
    };
    if headers {
        route.headers.insert("x-test".into(), "fixture".into());
    }
    let endpoints = &rig.kernel.deps.endpoints;
    let endpoint = match target {
        HandoffRoute::Proxy => profile_id("cpa-gemini"),
        _ => endpoints.put(route).await.unwrap().profile.id,
    };
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let request = || CreateSession {
        harness: HarnessRef {
            kind: HarnessKind::Acp,
            agent: Some(if ri { "codex-acp" } else { "custom" }.into()),
        },
        permission_mode: Some(PermissionMode::FullAccess),
        endpoint: Some(endpoint),
        ..create_req(rig.cwd.path())
    };
    let parent = sessions.create(&ctx, request()).await.unwrap();
    let child = sessions
        .create_child(&ctx, parent.id, request())
        .await
        .unwrap();
    assert_eq!(child.endpoint, Some(endpoint));
    assert_eq!(child.native_sign_in, Some(false));
    if native_sign_in.is_none() {
        sessions.park(child.id).await.unwrap();
        let mut saved = sessions.get(child.id).await.unwrap();
        saved.native_sign_in = native_sign_in;
        rig.kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertSession(saved))
            .await
            .unwrap();
    }
    sessions
        .queue_handoff(
            true,
            child.id,
            fleet_protocol::HandoffChange::Queue {
                harness: HarnessRef {
                    kind: HarnessKind::Acp,
                    agent: ri.then(|| "ri".into()),
                },
                force: false,
                covers: None,
            },
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
        )
        .await
        .unwrap();
    default.store(!ri, Ordering::Relaxed);
    required.store(target == HandoffRoute::Proxy, Ordering::Relaxed);
    rig.opened.lock().clear();
    let sent = sessions
        .send_turn(&ctx, child.id, TurnInput::text("go"))
        .await;
    let launches = rig
        .opened
        .lock()
        .iter()
        .filter(|open| open.session == child.id)
        .count();
    let saved = sessions.get(child.id).await.unwrap();
    if target == HandoffRoute::Resolved {
        sent.unwrap();
    } else {
        assert_eq!(launches, 0, "handoff must not launch a child");
        assert!(sent.unwrap_err().not_sent);
        assert_eq!(saved.harness, child.harness);
    }
    assert_eq!(saved.endpoint, Some(endpoint));
    rig.kernel.shutdown().await;
}

/// An ancestor that opts into native sign-in after the handoff's first
/// lineage check: the route check under the permit refuses the routed
/// open, and the stored row stays the old one (the target is never stored
/// without its transition).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_route_refused_handoff_open_keeps_the_old_row() {
    let stub = Stub::start().await;
    let home = TempDir::new().unwrap();
    let kernel = Kernel::open_with(
        Paths::new(home.path()),
        DaemonConfig::default(),
        DriverRegistry::new()
            .with(Arc::new(Recorder {
                kind: Some(HarnessKind::Fake),
                ..Recorder::default()
            }))
            .with(Arc::new(Recorder {
                kind: Some(HarnessKind::Acp),
                ..Recorder::default()
            })),
        Supervisor::new(),
        RoutingConfig {
            account_proxies: vec![proxy(&stub, true)],
            antigravity_account_proxy: Some("cpa".into()),
            ..RoutingConfig::default()
        },
    )
    .await
    .expect("kernel opens");
    let cwd = TempDir::new().unwrap();
    let parent = kernel
        .sessions
        .create(&RequestCtx::internal(), create_req(cwd.path()))
        .await
        .unwrap();
    assert_ne!(parent.native_sign_in, Some(true));
    let child = kernel
        .sessions
        .create_child_with(
            &RequestCtx::internal(),
            parent.id,
            create_req(cwd.path()),
            ChildSpec::default(),
        )
        .await
        .unwrap();
    kernel
        .sessions
        .queue_handoff(
            true,
            child.id,
            fleet_protocol::HandoffChange::Queue {
                harness: HarnessRef {
                    kind: HarnessKind::Acp,
                    agent: Some("antigravity".into()),
                },
                force: false,
                covers: None,
            },
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
        )
        .await
        .unwrap();
    let (reached, release) = kernel.sessions.reopen_prepared_pause().arm(child.id);
    let sending = {
        let kernel = Arc::clone(&kernel);
        let id = child.id;
        tokio::spawn(async move {
            kernel
                .sessions
                .send_turn(&RequestCtx::internal(), id, TurnInput::text("go"))
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(10), reached)
        .await
        .unwrap()
        .unwrap();
    kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::UpdateSessionEndpoint {
                id: parent.id,
                endpoint: None,
            },
        )
        .await
        .unwrap();
    let _ = release.send(());
    sending.await.unwrap().expect_err("the route check refuses");
    let row = kernel.sessions.get(child.id).await.unwrap();
    assert_eq!(row.harness.kind, HarnessKind::Fake, "the old row: {row:?}");
    assert!(
        row.handoff.as_ref().is_none_or(|h| h.due.is_none()),
        "no debt for a transition never stored: {:?}",
        row.handoff
    );
    kernel.shutdown().await;
}
