//! Slice 5.2/5.3 wiring: the per-session HTTP MCP route for injected tools,
//! and the API additions behind it (pending approvals and capabilities on
//! `get_session_detail` / `open_session`, `list_harnesses`, the MCP endpoint
//! in `daemon_status`).
//!
//! The harness here looks like an ACP agent to the daemon (no in-band tools,
//! HTTP MCP available) but is the fake underneath, so a prompt can call the
//! injected tools with `!tool` lines.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]
#![allow(
    clippy::assert_is_empty,
    reason = "\"nothing is pending\" reads better than comparing with an empty array"
)]

use crate::test_tempdir as tempfile;

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use fleet_core::event::{Decision, DecisionEffect, TurnInput};
use fleet_core::model::{HarnessKind, Session, SessionState};
use fleet_core::{Capabilities, SessionId};
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::fake::FakeDriver;
use fleet_harness::spi::AgentInfo;
use fleet_harness::{
    EventSink, HarnessDriver, HarnessError, HarnessSession, McpHttpRoute, SessionSpec,
};
use fleet_proc::Supervisor;
use fleet_protocol::request::{CreateSession, RequestBody};
use fleet_protocol::response::ResponseBody;
use http_body_util::{BodyExt as _, Full};
use hyper::{Method, Request, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use parking_lot::Mutex;
use serde_json::{Value, json};
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);

/// What the driver saw at `open`, per session.
type Seen = Arc<Mutex<Vec<(SessionId, Option<McpHttpRoute>, bool)>>>;

/// The fake harness presenting ACP-like capabilities; records the HTTP route
/// each session was opened with. An agent named `fail-open` cannot start.
struct AcpLike {
    inner: FakeDriver,
    seen: Seen,
    select_catalog: Mutex<Vec<fleet_core::capabilities::SelectOptionInfo>>,
}

#[async_trait]
impl HarnessDriver for AcpLike {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        Capabilities {
            in_band_tools: false,
            mcp_http: true,
            ..self.inner.capabilities(agent)
        }
    }

    fn agents(&self) -> Vec<AgentInfo> {
        vec![
            AgentInfo {
                unavailable_reason: None,
                antigravity_preset: None,
                id: "alpha".into(),
                display_name: "Alpha Agent".into(),
            },
            AgentInfo {
                unavailable_reason: None,
                antigravity_preset: None,
                id: "beta".into(),
                display_name: "Beta Agent".into(),
            },
        ]
    }

    fn default_agent(&self) -> Option<String> {
        Some("alpha".into())
    }

    fn select_options_for_route(
        &self,
        _agent: Option<&str>,
        _endpoint: Option<fleet_core::EndpointId>,
    ) -> Vec<fleet_core::capabilities::SelectOptionInfo> {
        self.select_catalog.lock().clone()
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        self.seen.lock().push((
            spec.session,
            spec.tools.as_ref().and_then(|t| t.http.clone()),
            spec.tools.is_some(),
        ));
        if spec.harness.agent.as_deref() == Some("fail-open") {
            return Err(HarnessError::Launch {
                program: "fake".into(),
                message: "refusing to start".into(),
            });
        }
        self.inner.open(spec, sink).await
    }
}

struct Rig {
    kernel: Arc<Kernel>,
    seen: Seen,
    cwd: TempDir,
    _home: TempDir,
}

async fn rig() -> Rig {
    rig_with_selects(Vec::new()).await
}

async fn rig_with_selects(selects: Vec<fleet_core::capabilities::SelectOptionInfo>) -> Rig {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let seen = Seen::default();
    let drivers = DriverRegistry::new().with(Arc::new(AcpLike {
        inner: FakeDriver::default(),
        seen: Arc::clone(&seen),
        select_catalog: Mutex::new(selects),
    }));
    let kernel = fleet_daemon::test_support::open(
        Paths::new(home.path()),
        DaemonConfig::default(),
        drivers,
        Supervisor::new(),
    )
    .await
    .expect("kernel opens");
    Rig {
        kernel,
        seen,
        cwd,
        _home: home,
    }
}

/// Built from JSON so the test does not name every optional field.
fn request(cwd: &Path, agent: &str, prompt: Option<&str>) -> CreateSession {
    let mut body = json!({"harness": {"kind": "fake", "agent": agent}, "cwd": cwd});
    if let Some(prompt) = prompt {
        body["initial_prompt"] = serde_json::to_value(TurnInput::text(prompt)).unwrap();
    }
    serde_json::from_value(body).expect("a valid create_session")
}

impl Rig {
    async fn create(&self, agent: &str, prompt: Option<&str>) -> Session {
        self.kernel
            .sessions
            .create(
                &RequestCtx::internal(),
                request(self.cwd.path(), agent, prompt),
            )
            .await
            .expect("create")
    }

    async fn wait_state(&self, id: SessionId, what: &str, pred: impl Fn(&SessionState) -> bool) {
        let start = Instant::now();
        loop {
            let state = self.kernel.sessions.get(id).await.unwrap().state;
            if pred(&state) {
                return;
            }
            assert!(
                start.elapsed() < WAIT,
                "timed out waiting for {what}; state {state:?}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn route_of(&self, id: SessionId) -> Option<McpHttpRoute> {
        self.seen
            .lock()
            .iter()
            .rev()
            .find(|(s, ..)| *s == id)
            .and_then(|(_, route, _)| route.clone())
    }

    async fn detail(&self, id: SessionId) -> fleet_protocol::response::SessionDetail {
        match self
            .kernel
            .handle(
                &RequestCtx::internal(),
                RequestBody::GetSessionDetail { id },
            )
            .await
            .unwrap()
        {
            ResponseBody::SessionDetail(detail) => *detail,
            other => panic!("unexpected {other:?}"),
        }
    }
}

// ---- raw HTTP ---------------------------------------------------------------

pub(super) struct Reply {
    pub(super) status: StatusCode,
    pub(super) headers: hyper::HeaderMap,
    pub(super) body: String,
}

pub(super) async fn post(
    url: &str,
    bearer: &str,
    session: Option<&str>,
    body: Value,
    id: Option<u64>,
) -> Reply {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri(url)
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("authorization", format!("Bearer {bearer}"));
    if let Some(session) = session {
        builder = builder.header("mcp-session-id", session);
    }
    let request = builder
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap();
    let response = tokio::time::timeout(WAIT, client.request(request))
        .await
        .expect("request timed out")
        .expect("request failed");
    let status = response.status();
    let headers = response.headers().clone();
    let mut stream = response.into_body();
    let mut text = String::new();
    while let Some(frame) = tokio::time::timeout(WAIT, stream.frame())
        .await
        .expect("body timed out")
    {
        if let Ok(data) = frame.unwrap().into_data() {
            text.push_str(&String::from_utf8_lossy(&data));
        }
        if let Some(id) = id
            && messages(&text).iter().any(|m| m["id"] == id)
        {
            break;
        }
    }
    Reply {
        status,
        headers,
        body: text,
    }
}

pub(super) fn messages(body: &str) -> Vec<Value> {
    let mut found: Vec<Value> = body
        .lines()
        .filter_map(|l| l.strip_prefix("data:"))
        .filter_map(|d| serde_json::from_str(d.trim()).ok())
        .collect();
    if found.is_empty()
        && let Ok(v) = serde_json::from_str::<Value>(body)
    {
        found.push(v);
    }
    found
}

fn reply_to(reply: &Reply, id: u64) -> Value {
    messages(&reply.body)
        .into_iter()
        .find(|m| m["id"] == id)
        .unwrap_or_else(|| panic!("no reply {id} in {:?}", reply.body))
}

// ---- the per-session route --------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_route_is_granted_until_the_listener_is_up() {
    let rig = rig().await;
    let session = rig.create("alpha", None).await;
    let seen = rig.seen.lock().clone();
    assert_eq!(seen.len(), 1);
    // No in-band tools, no route to offer: the agent gets no fleet tools.
    assert!(!seen[0].2, "no tools injected");
    assert!(rig.route_of(session.id).is_none());
    assert!(rig.kernel.broker.routes().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_session_gets_its_own_token_and_it_dies_with_the_harness() {
    let rig = rig().await;
    let routes = rig.kernel.broker.routes();
    routes.set_endpoint("http://127.0.0.1:1/s/mcp");

    let a = rig.create("alpha", None).await;
    let b = rig.create("beta", None).await;
    let (ra, rb) = (rig.route_of(a.id).unwrap(), rig.route_of(b.id).unwrap());
    assert_eq!(ra.url, "http://127.0.0.1:1/s/mcp");
    assert_ne!(ra.bearer, rb.bearer);
    assert_eq!(routes.session_of(&ra.bearer), Some(a.id));
    assert_eq!(routes.session_of(&rb.bearer), Some(b.id));
    assert_eq!(routes.len(), 2);

    // Parking ends the harness: its token is revoked, the other's is not.
    rig.kernel.sessions.park(a.id).await.unwrap();
    rig.wait_state(a.id, "parked", |s| matches!(s, SessionState::Parked))
        .await;
    assert_eq!(routes.session_of(&ra.bearer), None);
    assert_eq!(routes.session_of(&rb.bearer), Some(b.id));

    // Resuming opens a new harness with a new token.
    rig.kernel
        .sessions
        .send_turn(&RequestCtx::internal(), a.id, TurnInput::text("again"))
        .await
        .unwrap();
    let ra2 = rig.route_of(a.id).unwrap();
    assert_ne!(ra2.bearer, ra.bearer);
    assert_eq!(routes.session_of(&ra.bearer), None, "old token stays dead");
    assert_eq!(routes.session_of(&ra2.bearer), Some(a.id));

    // Stopping revokes too.
    rig.kernel
        .sessions
        .stop_scoped(b.id, fleet_protocol::StopScope::Session)
        .await
        .unwrap();
    rig.wait_state(b.id, "stopped", |s| matches!(s, SessionState::Stopped))
        .await;
    assert_eq!(routes.session_of(&rb.bearer), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_harness_that_fails_to_open_leaves_no_token_behind() {
    let rig = rig().await;
    let routes = rig.kernel.broker.routes();
    routes.set_endpoint("http://127.0.0.1:1/s/mcp");
    let failed = rig
        .kernel
        .sessions
        .create(
            &RequestCtx::internal(),
            request(rig.cwd.path(), "fail-open", None),
        )
        .await;
    assert!(failed.is_err());
    assert_eq!(rig.seen.lock().len(), 1, "the driver was asked to open");
    assert!(routes.is_empty(), "the granted token was released");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_route_serves_the_broker_tools_over_http_and_rejects_bad_tokens() {
    let rig = rig().await;
    let routes = rig.kernel.broker.routes();
    let server = fleet_mcp::bind_session_route("127.0.0.1:0".parse().unwrap(), routes.clone())
        .await
        .unwrap();
    let addr = server.local_addr().unwrap();
    routes.set_endpoint(format!("http://{addr}{}", fleet_mcp::SESSION_ROUTE_PATH));
    let shutdown = server.shutdown_token();
    tokio::spawn(server.serve());

    let session = rig.create("alpha", None).await;
    let route = rig.route_of(session.id).expect("route injected");
    let init = json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
        "protocolVersion": "2025-03-26", "capabilities": {},
        "clientInfo": {"name": "route-test", "version": "0"}}});
    let opened = post(&route.url, &route.bearer, None, init.clone(), Some(1)).await;
    assert_eq!(opened.status, StatusCode::OK, "{}", opened.body);
    let mcp_session = opened
        .headers
        .get("mcp-session-id")
        .expect("mcp session id")
        .to_str()
        .unwrap()
        .to_owned();
    let initialized = post(
        &route.url,
        &route.bearer,
        Some(&mcp_session),
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        None,
    )
    .await;
    assert!(initialized.status.is_success());

    // tools/list: the session-bound fleet tools.
    let list = post(
        &route.url,
        &route.bearer,
        Some(&mcp_session),
        json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}),
        Some(2),
    )
    .await;
    let list = reply_to(&list, 2);
    let mut names: Vec<&str> = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    names.sort_unstable();
    assert_eq!(
        names,
        [
            "fleet_delegate",
            "fleet_delegate_message",
            "fleet_delegate_output",
            "fleet_delegate_stop",
            "fleet_delegates",
            "fleet_get_base_branch",
            "fleet_send_focused_response",
            "fleet_send_message",
            "fleet_session_usage",
            "fleet_sessions",
            "fleet_set_base_branch",
        ]
    );
    let delegates = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "fleet_delegates")
        .unwrap();
    let properties = delegates["inputSchema"]["properties"].as_object().unwrap();
    assert_eq!(properties.len(), 4);
    for name in ["cursor", "limit", "status", "under"] {
        assert!(properties.contains_key(name));
    }
    assert!(
        delegates["description"]
            .as_str()
            .unwrap()
            .contains("notice_overdue")
    );

    // tools/call fleet_delegates: runs as *this* session (no arguments say so).
    let call = post(
        &route.url,
        &route.bearer,
        Some(&mcp_session),
        json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": {"name": "fleet_delegates", "arguments": {}}}),
        Some(3),
    )
    .await;
    let call = reply_to(&call, 3);
    assert_eq!(call["result"]["isError"], false, "{call}");
    let text = call["result"]["content"][0]["text"].as_str().unwrap();
    let out: Value = serde_json::from_str(text).unwrap();
    assert_eq!(out["ok"], true, "{out}");

    // Wrong and unknown tokens: 401, no MCP processing.
    for bad in ["not-a-token-0123456789", "", &format!("{}0", route.bearer)] {
        let denied = post(&route.url, bad, None, init.clone(), None).await;
        assert_eq!(denied.status, StatusCode::UNAUTHORIZED, "{bad:?}");
        assert!(!denied.body.contains("jsonrpc"));
    }

    // The harness exits: the token stops working immediately, even on the
    // established MCP session.
    rig.kernel.sessions.park(session.id).await.unwrap();
    rig.wait_state(session.id, "parked", |s| matches!(s, SessionState::Parked))
        .await;
    let after = post(
        &route.url,
        &route.bearer,
        Some(&mcp_session),
        json!({"jsonrpc": "2.0", "id": 4, "method": "tools/list"}),
        None,
    )
    .await;
    assert_eq!(after.status, StatusCode::UNAUTHORIZED);
    let reinit = post(&route.url, &route.bearer, None, init, None).await;
    assert_eq!(reinit.status, StatusCode::UNAUTHORIZED);
    shutdown.cancel();
}

/// The largest prompt any configuration accepts travels over the HTTP route
/// (its body cap is twice that bound), so a prompt at the limit reaches the
/// tool and one past it gets the tool's own limit error, never a 413.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_prompt_at_the_largest_limit_crosses_the_http_route() {
    let rig = rig().await;
    let max = u64::from(fleet_core::limits::MAX_PROMPT_BYTES);
    rig.kernel
        .handle(
            &fleet_daemon::ctx::RequestCtx::internal(),
            fleet_protocol::RequestBody::SetLimits {
                changes: vec![fleet_protocol::LimitChange {
                    key: "max_prompt_bytes".into(),
                    value: Some(max),
                }],
            },
        )
        .await
        .expect("the bound itself is accepted");
    let routes = rig.kernel.broker.routes();
    let server = fleet_mcp::bind_session_route("127.0.0.1:0".parse().unwrap(), routes.clone())
        .await
        .unwrap();
    let addr = server.local_addr().unwrap();
    routes.set_endpoint(format!("http://{addr}{}", fleet_mcp::SESSION_ROUTE_PATH));
    let shutdown = server.shutdown_token();
    tokio::spawn(server.serve());

    let session = rig.create("alpha", None).await;
    let route = rig.route_of(session.id).expect("route injected");
    let init = json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
        "protocolVersion": "2025-03-26", "capabilities": {},
        "clientInfo": {"name": "route-test", "version": "0"}}});
    let opened = post(&route.url, &route.bearer, None, init, Some(1)).await;
    let mcp_session = opened
        .headers
        .get("mcp-session-id")
        .expect("mcp session id")
        .to_str()
        .unwrap()
        .to_owned();
    post(
        &route.url,
        &route.bearer,
        Some(&mcp_session),
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        None,
    )
    .await;
    // `fleet_delegate_message` checks the message's size before its target,
    // so a message to no delegate shows which check answered.
    let send = |id: u64, len: usize| {
        let body = json!({"jsonrpc": "2.0", "id": id, "method": "tools/call",
            "params": {"name": "fleet_delegate_message",
                "arguments": {"delegate": "nobody", "message": "x".repeat(len)}}});
        let (url, bearer, mcp) = (route.url.clone(), route.bearer.clone(), mcp_session.clone());
        async move { post(&url, &bearer, Some(&mcp), body, Some(id)).await }
    };
    let len = usize::try_from(max).unwrap();
    let at_limit = send(2, len).await;
    assert_eq!(
        at_limit.status,
        StatusCode::OK,
        "a prompt at the limit was refused by HTTP"
    );
    let text = reply_to(&at_limit, 2)["result"]["content"][0]["text"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        text.contains("not a valid id"),
        "it passed the size check: {text}"
    );
    let over = send(3, len + 1).await;
    assert_eq!(
        over.status,
        StatusCode::OK,
        "one byte more must reach the tool"
    );
    let text = reply_to(&over, 3)["result"]["content"][0]["text"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        text.contains(&format!("is {} bytes; the limit is {max}", len + 1)),
        "the tool's own limit error: {text}"
    );
    shutdown.cancel();
}

// ---- API additions ------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn detail_and_open_report_pending_approvals_and_capabilities() {
    let rig = rig().await;
    let session = rig.create("fake:tools=1,approval=1", None).await;

    // Idle and live: capabilities are known, nothing is pending.
    let idle = rig.detail(session.id).await;
    let caps = idle
        .capabilities
        .expect("a live session reports capabilities");
    assert!(caps.mcp_http && !caps.in_band_tools);
    assert!(idle.pending_approvals.is_empty());

    rig.kernel
        .sessions
        .send_turn(&RequestCtx::internal(), session.id, TurnInput::text("go"))
        .await
        .unwrap();
    rig.wait_state(session.id, "awaiting approval", |s| {
        matches!(s, SessionState::AwaitingApproval { .. })
    })
    .await;

    let blocked = rig.detail(session.id).await;
    assert_eq!(blocked.session.id, session.id);
    assert_eq!(blocked.pending_approvals.len(), 1);
    let request = blocked.pending_approvals[0].clone();
    assert!(!request.options.is_empty());

    // The same answer comes with an opened snapshot.
    let snapshot = rig
        .kernel
        .sessions
        .open_snapshot(session.id, 10, false)
        .await
        .unwrap();
    assert_eq!(snapshot.pending_approvals, blocked.pending_approvals);
    assert_eq!(snapshot.capabilities, blocked.capabilities);

    // Answering clears it.
    let allow = request
        .options
        .iter()
        .find(|o| o.effect == DecisionEffect::AllowOnce)
        .expect("an allow option");
    rig.kernel
        .sessions
        .respond(
            session.id,
            request.id,
            Decision::Selected {
                option: allow.id.clone(),
                effect: allow.effect,
                message: None,
            },
        )
        .await
        .unwrap();
    rig.wait_state(session.id, "idle again", |s| {
        matches!(s, SessionState::Idle)
    })
    .await;
    assert!(rig.detail(session.id).await.pending_approvals.is_empty());

    // Parked: no live actor, so nothing live to report.
    rig.kernel.sessions.park(session.id).await.unwrap();
    rig.wait_state(session.id, "parked", |s| matches!(s, SessionState::Parked))
        .await;
    let cold = rig.detail(session.id).await;
    assert!(cold.capabilities.is_none() && cold.pending_approvals.is_empty());
    let cold_open = rig
        .kernel
        .sessions
        .open_snapshot(session.id, 10, false)
        .await
        .unwrap();
    assert!(cold_open.capabilities.is_none() && cold_open.pending_approvals.is_empty());

    // An unknown session is not_found, as for get_session.
    let missing = rig
        .kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::GetSessionDetail {
                id: SessionId::new(),
            },
        )
        .await;
    assert!(missing.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_harnesses_reports_drivers_agents_and_static_capabilities() {
    let rig = rig().await;
    let body = rig
        .kernel
        .handle(&RequestCtx::internal(), RequestBody::ListHarnesses)
        .await
        .unwrap();
    let ResponseBody::Harnesses(harnesses) = body else {
        panic!("unexpected {body:?}");
    };
    assert_eq!(harnesses.len(), 1);
    let fake = &harnesses[0];
    assert_eq!(fake.kind, HarnessKind::Fake);
    assert_eq!(fake.default_agent.as_deref(), Some("alpha"));
    let agents: Vec<(&str, &str)> = fake
        .agents
        .iter()
        .map(|a| (a.id.as_str(), a.display_name.as_str()))
        .collect();
    assert_eq!(agents, [("alpha", "Alpha Agent"), ("beta", "Beta Agent")]);
    assert!(fake.capabilities.mcp_http);
    assert!(fake.agents.iter().all(|a| a.capabilities.mcp_http));
}

#[tokio::test]
async fn oversized_selects_do_not_break_list_harnesses() {
    let selects = serde_json::from_value(json!([
        {"id": "oversize", "name": "Oversize", "values": [{"id": "x".repeat(fleet_protocol::MAX_FRAME_LEN), "name": "Large"}]},
        {"id": "small", "name": "Small", "values": [{"id": "ok", "name": "OK"}]}
    ])).unwrap();
    let rig = rig_with_selects(selects).await;
    let body = rig
        .kernel
        .handle(&RequestCtx::internal(), RequestBody::ListHarnesses)
        .await
        .unwrap();
    assert!(serde_json::to_vec(&body).unwrap().len() < fleet_protocol::MAX_FRAME_LEN);
    let ResponseBody::Harnesses(harnesses) = body else {
        panic!("expected harnesses")
    };
    let ids: Vec<_> = harnesses[0].agents[0]
        .select_options
        .iter()
        .map(|option| option.id.as_str())
        .collect();
    assert_eq!(ids, ["small"]);
}
