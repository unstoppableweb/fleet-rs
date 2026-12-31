//! Session-level tests: the real driver, pool, connection and actor against
//! a scripted app-server on `tokio::io::duplex`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use compact_str::CompactString;
use fleet_core::SessionId;
use fleet_core::event::{
    ApprovalRequest, Decision, DecisionEffect, EventKind, Item, ItemBody, Severity, TurnInput,
    TurnOutcome,
};
use fleet_core::model::{HarnessKind, NativeRef, PermissionMode};
use fleet_core::session_credential::SessionCredential;
use fleet_core::{RequestId, TurnId};
use fleet_harness::sink::{EventSink, EventStream, HarnessEvent, channel};
use fleet_harness::tools::{InjectedTools, ToolDef, ToolHost, ToolOutput};
use fleet_harness::{CloseMode, HarnessDriver, HarnessError, HarnessSession, SessionSpec};
use serde_json::{Value, json};
use tokio::io::split;
use tokio::sync::{Notify, mpsc};

use crate::CodexDriver;
use crate::connection::tests::Server;
use crate::connection::{Connection, ConnectionConfig, ExitProbe};
use crate::driver::CodexConfig;
use crate::error::CodexError;
use crate::framing::LineReader;
use crate::plan_mode::{DEFAULT_MODE_DEVELOPER_INSTRUCTIONS, ProposalMode};
use crate::pool::tests::{OwnPid, hold_log};
use crate::process::{Connector, Process, ProcessControl, SpawnProfile};

#[derive(Debug)]
struct ReapGate {
    started: Notify,
    confirm: Notify,
}

#[derive(Debug)]
struct TestControl {
    gate: Option<Arc<ReapGate>>,
    stop_fails: Arc<AtomicBool>,
}

#[async_trait]
impl ProcessControl for TestControl {
    async fn shutdown(&self) -> Result<(), CodexError> {
        if let Some(gate) = &self.gate {
            gate.started.notify_one();
            gate.confirm.notified().await;
        }
        if self.stop_fails.load(Ordering::SeqCst) {
            Err(CodexError::Shutdown("synthetic reap failure".into()))
        } else {
            Ok(())
        }
    }
}

#[derive(Clone, Default)]
enum HomeReply {
    #[default]
    FromEnv,
    Missing,
    Explicit(String),
}

/// Hands every started fake process's server end to the test.
struct ChannelConnector {
    servers: mpsc::UnboundedSender<Server>,
    connection: parking_lot::Mutex<Option<Connection>>,
    spawn_profile: parking_lot::Mutex<Option<SpawnProfile>>,
    reap_gate: parking_lot::Mutex<Option<Arc<ReapGate>>>,
    observe_connection: parking_lot::Mutex<Option<tokio::sync::oneshot::Sender<Connection>>>,
    close_first_while_ferric_fails: parking_lot::Mutex<Option<Arc<AtomicBool>>>,
    connects: AtomicUsize,
    inbox_capacity: usize,
    writer_queue: usize,
    stop_fails: Arc<AtomicBool>,
    home_reply: parking_lot::Mutex<HomeReply>,
    user_agent: parking_lot::Mutex<&'static str>,
    probe: parking_lot::Mutex<Option<Arc<dyn ExitProbe>>>,
}

#[async_trait]
impl Connector for ChannelConnector {
    async fn connect(&self, profile: &SpawnProfile) -> Result<Process, CodexError> {
        self.connects.fetch_add(1, Ordering::SeqCst);
        *self.spawn_profile.lock() = Some(profile.clone());
        let (client_io, server_io) = tokio::io::duplex(256 * 1024);
        let (cr, cw) = split(client_io);
        let (sr, sw) = split(server_io);
        let mut server = Server::new(LineReader::new(sr, 1 << 20), sw);
        server.user_agent = *self.user_agent.lock();
        server.auto_config();
        let cfg = ConnectionConfig {
            stall_timeout: Duration::from_millis(500),
            thread_inbox_capacity: self.inbox_capacity,
            writer_queue: self.writer_queue,
            ..ConnectionConfig::default()
        };
        let home = profile
            .env()
            .iter()
            .find(|(name, _)| name == "CODEX_HOME")
            .and_then(|(_, value)| value.as_deref());
        let reply = self.home_reply.lock().clone();
        let reported_home = match &reply {
            HomeReply::FromEnv => Some(home.unwrap_or("/h")),
            HomeReply::Missing => None,
            HomeReply::Explicit(home) => Some(home.as_str()),
        };
        let probe = self.probe.lock().clone();
        let (connection, ()) = tokio::join!(
            async { Connection::connect(cr, cw, cfg, probe).await },
            server.handshake_with_home(reported_home)
        );
        let connection = connection?;
        if let Some(ready) = self.close_first_while_ferric_fails.lock().take() {
            ready.store(false, Ordering::Relaxed);
            connection.close("test connection closed before lease");
        }
        *self.connection.lock() = Some(connection.clone());
        if let Some(observe) = self.observe_connection.lock().take() {
            let _ = observe.send(connection.clone());
        }
        let _ = self.servers.send(server);
        Ok(Process {
            connection,
            control: Box::new(TestControl {
                gate: self.reap_gate.lock().clone(),
                stop_fails: Arc::clone(&self.stop_fails),
            }),
        })
    }
}

struct Rig {
    driver: CodexDriver,
    servers: mpsc::UnboundedReceiver<Server>,
    connector: Arc<ChannelConnector>,
}

fn rig(cfg: CodexConfig) -> Rig {
    rig_with_inbox(cfg, ConnectionConfig::default().thread_inbox_capacity)
}

fn rig_with_inbox(cfg: CodexConfig, inbox_capacity: usize) -> Rig {
    rig_with(
        cfg,
        inbox_capacity,
        ConnectionConfig::default().writer_queue,
    )
}

fn rig_with(cfg: CodexConfig, inbox_capacity: usize, writer_queue: usize) -> Rig {
    let (tx, rx) = mpsc::unbounded_channel();
    let connector = Arc::new(ChannelConnector {
        servers: tx,
        connection: parking_lot::Mutex::new(None),
        spawn_profile: parking_lot::Mutex::new(None),
        reap_gate: parking_lot::Mutex::new(None),
        observe_connection: parking_lot::Mutex::new(None),
        close_first_while_ferric_fails: parking_lot::Mutex::new(None),
        connects: AtomicUsize::new(0),
        inbox_capacity,
        writer_queue,
        stop_fails: Arc::default(),
        home_reply: parking_lot::Mutex::new(HomeReply::default()),
        user_agent: parking_lot::Mutex::new("fake/0.144.0"),
        probe: parking_lot::Mutex::new(None),
    });
    let driver = CodexDriver::with_connector(cfg, Arc::clone(&connector) as Arc<dyn Connector>);
    Rig {
        driver,
        servers: rx,
        connector,
    }
}

fn test_config() -> CodexConfig {
    CodexConfig {
        disable_ambient_mcp: false,
        request_timeout: Duration::from_secs(5),
        interrupt_grace: Duration::from_millis(150),
        ..CodexConfig::default()
    }
}

fn spec() -> SessionSpec {
    let mut s = SessionSpec::new(SessionId::new(), HarnessKind::Codex, "/work/tree".into());
    s.model = Some("gpt-test".into());
    s
}

fn watch_ferric(spec: &mut SessionSpec) -> Arc<AtomicBool> {
    let ready = Arc::new(AtomicBool::new(true));
    let check = Arc::clone(&ready);
    spec.check_open = Some(Arc::new(move || {
        if check.load(Ordering::Relaxed) {
            Ok(())
        } else {
            Err(HarnessError::Unavailable("ferric setup required".into()))
        }
    }));
    ready
}

#[tokio::test]
async fn ferric_failure_refuses_turn_on_an_open_codex_thread() {
    let mut rig = rig(test_config());
    let mut spec = spec();
    let ready = watch_ferric(&mut spec);
    let mut server = None;
    let opened = rig.open(&mut server, spec, "ferric-thread").await;
    ready.store(false, Ordering::Relaxed);
    let started = opened
        .session
        .start_turn(TurnId::new(), TurnInput::text("probe"))
        .await;
    assert!(
        matches!(started, Err(HarnessError::Unavailable(_))),
        "{started:?}"
    );
}

struct Opened {
    session: Arc<dyn HarnessSession>,
    events: EventStream,
}

impl Opened {
    /// Waits until `count` steers wait in the actor for the Codex turn id.
    async fn shared_waits_for_steers(&self, count: usize) {
        let shared = super::test_registry::shared_of(&self.session);
        tokio::time::timeout(Duration::from_secs(5), async {
            while shared.lock().deferred_steers != count {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the steer reached the actor");
    }
}

impl Rig {
    /// Opens a session; `server` is the (possibly shared) process end.
    async fn open(
        &mut self,
        server: &mut Option<Server>,
        spec: SessionSpec,
        thread_id: &str,
    ) -> Opened {
        self.open_with_capacity(server, spec, thread_id, 256)
            .await
            .0
    }

    async fn open_with_capacity(
        &mut self,
        server: &mut Option<Server>,
        spec: SessionSpec,
        thread_id: &str,
        capacity: usize,
    ) -> (Opened, EventSink) {
        let (sink, mut events) = channel(capacity);
        let filler = sink.clone();
        let driver = self.driver.clone();
        let open = tokio::spawn(async move { driver.open(spec, sink).await });
        if server.is_none() {
            *server = Some(self.servers.recv().await.unwrap());
        }
        let srv = server.as_mut().unwrap();
        srv.answer_thread_start(thread_id).await;
        let session = open.await.unwrap().unwrap();
        // The resume handle is announced first.
        assert!(
            matches!(next(&mut events).await, HarnessEvent::NativeRef(n) if n.id.as_deref() == Some(thread_id))
        );
        (Opened { session, events }, filler)
    }
}

/// The next event, command reports excepted (every session asks for its
/// skills when it opens; the tests of other features do not care). The skills
/// tests use [`next_any`].
async fn next(events: &mut EventStream) -> HarnessEvent {
    loop {
        match next_any(events).await {
            HarnessEvent::Commands(_) => {}
            HarnessEvent::LocalTurnEnd {
                turn,
                outcome,
                usage,
            } => {
                return HarnessEvent::Event(EventKind::TurnEnded {
                    turn,
                    outcome,
                    usage,
                });
            }
            other => return other,
        }
    }
}

/// The next event of any kind.
async fn next_any(events: &mut EventStream) -> HarnessEvent {
    tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .expect("timed out waiting for an event")
        .expect("event stream ended")
}

async fn next_kind(events: &mut EventStream) -> EventKind {
    match next(events).await {
        HarnessEvent::Event(kind) => kind,
        other => panic!("expected an event, got {other:?}"),
    }
}

async fn wait_for_tool_item(events: &mut EventStream) {
    loop {
        if matches!(next_kind(events).await, EventKind::ItemUpserted { item } if matches!(item.body, ItemBody::ToolCall(_)))
        {
            return;
        }
    }
}

/// Collects events until `TurnEnded` (inclusive).
async fn until_turn_end(events: &mut EventStream) -> Vec<EventKind> {
    let mut out = Vec::new();
    loop {
        let kind = next_kind(events).await;
        let done = matches!(kind, EventKind::TurnEnded { .. });
        out.push(kind);
        if done {
            return out;
        }
    }
}

async fn turn_end_of(events: &mut EventStream, turn: TurnId) -> TurnOutcome {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match events.recv().await.expect("event stream ended") {
                HarnessEvent::Event(EventKind::TurnEnded {
                    turn: ended,
                    outcome,
                    ..
                })
                | HarnessEvent::LocalTurnEnd {
                    turn: ended,
                    outcome,
                    ..
                } if ended == turn => return outcome,
                _ => {}
            }
        }
    })
    .await
    .expect("timed out waiting for the matching turn end")
}

async fn assert_quiet(events: &mut EventStream) {
    let quiet = async {
        loop {
            match events.recv().await {
                Some(HarnessEvent::Commands(_)) => {}
                other => return other,
            }
        }
    };
    let extra = tokio::time::timeout(Duration::from_millis(250), quiet).await;
    assert!(extra.is_err(), "unexpected extra event: {extra:?}");
}

fn thread_notice(method: &str, thread: &str, extra: Value) -> Value {
    let mut params = json!({"threadId": thread, "turnId": "turn-1"});
    if let (Some(p), Value::Object(e)) = (params.as_object_mut(), extra) {
        p.extend(e);
    }
    json!({"method": method, "params": params})
}

fn compaction_fence(thread: &str) -> Value {
    thread_notice(
        "item/started",
        thread,
        json!({
            "turnId": "synthetic-fence-turn",
            "item": {"type": "contextCompaction", "id": "synthetic-fence-item"}
        }),
    )
}

fn is_compaction_observation(event: EventKind) -> bool {
    matches!(event, EventKind::ItemUpserted { item } if item.turn.is_none()
        && matches!(&item.body, ItemBody::Notice(notice) if notice.code == "compaction_observed"))
}

fn turn_notice(method: &str, thread: &str, status: &str) -> Value {
    turn_notice_for(method, thread, "turn-1", status)
}

fn turn_notice_for(method: &str, thread: &str, native: &str, status: &str) -> Value {
    json!({"method": method, "params": {"threadId": thread,
        "turn": {"id": native, "items": [], "status": status, "error": null}}})
}

/// Starts a turn and answers `turn/start`; returns the request.
async fn start_turn(o: &Opened, server: &mut Server, text: &str) -> (TurnId, Value) {
    start_turn_with_native_id(o, server, text, "turn-1").await
}

async fn start_turn_with_native_id(
    o: &Opened,
    server: &mut Server,
    text: &str,
    native: &str,
) -> (TurnId, Value) {
    let turn = TurnId::new();
    let session = Arc::clone(&o.session);
    let text = text.to_owned();
    let call = tokio::spawn(async move { session.start_turn(turn, TurnInput::text(text)).await });
    let req = server.expect("turn/start").await;
    server
        .reply(
            &req,
            json!({"turn": {"id": native, "status": "inProgress", "items": []}}),
        )
        .await;
    call.await.unwrap().unwrap();
    (turn, req)
}

fn cmd_item(status: &str) -> Value {
    json!({"type": "commandExecution", "id": "exec-1", "command": "touch x", "cwd": "/work/tree",
           "status": status, "commandActions": [], "aggregatedOutput": null, "exitCode": null})
}

#[tokio::test]
async fn open_sends_thread_start_with_policy_instructions_and_config() {
    let mut rig = rig(test_config());
    let mut s = spec();
    let session_id = s.session.to_string();
    let credential = SessionCredential::new(s.session, [0x5a; 32]);
    let credential_value = credential.to_env_value();
    s.credential = Some(credential);
    s.system_prompt_append = Some("Be terse.".to_owned());
    s.permission_mode = PermissionMode::AcceptEdits;
    let (sink, _events) = channel(16);
    let driver = rig.driver.clone();
    let open = tokio::spawn(async move { driver.open(s, sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    let mut params = server.answer_thread_start("th-1").await;
    let session = open.await.unwrap().unwrap();
    params["config"]
        .as_object_mut()
        .unwrap()
        .remove("shell_environment_policy.set.PATH");
    assert_eq!(
        params,
        json!({
            "cwd": "/work/tree",
            "model": "gpt-test",
            "approvalPolicy": "on-request",
            "approvalsReviewer": "user",
            "sandbox": "workspace-write",
            "developerInstructions": "Be terse.",
            "config": {
                "features.multi_agent": false,
                "features.multi_agent_v2": false,
                "shell_environment_policy.set.FLEET_SESSION_CREDENTIAL": credential_value,
                "shell_environment_policy.set.FLEET_SESSION_ID": session_id,
            },
        })
    );
    assert_eq!(session.native_ref().id.as_deref(), Some("th-1"));
    assert_eq!(rig.driver.pool().stats().leased, 1);
}

#[tokio::test]
async fn start_turn_sends_policy_every_turn_and_streams_to_one_turn_end() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut s = spec();
    s.permission_mode = PermissionMode::AcceptEdits;
    let mut o = rig.open(&mut server, s, "th-1").await;
    let server = server.as_mut().unwrap();
    let (turn, req) = start_turn(&o, server, "Reply with just the word pong").await;
    assert_eq!(
        req["params"],
        json!({
            "threadId": "th-1",
            "clientUserMessageId": turn.to_string(),
            "input": [{"type": "text", "text": "Reply with just the word pong", "text_elements": []}],
            "approvalPolicy": "on-request",
            "approvalsReviewer": "user",
            "sandboxPolicy": {"type": "workspaceWrite", "networkAccess": false},
            "summary": "auto",
            "serviceTier": "default",
        })
    );
    server
        .send(turn_notice("turn/started", "th-1", "inProgress"))
        .await;
    server
        .send(thread_notice(
            "item/started",
            "th-1",
            json!({
            "item": {"type": "agentMessage", "id": "m1", "text": ""}, "startedAtMs": 1}),
        ))
        .await;
    server
        .send(thread_notice(
            "item/agentMessage/delta",
            "th-1",
            json!({"itemId": "m1", "delta": "pong"}),
        ))
        .await;
    server
        .send(thread_notice(
            "item/completed",
            "th-1",
            json!({
            "item": {"type": "agentMessage", "id": "m1", "text": "pong"}, "completedAtMs": 2}),
        ))
        .await;
    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;

    let events = until_turn_end(&mut o.events).await;
    assert!(matches!(&events[0], EventKind::TurnStarted { turn: t, .. } if *t == turn));
    // (Deltas are coalesced and superseded by the completed item at the sink.)
    assert!(events.iter().any(|e| matches!(e,
        EventKind::ItemUpserted { item: Item { body: ItemBody::Message { content, .. }, .. } }
            if matches!(content.as_slice(), [fleet_core::event::ContentBlock::Text { text }] if text == "pong"))));
    assert!(
        matches!(events.last(), Some(EventKind::TurnEnded { turn: t, outcome: TurnOutcome::Completed, .. }) if *t == turn)
    );
    assert!(o.session.history_turn_started(turn));
    assert!(o.session.history_turn_closed(turn));
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, EventKind::TurnStarted { .. }))
            .count(),
        1
    );

    // The next turn is accepted again (turn state was cleared), and a changed
    // permission mode is sent with it.
    o.session
        .set_permission_mode(PermissionMode::Ask)
        .await
        .unwrap();
    let (_, req) = start_turn(&o, server, "again").await;
    assert_eq!(req["params"]["approvalPolicy"], "untrusted");
    assert_eq!(
        req["params"]["sandboxPolicy"],
        json!({"type": "readOnly", "networkAccess": false})
    );
}

/// A recorded turn's notifications (`tests/data/<name>.ndjson`, captured
/// from codex-cli 0.164.0 with gpt-6.1-sol and scrubbed): thread `th-1`,
/// turn `turn-1`.
fn recorded(name: &str) -> Vec<Value> {
    let path = format!("{}/tests/data/{name}.ndjson", env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// The reasoning texts a turn's events leave on its items, last write wins.
fn stored_reasoning(events: &[EventKind]) -> Vec<String> {
    let mut out: Vec<(fleet_core::ItemId, String)> = Vec::new();
    for e in events {
        if let EventKind::ItemUpserted { item } = e
            && let ItemBody::Reasoning { text } = &item.body
        {
            match out.iter_mut().find(|(id, _)| *id == item.id) {
                Some(slot) => slot.1.clone_from(text),
                None => out.push((item.id, text.clone())),
            }
        }
    }
    out.into_iter().map(|(_, text)| text).collect()
}

/// A turn started with `summary: auto` (what fleet sends) streams a summary
/// that ends up on the stored reasoning item.
#[tokio::test]
async fn requested_reasoning_summary_is_stored_on_the_reasoning_item() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let (_, req) = start_turn(&o, server, "count").await;
    assert_eq!(req["params"]["summary"], "auto");
    for line in recorded("reasoning_summary_turn") {
        server.send(line).await;
    }
    let events = until_turn_end(&mut o.events).await;
    assert_eq!(stored_reasoning(&events), ["**Calculating the overlap**"]);
}

/// The same turn without a summary (codex's default for this model): the
/// reasoning item has no text at all. Stores hold many of these from before
/// fleet asked for summaries.
#[tokio::test]
async fn reasoning_without_a_summary_is_stored_empty() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    start_turn(&o, server, "count").await;
    for line in recorded("reasoning_unset_turn") {
        server.send(line).await;
    }
    let events = until_turn_end(&mut o.events).await;
    assert_eq!(stored_reasoning(&events), [""]);
}

#[tokio::test]
async fn full_access_is_only_reachable_from_a_full_access_session() {
    let mut rig = rig(test_config());
    let mut server = None;
    let o = rig.open(&mut server, spec(), "th-1").await;
    // Created in `Ask`: no escalation, and nothing changes when refused.
    for mode in [PermissionMode::FullAccess] {
        assert!(matches!(
            o.session.set_permission_mode(mode).await,
            Err(HarnessError::Unsupported(_))
        ));
    }
    o.session
        .set_permission_mode(PermissionMode::Plan)
        .await
        .unwrap();

    // Created in `FullAccess` (on its own app-server: modes never share one):
    // runs it and may step down. Stepping back up is a restart onto a
    // full_access process, not in place: this one served a lower mode
    //.
    let mut s = spec();
    s.permission_mode = PermissionMode::FullAccess;
    let mut full_server = None;
    let mut full = rig.open(&mut full_server, s, "th-2").await;
    let full_server = full_server.as_mut().unwrap();
    full.session
        .set_permission_mode(PermissionMode::FullAccess)
        .await
        .unwrap();
    let (_, req) = start_turn(&full, full_server, "go").await;
    assert_eq!(req["params"]["approvalPolicy"], "never");
    assert_eq!(
        req["params"]["sandboxPolicy"],
        json!({"type": "dangerFullAccess"})
    );
    full_server
        .send(turn_notice("turn/completed", "th-2", "completed"))
        .await;
    until_turn_end(&mut full.events).await;
    full.session
        .set_permission_mode(PermissionMode::Ask)
        .await
        .unwrap();
    assert!(matches!(
        full.session
            .set_permission_mode(PermissionMode::FullAccess)
            .await,
        Err(HarnessError::Unsupported(_))
    ));
    let (_, req) = start_turn(&full, full_server, "go on").await;
    assert_eq!(req["params"]["approvalPolicy"], "untrusted");
}

/// Review finding: a neighbour on a drained app-server still lowers in
/// place (only a raise above both its own mode and the floor reopens).
#[tokio::test]
async fn a_neighbour_on_a_drained_process_lowers_in_place() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut s = spec();
    s.permission_mode = PermissionMode::FullAccess;
    let lowered = rig.open(&mut server, s.clone(), "th-1").await;
    s.session = SessionId::new();
    let neighbour = rig.open(&mut server, s, "th-2").await;
    let server = server.as_mut().unwrap();
    lowered
        .session
        .set_permission_mode(PermissionMode::Plan)
        .await
        .unwrap();
    neighbour
        .session
        .set_permission_mode(PermissionMode::Ask)
        .await
        .expect("a lowering on a drained process applies in place");
    let (_, req) = start_turn(&neighbour, server, "go").await;
    assert_eq!(req["params"]["threadId"], "th-2");
    assert_eq!(req["params"]["approvalPolicy"], "untrusted");
    assert!(matches!(
        neighbour
            .session
            .set_permission_mode(PermissionMode::FullAccess)
            .await,
        Err(HarnessError::Unsupported(_))
    ));
}

#[tokio::test]
async fn set_model_and_reasoning_effort_ride_on_turn_start() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut s = spec();
    s.reasoning_effort = Some("low".into());
    let o = rig.open(&mut server, s, "th-1").await;
    let server = server.as_mut().unwrap();
    let (_, req) = start_turn(&o, server, "first").await;
    assert_eq!(req["params"]["effort"], "low");
    assert!(req["params"].get("model").is_none(), "{req}");
    let usage_notice = recorded("reasoning_summary_turn")
        .into_iter()
        .find(|frame| frame["method"] == "thread/tokenUsage/updated")
        .unwrap();
    server
        .send(turn_notice("turn/started", "th-1", "inProgress"))
        .await;
    server.send(usage_notice).await;

    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;
    let mut o = o;
    let events = until_turn_end(&mut o.events).await;
    let cumulative = events
        .iter()
        .find_map(|event| match event {
            EventKind::Usage { usage } => usage.tokens.as_ref(),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        (cumulative.model.as_deref(), cumulative.effort.as_deref()),
        (None, None),
        "native cumulative history cannot use the active turn's model and effort"
    );
    let Some(EventKind::TurnEnded {
        usage: Some(usage), ..
    }) = events.last()
    else {
        panic!("missing final usage")
    };
    let tokens = usage.tokens.as_ref().unwrap();
    assert_eq!(
        (tokens.model.as_deref(), tokens.effort.as_deref()),
        (Some("gpt-test"), Some("low"))
    );

    o.session.set_model("gpt-next".into()).await.unwrap();
    let (_, req) = start_turn(&o, server, "second").await;
    assert_eq!(req["params"]["model"], "gpt-next");
    assert_eq!(req["params"]["effort"], "low");
}

#[tokio::test]
async fn rerouted_turn_usage_is_unattributed_and_the_next_turn_recovers() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut initial = spec();
    initial.reasoning_effort = Some("low".into());
    let mut opened = rig.open(&mut server, initial, "th-1").await;
    let server = server.as_mut().unwrap();
    let usage = recorded("reasoning_summary_turn")
        .into_iter()
        .find(|frame| frame["method"] == "thread/tokenUsage/updated")
        .unwrap();
    let diagnostics: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/unknown_and_diagnostics.json"
    ))
    .unwrap();
    let mut reroute = diagnostics["frames"]
        .as_array()
        .unwrap()
        .iter()
        .find(|frame| frame["method"] == "model/rerouted")
        .unwrap()
        .clone();
    reroute["params"]["threadId"] = json!("th-1");
    reroute["params"]["fromModel"] = json!("gpt-test");
    reroute["params"]["toModel"] = json!("gpt-rerouted");

    for (index, stage) in ["after_usage", "before_start_reply", "none"]
        .into_iter()
        .enumerate()
    {
        let rerouted = stage != "none";
        let native = format!("turn-{}", index + 1);
        reroute["params"]["turnId"] = json!(native);
        if stage == "before_start_reply" {
            let session = Arc::clone(&opened.session);
            let start = tokio::spawn(async move {
                session
                    .start_turn(TurnId::new(), TurnInput::text("count"))
                    .await
            });
            let request = server.expect("turn/start").await;
            server.send(reroute.clone()).await;
            loop {
                if matches!(next_kind(&mut opened.events).await,
                    EventKind::Notice { notice } if notice.code == "model_rerouted")
                {
                    break;
                }
            }
            server
                .reply(
                    &request,
                    json!({"turn": {"id": native, "status": "inProgress", "items": []}}),
                )
                .await;
            start.await.unwrap().unwrap();
        } else {
            start_turn_with_native_id(&opened, server, "count", &native).await;
        }
        server
            .send(turn_notice_for(
                "turn/started",
                "th-1",
                &native,
                "inProgress",
            ))
            .await;
        let mut snapshot = usage.clone();
        snapshot["params"]["turnId"] = json!(native);
        if index > 0 {
            for value in snapshot["params"]["tokenUsage"]["total"]
                .as_object_mut()
                .unwrap()
                .values_mut()
            {
                *value = json!(value.as_u64().unwrap() * (index as u64 + 1));
            }
        }
        server.send(snapshot).await;
        if stage == "after_usage" {
            server.send(reroute.clone()).await;
        }
        server
            .send(turn_notice_for(
                "turn/completed",
                "th-1",
                &native,
                "completed",
            ))
            .await;
        let events = until_turn_end(&mut opened.events).await;
        let Some(EventKind::TurnEnded {
            usage: Some(usage), ..
        }) = events.last()
        else {
            panic!("turn must carry usage");
        };
        let tokens = usage.tokens.as_ref().unwrap();
        assert_eq!(
            (tokens.model.as_deref(), tokens.effort.as_deref()),
            if rerouted {
                (None, None)
            } else {
                (Some("gpt-test"), Some("low"))
            },
            "model/effort attribution at stage {stage}",
        );
        assert_eq!(tokens.input_tokens, Some(12_602));
        assert_eq!(tokens.cache_read_tokens, Some(7_168));
        assert_eq!(tokens.output_tokens, Some(38));
        assert_eq!(tokens.reasoning_tokens, Some(31));
    }
}

#[tokio::test]
async fn a_new_reasoning_effort_applies_from_the_next_turn_and_reset_needs_a_restart() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut s = spec();
    s.reasoning_effort = Some("low".into());
    let o = rig.open(&mut server, s, "th-1").await;
    let server = server.as_mut().unwrap();
    let mut o = o;
    let (_, req) = start_turn(&o, server, "first").await;
    assert_eq!(req["params"]["effort"], "low");
    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;
    until_turn_end(&mut o.events).await;

    o.session
        .set_reasoning_effort(Some("high".into()))
        .await
        .unwrap();
    let (_, req) = start_turn(&o, server, "second").await;
    assert_eq!(req["params"]["effort"], "high");

    // `effort: null` would keep "high" on the thread, so going back to the
    // default is refused: the daemon restarts the session instead.
    let refused = o.session.set_reasoning_effort(None).await.unwrap_err();
    assert!(
        matches!(refused, HarnessError::Unsupported(_)),
        "{refused:?}"
    );
}

#[tokio::test]
async fn plan_mode_turns_carry_the_chosen_effort_with_the_model() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut s = spec();
    s.reasoning_effort = Some("low".into());
    let mut o = rig.open(&mut server, s, "th-1").await;
    let server = server.as_mut().unwrap();
    o.session
        .set_permission_mode(PermissionMode::Plan)
        .await
        .unwrap();
    let (_, req) = start_turn(&o, server, "plan it").await;
    assert_eq!(
        req["params"]["collaborationMode"],
        json!({"mode": "plan",
               "settings": {"model": "gpt-test", "reasoning_effort": "low",
                            "developer_instructions": ProposalMode::Optional.instructions()}}),
        "{req}"
    );
    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;
    until_turn_end(&mut o.events).await;

    // A later effort and model ride along. (Leaving plan mode is a restart:
    // the process has served plan.)
    o.session
        .set_reasoning_effort(Some("high".into()))
        .await
        .unwrap();
    o.session.set_model("gpt-next".into()).await.unwrap();
    assert!(matches!(
        o.session.set_permission_mode(PermissionMode::Ask).await,
        Err(HarnessError::Unsupported(_))
    ));
    let (_, req) = start_turn(&o, server, "plan more").await;
    let mode = &req["params"]["collaborationMode"];
    assert_eq!(mode["mode"], "plan", "{req}");
    assert_eq!(mode["settings"]["model"], "gpt-next", "{req}");
    assert_eq!(mode["settings"]["reasoning_effort"], "high", "{req}");
}

#[tokio::test]
async fn plan_mode_without_a_chosen_effort_leaves_the_field_out() {
    let mut rig = rig(test_config());
    let mut server = None;
    let o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    o.session
        .set_permission_mode(PermissionMode::Plan)
        .await
        .unwrap();
    let (_, req) = start_turn(&o, server, "plan it").await;
    assert_eq!(
        req["params"]["collaborationMode"],
        json!({"mode": "plan", "settings": {"model": "gpt-test",
               "developer_instructions": ProposalMode::Optional.instructions()}}),
        "{req}"
    );
}

/// Ends the running turn the way a plan-mode turn with a proposal ends:
/// Codex's `plan` item, then `turn/completed`.
async fn propose(o: &mut Opened, server: &mut Server, plan: &str) -> Vec<EventKind> {
    server
        .send(thread_notice(
            "item/completed",
            "th-1",
            json!({"item": {"type": "plan", "id": "plan-1", "text": plan}}),
        ))
        .await;
    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;
    until_turn_end(&mut o.events).await
}

/// The collaboration mode a turn started with.
async fn mode_of(o: &mut Opened, server: &mut Server, text: &str) -> Value {
    let (_, req) = start_turn(o, server, text).await;
    req["params"]["collaborationMode"].clone()
}

async fn end_turn(o: &mut Opened, server: &mut Server, native: &str) {
    server
        .send(turn_notice_for(
            "turn/completed",
            "th-1",
            native,
            "completed",
        ))
        .await;
    until_turn_end(&mut o.events).await;
}

#[tokio::test]
async fn plan_mode_sends_canopys_instructions_and_default_ones_once_on_leaving() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut s = spec();
    s.system_prompt_append = Some("Be terse.".to_owned());
    s.permission_mode = PermissionMode::Plan;
    let mut o = rig.open(&mut server, s, "th-1").await;
    let server = server.as_mut().unwrap();

    // Plan mode: the thread's own instructions, then the plan-mode ones.
    let mode = mode_of(&mut o, server, "plan the retry fix").await;
    assert_eq!(mode["mode"], "plan");
    let sent = mode["settings"]["developer_instructions"].as_str().unwrap();
    assert_eq!(
        sent,
        format!("Be terse.\n\n{}", ProposalMode::Optional.instructions())
    );
    assert!(sent.contains("You are operating in Fleet Plan mode."));
    // The turn proposes a plan: offered, and the turn ends after it.
    let events = propose(&mut o, server, "# Fix\n\n1. Clamp").await;
    // Offered right before the turn's end, on the plan's item.
    let n = events.len();
    let EventKind::ApprovalRequested { request } = &events[n - 2] else {
        panic!("the plan comes right before TurnEnded: {events:?}")
    };
    assert!(matches!(events[n - 1], EventKind::TurnEnded { .. }));
    assert_eq!(request.subject.plan(), Some("# Fix\n\n1. Clamp"));
    let plan_item = events.iter().find_map(|e| match e {
        EventKind::ItemUpserted { item } if matches!(item.body, ItemBody::Plan { .. }) => {
            Some(item.id)
        }
        _ => None,
    });
    assert!(plan_item.is_some());
    assert_eq!(request.item, plan_item);
    assert!(
        o.session.parkable(),
        "a proposal pins nothing in the adapter"
    );

    // Feedback while the proposal is outstanding: a complete plan is required.
    let (_, request) = start_turn_with_native_id(&o, server, "use 60 s instead", "turn-2").await;
    let mode = &request["params"]["collaborationMode"];
    assert_eq!(
        mode["settings"]["developer_instructions"],
        format!("Be terse.\n\n{}", ProposalMode::Required.instructions())
    );
    end_turn(&mut o, server, "turn-2").await;
    let (_, request) =
        start_turn_with_native_id(&o, server, "and keep the old test", "turn-3").await;
    let mode = &request["params"]["collaborationMode"];
    assert_eq!(
        mode["settings"]["developer_instructions"],
        format!("Be terse.\n\n{}", ProposalMode::Required.instructions()),
        "still outstanding: no turn ran outside plan mode"
    );
    end_turn(&mut o, server, "turn-3").await;

    // Implementing leaves plan mode, which is a restart onto a process for
    // the new mode: the resumed thread sends `default` with the
    // default-mode instructions once (see the resumed-thread tests).
    assert!(matches!(
        o.session.set_permission_mode(PermissionMode::Ask).await,
        Err(HarnessError::Unsupported(_))
    ));
}

#[tokio::test]
async fn a_turn_start_codex_refuses_leaves_the_mode_reset_for_the_next_turn() {
    // Implementing a plan restarts the thread on a process for the new mode
    //; the resumed thread may still be in plan mode.
    let mut rig = rig(test_config());
    let (mut o, mut server, _) = open_resumed(&mut rig, Value::Null, None).await;
    let server = &mut server;

    // The first turn outside plan mode is refused by Codex.
    o.session
        .start_turn(
            TurnId::new(),
            TurnInput::text("Approved. Implement the plan."),
        )
        .await
        .unwrap();
    let req = server.expect("turn/start").await;
    assert_eq!(req["params"]["collaborationMode"]["mode"], "default");
    server
        .send(json!({"id": req["id"], "error": {"code": -32600, "message": "thread busy"}}))
        .await;
    until_turn_end(&mut o.events).await;
    // The retry still carries `default`: the thread never left plan mode.
    let mode = mode_of(&mut o, server, "Approved. Implement the plan.").await;
    assert_eq!(
        mode,
        json!({"mode": "default", "settings": {"model": "gpt-test",
               "developer_instructions": DEFAULT_MODE_DEVELOPER_INSTRUCTIONS}})
    );
    server
        .send(turn_notice("turn/completed", "th-old", "completed"))
        .await;
    until_turn_end(&mut o.events).await;
    let mode = mode_of(&mut o, server, "next").await;
    assert_eq!(mode, Value::Null, "applied once accepted");
}

#[tokio::test]
async fn a_resumed_thread_gets_default_mode_on_its_first_turn_outside_plan_mode() {
    let mut rig = rig(test_config());
    let (mut o, mut server, _) = open_resumed(&mut rig, Value::Null, None).await;
    let mode = mode_of(&mut o, &mut server, "carry on").await;
    assert_eq!(
        mode,
        json!({"mode": "default", "settings": {"model": "gpt-test",
               "developer_instructions": DEFAULT_MODE_DEVELOPER_INSTRUCTIONS}}),
        "it may still be in plan mode from before"
    );
    server
        .send(turn_notice("turn/completed", "th-old", "completed"))
        .await;
    until_turn_end(&mut o.events).await;
    let (_, req) = start_turn(&o, &mut server, "again").await;
    assert!(req["params"].get("collaborationMode").is_none(), "{req}");
}

#[tokio::test]
async fn second_turn_while_one_runs_is_busy() {
    let mut rig = rig(test_config());
    let mut server = None;
    let o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    start_turn(&o, server, "first").await;
    let err = o
        .session
        .start_turn(TurnId::new(), TurnInput::text("second"))
        .await
        .unwrap_err();
    assert!(matches!(err, HarnessError::Busy));
}

#[tokio::test]
async fn failed_turn_start_ends_the_turn_failed_and_frees_the_session() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let turn = TurnId::new();
    // The handle returns as soon as the command is accepted ...
    o.session
        .start_turn(turn, TurnInput::text("x"))
        .await
        .unwrap();
    let req = server.expect("turn/start").await;
    server
        .send(json!({"id": req["id"], "error": {"code": -32600, "message": "thread busy"}}))
        .await;
    // ... and the failure is an event: exactly one start and one failed end.
    let events = until_turn_end(&mut o.events).await;
    assert!(o.session.start_was_refused(turn));
    assert!(!o.session.history_turn_started(turn));
    assert!(matches!(&events[0], EventKind::TurnStarted { turn: t, .. } if *t == turn));
    assert!(
        matches!(events.last(),
        Some(EventKind::TurnEnded { turn: t, outcome: TurnOutcome::Failed { message, retryable: false }, .. })
            if *t == turn && message.contains("thread busy")),
        "{events:?}"
    );
    // Not stuck busy.
    start_turn(&o, server, "retry").await;
}

#[tokio::test]
async fn an_unreadable_start_receipt_marks_its_transcript_end_local() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let turn = TurnId::new();
    opened
        .session
        .start_turn(turn, TurnInput::text("work"))
        .await
        .unwrap();
    let start = server.expect("turn/start").await;
    server.reply(&start, json!({"turn": {}})).await;
    assert!(matches!(
        next_kind(&mut opened.events).await,
        EventKind::TurnStarted { turn: id, .. } if id == turn
    ));
    assert!(matches!(
        next_any(&mut opened.events).await,
        HarnessEvent::LocalTurnEnd { turn: id, outcome: TurnOutcome::Failed { retryable: true, .. }, .. } if id == turn
    ));
}

#[tokio::test]
async fn start_turn_with_a_silent_server_leaves_the_session_usable_and_interruptible() {
    // Regression (Gate 2b #2): `start_turn` used to await `turn/start` (up to
    // 60 s) with the turn slot reserved; the daemon dropped the future at its
    // 30 s timeout and the session answered `Busy` forever. The call now
    // returns once the actor accepted it, so even a future dropped right after
    // its first poll leaves a consistent session.
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();

    let turn = TurnId::new();
    {
        let session = Arc::clone(&o.session);
        let fut = session.start_turn(turn, TurnInput::text("slow"));
        // Poll once, then drop (as a timeout would): `turn/start` is never
        // answered by this fake server.
        let _ = futures::FutureExt::now_or_never(fut);
    }
    let req = server.expect("turn/start").await;
    assert_eq!(req["params"]["threadId"], "th-1");

    // The turn belongs to the actor: a second turn is busy, interrupt works
    // and needs neither the start response nor the turn id.
    assert!(matches!(
        o.session
            .start_turn(TurnId::new(), TurnInput::text("again"))
            .await,
        Err(HarnessError::Busy)
    ));
    tokio::time::timeout(Duration::from_millis(500), o.session.interrupt())
        .await
        .expect("interrupt must return without waiting for turn/start")
        .unwrap();
    // The (late) start response arrives: the remembered interrupt goes out.
    server
        .reply(
            &req,
            json!({"turn": {"id": "turn-1", "status": "inProgress"}}),
        )
        .await;
    let interrupt = server.expect("turn/interrupt").await;
    assert_eq!(interrupt["params"]["turnId"], "turn-1");
    server.reply(&interrupt, json!({})).await;
    server
        .send(turn_notice("turn/completed", "th-1", "interrupted"))
        .await;
    let events = until_turn_end(&mut o.events).await;
    assert!(matches!(events.last(),
        Some(EventKind::TurnEnded { turn: t, outcome: TurnOutcome::Interrupted, .. }) if *t == turn));
    // And the session is usable again.
    start_turn(&o, server, "next").await;
}

#[tokio::test]
async fn handle_future_dropped_while_the_queue_is_full_changes_nothing() {
    let mut rig = rig(test_config());
    // A one-slot event channel nobody reads: the actor blocks on its first
    // emit, so the command queue fills up behind it.
    let (sink, mut events) = channel(1);
    let driver = rig.driver.clone();
    let open = tokio::spawn(async move { driver.open(spec(), sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    server.answer_thread_start("th-1").await;
    let session = open.await.unwrap().unwrap();

    session
        .start_turn(TurnId::new(), TurnInput::text("x"))
        .await
        .unwrap();
    let req = server.expect("turn/start").await;
    // `TurnStarted` cannot be emitted: the actor is now stuck in its sink.
    server
        .reply(
            &req,
            json!({"turn": {"id": "turn-1", "status": "inProgress"}}),
        )
        .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    for _ in 0..super::COMMAND_QUEUE {
        session.interrupt().await.unwrap();
    }
    // The queue is full: the next call waits for room, and the daemon drops
    // it at its timeout.
    let dropped = tokio::time::timeout(Duration::from_millis(100), session.interrupt()).await;
    assert!(
        dropped.is_err(),
        "the call should still be waiting for room"
    );

    // Unblock the actor. The session ends the turn once and stays usable.
    assert!(matches!(
        next(&mut events).await,
        HarnessEvent::NativeRef(_)
    ));
    let ended = until_turn_end(&mut events).await;
    assert!(matches!(
        ended.last(),
        Some(EventKind::TurnEnded {
            outcome: TurnOutcome::Interrupted,
            ..
        })
    ));
    assert_quiet(&mut events).await;
    session
        .start_turn(TurnId::new(), TurnInput::text("again"))
        .await
        .unwrap();
    drop(server);
}

#[tokio::test]
async fn turn_start_that_never_answers_ends_through_the_watchdog_and_frees_the_session() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let turn = TurnId::new();
    o.session
        .start_turn(turn, TurnInput::text("lost"))
        .await
        .unwrap();
    let _lost = server.expect("turn/start").await;
    o.session.interrupt().await.unwrap();
    // No response and no `turn/completed`: the interrupt watchdog ends the
    // turn exactly once.
    let events = until_turn_end(&mut o.events).await;
    assert!(matches!(events.last(),
        Some(EventKind::TurnEnded { turn: t, outcome: TurnOutcome::Interrupted, .. }) if *t == turn));
    assert!(!o.session.history_turn_started(turn));
    assert!(!o.session.history_turn_closed(turn));
    assert_quiet(&mut o.events).await;
    assert!(o.session.parkable());
}

#[tokio::test]
async fn handle_methods_return_within_the_call_budget_even_when_the_server_is_silent() {
    let mut rig = rig(test_config());
    let mut server = None;
    let o = rig.open(&mut server, spec(), "th-1").await;
    let _server = server.as_mut().unwrap();
    let started = std::time::Instant::now();
    o.session
        .start_turn(TurnId::new(), TurnInput::text("x"))
        .await
        .unwrap();
    o.session.interrupt().await.unwrap();
    o.session
        .set_permission_mode(PermissionMode::Plan)
        .await
        .unwrap();
    o.session.set_model("m".into()).await.unwrap();
    o.session.close(CloseMode::Park).await.unwrap();
    assert!(
        started.elapsed() < fleet_harness::HANDLE_CALL_BUDGET,
        "handle calls waited for the (silent) server"
    );
}

/// An attached screenshot goes to `turn/start` as a `localImage` input and an
/// attached file as its path in the attachment block, a text input ahead of
/// the person's text. Codex echoes all of it in its `userMessage`; the
/// transcript item shows the person's text and the two attachments with the
/// daemon's metadata, not the block.
#[tokio::test]
async fn attachments_become_local_images_and_paths_and_the_echo_names_them() {
    use fleet_core::attachment::{Attachment, AttachmentKind};
    use fleet_core::event::ContentBlock;

    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let image = Attachment {
        name: "Screenshot 1.png".into(),
        kind: AttachmentKind::Image,
        mime: "image/png".into(),
        size: 2048,
    };
    let file = Attachment {
        name: "Build log.txt".into(),
        kind: AttachmentKind::File,
        mime: "text/plain".into(),
        size: 512,
    };
    let (shot, log) = (
        "/fleet/attachments/s/screenshot-1.png",
        "/fleet/attachments/s/build-log.txt",
    );
    let blocks = vec![
        ContentBlock::Text {
            text: "why does the build fail?".into(),
        },
        ContentBlock::attached(shot, image.clone()),
        ContentBlock::attached(log, file.clone()),
    ];
    let turn = TurnId::new();
    let session = Arc::clone(&o.session);
    let input = TurnInput::blocks(blocks.clone());
    let call = tokio::spawn(async move { session.start_turn(turn, input).await });
    let req = server.expect("turn/start").await;
    let preamble = format!(
        "<system_instruction>Review these attachments before responding to the user message:\n{log}\n</system_instruction>"
    );
    assert_eq!(
        req["params"]["input"],
        json!([
            {"type": "text", "text": preamble, "text_elements": []},
            {"type": "text", "text": "why does the build fail?", "text_elements": []},
            {"type": "localImage", "path": shot},
        ])
    );
    server
        .reply(
            &req,
            json!({"turn": {"id": "turn-1", "status": "inProgress", "items": []}}),
        )
        .await;
    call.await.unwrap().unwrap();
    server
        .send(turn_notice("turn/started", "th-1", "inProgress"))
        .await;
    server
        .send(thread_notice(
            "item/completed",
            "th-1",
            json!({"item": {"type": "userMessage", "id": "u1", "content": [
                {"type": "text", "text": preamble},
                {"type": "text", "text": "why does the build fail?"},
                {"type": "localImage", "path": shot},
            ]}, "completedAtMs": 1}),
        ))
        .await;
    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;
    let events = until_turn_end(&mut o.events).await;
    let user = events
        .iter()
        .find_map(|e| match e {
            EventKind::ItemUpserted {
                item:
                    Item {
                        body: ItemBody::Message { content, .. },
                        ..
                    },
            } => Some(content.clone()),
            _ => None,
        })
        .expect("the echoed user message");
    assert_eq!(
        user,
        [
            ContentBlock::Text {
                text: "why does the build fail?".into()
            },
            ContentBlock::attached(log, file),
            ContentBlock::attached(shot, image),
        ]
    );
}

#[tokio::test]
async fn image_input_is_rejected_not_dropped() {
    let mut rig = rig(test_config());
    let mut server = None;
    let o = rig.open(&mut server, spec(), "th-1").await;
    let input = TurnInput::blocks(vec![fleet_core::event::ContentBlock::Image {
        mime: "image/png".into(),
        blob: "sha256:abc".into(),
    }]);
    assert!(matches!(
        o.session.start_turn(TurnId::new(), input).await,
        Err(HarnessError::Unsupported(_))
    ));
}

async fn approval_request(o: &mut Opened, server: &mut Server) -> ApprovalRequest {
    server
        .send(turn_notice("turn/started", "th-1", "inProgress"))
        .await;
    server
        .send(thread_notice(
            "item/started",
            "th-1",
            json!({"turnId": "turn-1", "item": cmd_item("inProgress"), "startedAtMs": 1}),
        ))
        .await;
    wait_for_tool_item(&mut o.events).await;
    server
        .send(
            json!({"id": 0, "method": "item/commandExecution/requestApproval",
            "params": {"threadId": "th-1", "turnId": "turn-1", "itemId": "exec-1", "startedAtMs": 1,
                       "command": "touch x", "cwd": "/work/tree", "reason": "May I?"}}),
        )
        .await;
    loop {
        if let EventKind::ApprovalRequested { request } = next_kind(&mut o.events).await {
            return request;
        }
    }
}

#[tokio::test]
async fn approval_round_trip_writes_the_exact_reply() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    start_turn(&o, server, "touch x").await;
    let request = approval_request(&mut o, server).await;
    assert_eq!(request.options.len(), 3);

    o.session
        .respond(
            request.id,
            Decision::Selected {
                option: "allow".into(),
                effect: DecisionEffect::AllowOnce,
                message: None,
            },
        )
        .await
        .unwrap();
    // Exactly this frame, nothing else.
    assert_eq!(
        server.recv().await,
        json!({"id": 0, "result": {"decision": "accept"}})
    );
    let kind = next_kind(&mut o.events).await;
    assert!(
        matches!(&kind, EventKind::ItemUpserted { item: Item { body: ItemBody::ToolCall(c), .. } }
        if c.status == fleet_core::event::ToolStatus::Running),
        "{kind:?}"
    );
    assert!(matches!(next_kind(&mut o.events).await,
        EventKind::ApprovalResolved { request: r, .. } if r == request.id));

    // Answering twice is an unknown request.
    let err = o
        .session
        .respond(request.id, Decision::Cancelled)
        .await
        .unwrap_err();
    assert!(matches!(err, HarnessError::UnknownRequest(id) if id == request.id));
    // Codex's own resolved notification afterwards changes nothing.
    server.send(json!({"method": "serverRequest/resolved", "params": {"threadId": "th-1", "requestId": 0}})).await;
    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;
    let events = until_turn_end(&mut o.events).await;
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, EventKind::ApprovalResolved { .. }))
    );
}

#[tokio::test]
async fn deny_decision_marks_the_tool_denied() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    start_turn(&o, server, "touch x").await;
    let request = approval_request(&mut o, server).await;
    o.session
        .respond(
            request.id,
            Decision::Selected {
                option: "deny".into(),
                effect: DecisionEffect::DenyOnce,
                message: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        server.recv().await,
        json!({"id": 0, "result": {"decision": "decline"}})
    );
    assert!(matches!(next_kind(&mut o.events).await,
        EventKind::ItemUpserted { item: Item { body: ItemBody::ToolCall(c), .. } }
            if c.status == fleet_core::event::ToolStatus::Denied));
}

#[tokio::test]
async fn allow_for_the_session_writes_accept_for_session_and_resumes_the_turn() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    start_turn(&o, server, "touch x").await;
    let request = approval_request(&mut o, server).await;
    // The choice the GUI shows as "Allow for this session".
    let option = request
        .options
        .iter()
        .find(|o| o.effect == DecisionEffect::AllowAlways)
        .expect("the session-wide choice is offered");
    o.session
        .respond(
            request.id,
            Decision::Selected {
                option: option.id.clone(),
                effect: option.effect,
                message: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        server.recv().await,
        json!({"id": 0, "result": {"decision": "acceptForSession"}})
    );
    // The tool row runs again and the request is resolved...
    assert!(matches!(next_kind(&mut o.events).await,
        EventKind::ItemUpserted { item: Item { body: ItemBody::ToolCall(c), .. } }
            if c.status == fleet_core::event::ToolStatus::Running));
    assert!(matches!(next_kind(&mut o.events).await,
        EventKind::ApprovalResolved { request: r, .. } if r == request.id));
    // ...and the turn goes on to its end.
    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;
    let events = until_turn_end(&mut o.events).await;
    assert!(matches!(
        events.last(),
        Some(EventKind::TurnEnded {
            outcome: fleet_core::event::TurnOutcome::Completed,
            ..
        })
    ));
}

#[tokio::test]
async fn interrupt_revokes_approvals_before_asking_codex_to_stop() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    start_turn(&o, server, "touch x").await;
    let request = approval_request(&mut o, server).await;

    let session = Arc::clone(&o.session);
    let interrupt = tokio::spawn(async move { session.interrupt().await });
    // 1. the approval is cancelled on the wire first ...
    assert_eq!(
        server.recv().await,
        json!({"id": 0, "result": {"decision": "cancel"}})
    );
    // 2. ... then the interrupt request goes out.
    let req = server.expect("turn/interrupt").await;
    assert_eq!(
        req["params"],
        json!({"threadId": "th-1", "turnId": "turn-1"})
    );
    server.reply(&req, json!({})).await;
    interrupt.await.unwrap().unwrap();
    server
        .send(turn_notice("turn/completed", "th-1", "interrupted"))
        .await;

    let events = until_turn_end(&mut o.events).await;
    assert!(events.iter().any(|e| matches!(e,
        EventKind::ApprovalResolved { request: r, decision: Decision::Cancelled } if *r == request.id)));
    assert!(matches!(
        events.last(),
        Some(EventKind::TurnEnded {
            outcome: TurnOutcome::Interrupted,
            ..
        })
    ));
    assert_quiet(&mut o.events).await;
    // A later respond for the revoked request is refused.
    assert!(matches!(
        o.session.respond(request.id, Decision::Cancelled).await,
        Err(HarnessError::UnknownRequest(_))
    ));
}

#[tokio::test]
async fn interrupt_with_no_turn_is_a_no_op() {
    let mut rig = rig(test_config());
    let mut server = None;
    let o = rig.open(&mut server, spec(), "th-1").await;
    o.session.interrupt().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn watchdog_reports_native_closure_without_a_second_turn_end() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let (turn, _) = start_turn(&o, server, "long task").await;
    server
        .send(turn_notice("turn/started", "th-1", "inProgress"))
        .await;
    let session = Arc::clone(&o.session);
    let interrupt = tokio::spawn(async move { session.interrupt().await });
    let req = server.expect("turn/interrupt").await;
    server.reply(&req, json!({})).await;
    interrupt.await.unwrap().unwrap();
    // No turn/completed from Codex: after interrupt_grace the actor ends it.
    let events = until_turn_end(&mut o.events).await;
    assert!(matches!(
        events.last(),
        Some(EventKind::TurnEnded {
            outcome: TurnOutcome::Interrupted,
            ..
        })
    ));
    assert!(!o.session.history_turn_closed(turn));
    server
        .send(turn_notice("turn/completed", "th-1", "interrupted"))
        .await;
    let proof = next(&mut o.events).await;
    assert_eq!(proof, HarnessEvent::HistoryTurnClosed(turn));
    assert!(o.session.history_turn_closed(turn));
    let (next_turn, _) = start_turn_with_native_id(&o, server, "next", "turn-2").await;
    assert!(
        matches!(next_kind(&mut o.events).await, EventKind::TurnStarted { turn, .. } if turn == next_turn)
    );
}

#[tokio::test]
async fn queued_history_closures_keep_both_turn_proofs() {
    use std::collections::VecDeque;

    let first = TurnId::new();
    let second = TurnId::new();
    let (sink, mut stream) = channel(2);
    let shared = super::Shared::new(PermissionMode::Plan, false);
    let mut delivery = VecDeque::from([
        HarnessEvent::HistoryTurnClosed(first),
        HarnessEvent::HistoryTurnClosed(second),
    ]);
    for _ in 0..2 {
        super::deliver_next(&sink, &shared, &mut delivery)
            .await
            .unwrap();
    }
    assert_eq!(
        next(&mut stream).await,
        HarnessEvent::HistoryTurnClosed(first)
    );
    assert!(shared.lock().history_closed_turns.contains(&first));
    assert_eq!(
        next(&mut stream).await,
        HarnessEvent::HistoryTurnClosed(second)
    );
    assert!(shared.lock().history_closed_turns.contains(&second));
    assert!(delivery.is_empty());
}

#[tokio::test(start_paused = true)]
async fn watchdog_reports_matching_native_closure_during_archive() {
    async fn fence(server: &mut Server, id: &str) {
        server
            .send(json!({"id": id, "method": "item/commandExecution/requestApproval",
                "params": {"threadId": "th-1", "turnId": "unrelated-turn", "itemId": "unrelated-item"}}))
            .await;
        assert_eq!(server.recv().await["id"], id);
    }

    for (late_start, completion_first) in [(false, false), (true, false), (true, true)] {
        let mut rig = rig(test_config());
        let mut server = None;
        let mut opened = rig.open(&mut server, spec(), "th-1").await;
        let server = server.as_mut().unwrap();
        let turn = TurnId::new();
        opened
            .session
            .start_turn(turn, TurnInput::text("work"))
            .await
            .unwrap();
        let start = server.expect("turn/start").await;
        let start_reply = json!({"turn": {"id": "turn-1", "status": "inProgress", "items": []}});
        if !late_start {
            server.reply(&start, start_reply.clone()).await;
            assert!(matches!(next_kind(&mut opened.events).await,
                EventKind::TurnStarted { turn: started, .. } if started == turn));
        }
        let interrupted_at = tokio::time::Instant::now();
        opened.session.interrupt().await.unwrap();
        if !late_start {
            let interrupt = server.expect("turn/interrupt").await;
            server.reply(&interrupt, json!({})).await;
        }
        let ended = until_turn_end(&mut opened.events).await;
        assert!(matches!(ended.last(), Some(EventKind::TurnEnded {
            turn: ended, outcome: TurnOutcome::Interrupted, ..
        }) if *ended == turn));
        assert!(interrupted_at.elapsed() < test_config().request_timeout);
        assert!(!opened.session.history_turn_closed(turn));

        let session = Arc::clone(&opened.session);
        let close = tokio::spawn(async move { session.close(CloseMode::Stop).await });
        let archive = server.expect("thread/archive").await;
        if late_start && !completion_first {
            server.reply(&start, start_reply.clone()).await;
            server.expect("turn/interrupt").await;
        }
        let completion = turn_notice("turn/completed", "th-1", "interrupted");
        let mut stale = completion.clone();
        stale["params"]["turn"]["id"] = json!("unrelated-turn");
        server.send(stale).await;
        fence(server, "synthetic-stale-fence").await;
        assert!(!opened.session.history_turn_closed(turn));
        server.send(completion).await;
        if completion_first {
            fence(server, "synthetic-completion-fence").await;
            assert!(!opened.session.history_turn_closed(turn));
            server.reply(&start, start_reply).await;
        }
        assert_eq!(
            next(&mut opened.events).await,
            HarnessEvent::HistoryTurnClosed(turn),
            "late start reply: {late_start}, completion first: {completion_first}"
        );
        assert!(opened.session.history_turn_closed(turn));
        assert_eq!(rig.driver.pool().stats().processes, 1);
        server.reply(&archive, json!({})).await;
        close.await.unwrap().unwrap();
        assert_eq!(
            next(&mut opened.events).await,
            HarnessEvent::UnconfirmedExit { error: None }
        );
        assert_eq!(rig.driver.pool().stats().processes, 1);
    }
}

async fn fence_teardown(server: &mut Server, id: &str) {
    server
        .send(json!({"id": id, "method": "item/commandExecution/requestApproval",
            "params": {"threadId": "th-1", "turnId": "synthetic-turn", "itemId": "synthetic-item"}}))
        .await;
    let response = tokio::time::timeout(Duration::from_secs(1), server.recv())
        .await
        .expect("teardown keeps draining routed requests");
    assert_eq!(response["id"], id);
}

fn fill_events(sink: &EventSink) {
    while sink.try_send(HarnessEvent::Event(super::notice(
        Severity::Info,
        "synthetic_fill",
        "capacity gate".to_owned(),
    ))) {}
}

#[tokio::test(start_paused = true)]
async fn teardown_retires_a_followup_seen_while_quarantining() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "th-1").await;
    let _sibling = rig.open(&mut server, spec(), "th-2").await;
    let server = server.as_mut().unwrap();
    let lock = rig
        .driver
        .pool()
        .lock_thread("th-1", Duration::from_secs(1))
        .await
        .unwrap();
    let (signal, observed) = tokio::sync::oneshot::channel();
    super::test_registry::shared_of(&opened.session)
        .lock()
        .teardown_archive_observed = Some(signal);
    opened.session.close(CloseMode::Park).await.unwrap();
    let archive = server.expect("thread/archive").await;
    server
        .send(json!({"id": archive["id"], "error": {"code": -32603, "message": "archive refused"}}))
        .await;
    tokio::time::timeout(Duration::from_secs(1), observed)
        .await
        .unwrap()
        .unwrap();
    server
        .send(turn_notice("turn/started", "th-1", "inProgress"))
        .await;
    fence_teardown(server, "synthetic-quarantine-fence").await;
    drop(lock);

    while !matches!(next(&mut opened.events).await, HarnessEvent::Exited { .. }) {}
    assert!(
        rig.connector
            .connection
            .lock()
            .as_ref()
            .unwrap()
            .is_closed(),
        "an unconfirmed follow-up prevents a live-process handoff"
    );
}

#[tokio::test(start_paused = true)]
async fn teardown_applies_completion_before_the_active_start_reply() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let turn = TurnId::new();
    opened
        .session
        .start_turn(turn, TurnInput::text("work"))
        .await
        .unwrap();
    let start = server.expect("turn/start").await;
    opened.session.close(CloseMode::Park).await.unwrap();
    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;
    fence_teardown(server, "synthetic-completion-fence").await;
    server
        .reply(
            &start,
            json!({"turn":{"id":"turn-1","status":"inProgress","items":[]}}),
        )
        .await;
    let next_rpc = tokio::time::timeout(Duration::from_secs(3), server.recv())
        .await
        .expect("close proceeds to archive after the received completion");
    if next_rpc["method"] == "turn/interrupt" {
        server.reply(&next_rpc, json!({})).await;
        let archive = tokio::time::timeout(Duration::from_secs(3), server.expect("thread/archive"))
            .await
            .unwrap();
        server.reply(&archive, json!({})).await;
    } else {
        assert_eq!(next_rpc["method"], "thread/archive");
        server.reply(&next_rpc, json!({})).await;
    }
    loop {
        match next_any(&mut opened.events).await {
            HarnessEvent::Event(EventKind::TurnEnded {
                turn: ended,
                outcome,
                ..
            }) if ended == turn => {
                assert_eq!(outcome, TurnOutcome::Completed);
                break;
            }
            HarnessEvent::LocalTurnEnd { turn: ended, .. } if ended == turn => {
                panic!("the active turn has a native completion");
            }
            _ => {}
        }
    }
}

#[tokio::test(start_paused = true)]
async fn teardown_fails_only_the_requesting_thread_when_cancellation_cannot_be_sent() {
    for tool in [false, true] {
        assert_cancellation_with_full_writer(tool).await;
    }
}

async fn assert_cancellation_with_full_writer(tool: bool) {
    let mut rig = rig_with(test_config(), 32, 1);
    let mut server = None;
    let host = Arc::new(BlockingHost {
        ctxs: parking_lot::Mutex::new(Vec::new()),
        release: tokio::sync::Notify::new(),
        started: tokio::sync::Notify::new(),
    });
    let mut with_tools = spec();
    with_tools.tools = Some(InjectedTools {
        host: Arc::clone(&host) as Arc<dyn ToolHost>,
        http: None,
    });
    let mut opened = rig.open(&mut server, with_tools, "th-1").await;
    let mut sibling = rig.open(&mut server, spec(), "th-2").await;
    let server = server.as_mut().unwrap();
    let (sibling_turn, _) = start_turn(&sibling, server, "sibling work").await;
    assert!(matches!(
        next_kind(&mut sibling.events).await,
        EventKind::TurnStarted { turn, .. } if turn == sibling_turn
    ));
    if tool {
        server
            .send(turn_notice("turn/started", "th-1", "inProgress"))
            .await;
        server
            .send(json!({"id": 5, "method": "item/tool/call", "params": {
                "threadId": "th-1", "turnId": "turn-1", "callId": "synthetic-tool",
                "tool": "fleet_block", "arguments": {}}}))
            .await;
        tokio::time::timeout(Duration::from_secs(1), host.started.notified())
            .await
            .expect("the tool reached the host");
    } else {
        approval_request(&mut opened, server).await;
    }
    let conn = rig.connector.connection.lock().clone().unwrap();
    let occupied = tokio::time::timeout(Duration::from_secs(1), conn.reserve())
        .await
        .unwrap()
        .unwrap();
    opened.session.close(CloseMode::Park).await.unwrap();
    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;
    let error = loop {
        match tokio::time::timeout(Duration::from_secs(15), opened.events.recv())
            .await
            .expect("the requesting close must finish within its deadline")
            .expect("the requesting close must report a terminal event")
        {
            HarnessEvent::UnconfirmedExit { error } | HarnessEvent::Exited { error } => {
                break error;
            }
            _ => {}
        }
    };
    assert!(error.is_some_and(|error| error.contains("could not be cancelled")));
    assert!(
        !conn.is_closed(),
        "an undeliverable cancellation must not retire the shared process (tool: {tool})"
    );
    drop(occupied);
    server
        .send(turn_notice("turn/completed", "th-2", "completed"))
        .await;
    let sibling_events = until_turn_end(&mut sibling.events).await;
    assert!(
        matches!(
            sibling_events.last(),
            Some(EventKind::TurnEnded { turn, outcome: TurnOutcome::Completed, .. })
                if *turn == sibling_turn
        ),
        "the sibling finishes its turn (tool: {tool})"
    );
}

#[tokio::test(start_paused = true)]
async fn teardown_uses_the_start_reply_identity_for_closure() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let turn = TurnId::new();
    opened
        .session
        .start_turn(turn, TurnInput::text("work"))
        .await
        .unwrap();
    let start = server.expect("turn/start").await;
    server
        .send(thread_notice("item/started", "th-1", json!({
            "turnId": "turn-1", "item": {"id": "echo", "type": "userMessage", "clientId": turn.to_string(), "content": []}
        })))
        .await;
    assert!(matches!(
        next_kind(&mut opened.events).await,
        EventKind::TurnStarted { .. }
    ));
    server
        .reply(
            &start,
            json!({"turn":{"id":"synthetic-confirmed","status":"inProgress","items":[]}}),
        )
        .await;
    opened.session.close(CloseMode::Park).await.unwrap();
    let interrupt = tokio::time::timeout(Duration::from_secs(1), server.expect("turn/interrupt"))
        .await
        .expect("an identified turn can be interrupted");
    assert_eq!(interrupt["params"]["turnId"], "synthetic-confirmed");
    server.reply(&interrupt, json!({})).await;
    let archive = tokio::time::timeout(Duration::from_secs(3), server.expect("thread/archive"))
        .await
        .unwrap();
    assert_eq!(
        turn_end_of(&mut opened.events, turn).await,
        TurnOutcome::Interrupted
    );
    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;
    fence_teardown(server, "synthetic-original-id-fence").await;
    assert!(!opened.session.history_turn_closed(turn));
    server
        .send(turn_notice_for(
            "turn/completed",
            "th-1",
            "synthetic-confirmed",
            "interrupted",
        ))
        .await;
    assert_eq!(
        next(&mut opened.events).await,
        HarnessEvent::HistoryTurnClosed(turn)
    );
    server.reply(&archive, json!({})).await;
    assert_eq!(
        next(&mut opened.events).await,
        HarnessEvent::UnconfirmedExit { error: None }
    );
    assert!(opened.session.history_turn_closed(turn));
}

#[tokio::test(start_paused = true)]
async fn teardown_archive_reply_does_not_discard_a_received_start() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let turn = TurnId::new();
    opened
        .session
        .start_turn(turn, TurnInput::text("work"))
        .await
        .unwrap();
    let start = server.expect("turn/start").await;
    opened.session.interrupt().await.unwrap();
    assert_eq!(
        turn_end_of(&mut opened.events, turn).await,
        TurnOutcome::Interrupted
    );
    let (archive_observed, observed) = tokio::sync::oneshot::channel();
    {
        let shared = super::test_registry::shared_of(&opened.session);
        let mut state = shared.lock();
        state.pause_teardown_start_poll = true;
        state.teardown_archive_observed = Some(archive_observed);
    }
    opened.session.close(CloseMode::Park).await.unwrap();
    let archive = server.expect("thread/archive").await;
    server
        .send(json!({"method": "item/completed", "params": {
            "threadId": "th-1", "turnId": "turn-1",
            "item": {"type": "agentMessage", "id": "synthetic-final-item", "text": "final text"}
        }}))
        .await;
    fence_teardown(server, "synthetic-item-fence").await;
    server
        .reply(
            &start,
            json!({"turn":{"id":"turn-1","status":"inProgress","items":[]}}),
        )
        .await;
    server.reply(&archive, json!({})).await;
    tokio::time::timeout(Duration::from_secs(1), observed)
        .await
        .unwrap()
        .unwrap();
    server.expect("turn/interrupt").await;
    let mut unrelated = turn_notice("turn/completed", "th-1", "interrupted");
    unrelated["params"]["turn"]["id"] = json!("synthetic-stale");
    server.send(unrelated).await;
    fence_teardown(server, "synthetic-archive-fence").await;
    assert!(!opened.session.history_turn_closed(turn));
    server
        .send(turn_notice("turn/completed", "th-1", "interrupted"))
        .await;
    assert!(matches!(
        next_kind(&mut opened.events).await,
        EventKind::ItemUpserted { item }
            if item.turn == Some(turn) && item.native_id.as_deref() == Some("synthetic-final-item")
    ));
    assert_eq!(
        next(&mut opened.events).await,
        HarnessEvent::HistoryTurnClosed(turn)
    );
    assert_eq!(
        next(&mut opened.events).await,
        HarnessEvent::UnconfirmedExit { error: None }
    );
    assert_eq!(rig.driver.pool().stats().processes, 1);
}

#[tokio::test(start_paused = true)]
async fn teardown_close_wakes_a_blocked_end_and_stages_exact_proof() {
    for restore_capacity in [true, false] {
        let mut rig = rig(test_config());
        let mut server = None;
        let (mut opened, filler) = rig.open_with_capacity(&mut server, spec(), "th-1", 1).await;
        let server = server.as_mut().unwrap();
        let (turn, _) = start_turn(&opened, server, "work").await;
        assert!(matches!(
            next_kind(&mut opened.events).await,
            EventKind::TurnStarted { .. }
        ));
        fill_events(&filler);
        drop(filler);
        opened.session.interrupt().await.unwrap();
        let interrupt = server.expect("turn/interrupt").await;
        server.reply(&interrupt, json!({})).await;
        let shared = super::test_registry::shared_of(&opened.session);
        tokio::time::advance(test_config().interrupt_grace + Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert!(
            shared.lock().turn.is_none(),
            "local end staged behind a full channel"
        );
        opened.session.close(CloseMode::Park).await.unwrap();
        let archive = tokio::time::timeout(Duration::from_secs(1), server.expect("thread/archive"))
            .await
            .expect("close wakes the adapter behind the full channel");
        server
            .send(turn_notice("turn/completed", "th-1", "interrupted"))
            .await;
        fence_teardown(server, "synthetic-proof-fence").await;
        assert!(!opened.session.history_turn_closed(turn));
        server.reply(&archive, json!({})).await;
        if restore_capacity {
            assert_eq!(
                turn_end_of(&mut opened.events, turn).await,
                TurnOutcome::Interrupted
            );
            assert_eq!(
                next(&mut opened.events).await,
                HarnessEvent::HistoryTurnClosed(turn)
            );
            assert_eq!(
                next(&mut opened.events).await,
                HarnessEvent::UnconfirmedExit { error: None }
            );
            assert!(opened.session.history_turn_closed(turn));
        } else {
            tokio::time::advance(Duration::from_secs(16)).await;
            assert!(matches!(
                next_kind(&mut opened.events).await,
                EventKind::Notice { .. }
            ));
            assert_eq!(opened.events.recv().await, None);
            assert!(!opened.session.history_turn_closed(turn));
        }
        assert_eq!(rig.driver.pool().stats().processes, 1);
        assert_eq!(rig.driver.pool().stats().leased, 0);
    }
}

#[tokio::test(start_paused = true)]
async fn teardown_archive_deadline_releases_a_lease_with_no_event_capacity() {
    let mut rig = rig(test_config());
    let mut server = None;
    let (mut opened, filler) = rig.open_with_capacity(&mut server, spec(), "th-1", 1).await;
    let _sibling = rig.open(&mut server, spec(), "th-sibling").await;
    let server = server.as_mut().unwrap();
    let (turn, _) = start_turn(&opened, server, "work").await;
    assert!(matches!(
        next_kind(&mut opened.events).await,
        EventKind::TurnStarted { .. }
    ));
    opened.session.interrupt().await.unwrap();
    let interrupt = server.expect("turn/interrupt").await;
    server.reply(&interrupt, json!({})).await;
    assert_eq!(
        turn_end_of(&mut opened.events, turn).await,
        TurnOutcome::Interrupted
    );

    opened.session.close(CloseMode::Park).await.unwrap();
    let archive = server.expect("thread/archive").await;
    fill_events(&filler);
    drop(filler);
    server
        .send(turn_notice("turn/completed", "th-1", "interrupted"))
        .await;
    fence_teardown(server, "synthetic-deadline-fence").await;
    assert!(!opened.session.history_turn_closed(turn));
    tokio::time::advance(super::TEARDOWN_STEP.saturating_sub(Duration::from_millis(1))).await;
    assert_eq!(rig.driver.pool().stats().leased, 2);
    tokio::time::advance(Duration::from_millis(2)).await;
    for _ in 0..16 {
        if rig.driver.pool().stats().leased == 1 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(
        rig.driver.pool().stats().leased,
        1,
        "archive deadline releases before event delivery"
    );
    assert_eq!(rig.driver.pool().stats().processes, 1);
    assert!(!opened.session.history_turn_closed(turn));
    server.reply(&archive, json!({})).await;
    assert!(matches!(
        next_kind(&mut opened.events).await,
        EventKind::Notice { .. }
    ));
    assert_eq!(
        next(&mut opened.events).await,
        HarnessEvent::HistoryTurnClosed(turn)
    );
    assert_eq!(
        next(&mut opened.events).await,
        HarnessEvent::UnconfirmedExit { error: None }
    );
}

#[tokio::test(start_paused = true)]
async fn teardown_buffers_each_retained_proof_in_order_and_interrupts_followups() {
    let mut rig = rig(test_config());
    let mut server = None;
    let (mut opened, filler) = rig.open_with_capacity(&mut server, spec(), "th-1", 1).await;
    let server = server.as_mut().unwrap();
    let mut turns = Vec::new();
    let turns_to_close = crate::engine::PROMPT_OWNER_LIMIT;
    for index in 0..turns_to_close {
        let turn = TurnId::new();
        let native = format!("synthetic-turn-{index}");
        opened
            .session
            .start_turn(turn, TurnInput::text("work"))
            .await
            .unwrap();
        let start = server.expect("turn/start").await;
        server
            .reply(
                &start,
                json!({"turn":{"id":native,"status":"inProgress","items":[]}}),
            )
            .await;
        assert!(matches!(
            next_kind(&mut opened.events).await,
            EventKind::TurnStarted { .. }
        ));
        turns.push((turn, native));
        if index + 1 != turns_to_close {
            opened.session.interrupt().await.unwrap();
            let interrupt = server.expect("turn/interrupt").await;
            server.reply(&interrupt, json!({})).await;
            assert_eq!(
                turn_end_of(&mut opened.events, turn).await,
                TurnOutcome::Interrupted
            );
        }
    }
    fill_events(&filler);
    drop(filler);
    opened.session.close(CloseMode::Park).await.unwrap();
    let interrupt = tokio::time::timeout(Duration::from_secs(1), server.expect("turn/interrupt"))
        .await
        .expect("teardown interrupts the active turn");
    server.reply(&interrupt, json!({})).await;
    let archive = server.expect("thread/archive").await;

    for (_, native) in turns.iter().rev() {
        let mut completion = turn_notice("turn/completed", "th-1", "interrupted");
        completion["params"]["turn"]["id"] = json!(native);
        server.send(completion.clone()).await;
        server.send(completion).await;
    }
    let mut followup = turn_notice("turn/started", "th-1", "inProgress");
    followup["params"]["turn"]["id"] = json!("synthetic-followup");
    server.send(followup).await;
    fence_teardown(server, "synthetic-followup-fence").await;
    server.reply(&archive, json!({})).await;
    let interrupt = tokio::time::timeout(Duration::from_secs(1), server.expect("turn/interrupt"))
        .await
        .expect("teardown interrupts an unsettled native follow-up");
    assert_eq!(interrupt["params"]["turnId"], "synthetic-followup");

    let mut proofs = Vec::new();
    let mut system_turn = None;
    let mut system_ended = false;
    loop {
        match next(&mut opened.events).await {
            HarnessEvent::HistoryTurnClosed(turn) => proofs.push(turn),
            HarnessEvent::Event(EventKind::TurnStarted {
                turn,
                provenance: fleet_core::event::Provenance::System,
            }) => system_turn = Some(turn),
            HarnessEvent::Event(EventKind::TurnEnded { turn, .. }) if Some(turn) == system_turn => {
                system_ended = true;
            }
            HarnessEvent::UnconfirmedExit { error } => {
                assert_eq!(error, None);
                break;
            }
            _ => {}
        }
    }
    assert!(system_ended);
    assert_eq!(
        proofs,
        turns
            .iter()
            .rev()
            .map(|(turn, _)| *turn)
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn steer_targets_the_running_turn() {
    let mut rig = rig(test_config());
    let mut server = None;
    let o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    // Nothing to steer yet.
    assert!(matches!(
        o.session.steer(TurnInput::text("x")).await,
        Err(HarnessError::NotDispatched(error)) if matches!(*error, HarnessError::Protocol(_))
    ));
    start_turn(&o, server, "go").await;
    let session = Arc::clone(&o.session);
    let steer = tokio::spawn(async move { session.steer(TurnInput::text("actually, stop")).await });
    let req = server.expect("turn/steer").await;
    assert_eq!(
        req["params"],
        json!({"threadId": "th-1", "expectedTurnId": "turn-1",
               "input": [{"type": "text", "text": "actually, stop", "text_elements": []}]})
    );
    server.reply(&req, json!({"turnId": "turn-1"})).await;
    steer.await.unwrap().unwrap();
}

#[tokio::test]
async fn two_threads_on_one_process_get_only_their_own_events() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut a = rig.open(&mut server, spec(), "th-a").await;
    let mut b = rig.open(&mut server, spec(), "th-b").await;
    let server = server.as_mut().unwrap();
    assert_eq!(
        rig.connector.connects.load(Ordering::SeqCst),
        1,
        "one shared process"
    );
    assert_eq!(rig.driver.pool().stats().leased, 2);

    // Both start turns.
    let (sa, sb) = (Arc::clone(&a.session), Arc::clone(&b.session));
    let ta = tokio::spawn(async move { sa.start_turn(TurnId::new(), TurnInput::text("a")).await });
    let req_a = server.expect("turn/start").await;
    let tb = tokio::spawn(async move { sb.start_turn(TurnId::new(), TurnInput::text("b")).await });
    let req_b = server.expect("turn/start").await;
    for (req, id) in [(&req_a, "turn-a"), (&req_b, "turn-b")] {
        server
            .reply(req, json!({"turn": {"id": id, "status": "inProgress"}}))
            .await;
    }
    ta.await.unwrap().unwrap();
    tb.await.unwrap().unwrap();
    let thread_of = |req: &Value| req["params"]["threadId"].as_str().unwrap().to_owned();
    assert_eq!(
        (thread_of(&req_a), thread_of(&req_b)),
        ("th-a".to_owned(), "th-b".to_owned())
    );

    // Interleaved output.
    for (thread, turn, text) in [("th-a", "turn-a", "A"), ("th-b", "turn-b", "B")] {
        server
            .send(json!({"method": "item/completed", "params": {"threadId": thread, "turnId": turn,
                "item": {"type": "agentMessage", "id": format!("m-{thread}"), "text": format!("{text}-reply")},
                "completedAtMs": 1}}))
            .await;
    }
    for (thread, turn) in [("th-a", "turn-a"), ("th-b", "turn-b")] {
        server
            .send(
                json!({"method": "turn/completed", "params": {"threadId": thread,
                "turn": {"id": turn, "status": "completed", "items": []}}}),
            )
            .await;
    }
    let reply_text = |events: Vec<EventKind>| -> String {
        events
            .iter()
            .filter_map(|e| match e {
                EventKind::ItemUpserted {
                    item:
                        Item {
                            body: ItemBody::Message { content, .. },
                            ..
                        },
                } => match content.as_slice() {
                    [fleet_core::event::ContentBlock::Text { text }] => Some(text.clone()),
                    _ => None,
                },
                _ => None,
            })
            .collect()
    };
    assert_eq!(reply_text(until_turn_end(&mut a.events).await), "A-reply");
    assert_eq!(reply_text(until_turn_end(&mut b.events).await), "B-reply");
}

#[tokio::test]
async fn eof_mid_turn_fails_the_turn_and_exits_every_session_on_the_process() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut a = rig.open(&mut server, spec(), "th-a").await;
    let mut b = rig.open(&mut server, spec(), "th-b").await;
    {
        let srv = server.as_mut().unwrap();
        let (sa, sb) = (Arc::clone(&a.session), Arc::clone(&b.session));
        let ta =
            tokio::spawn(async move { sa.start_turn(TurnId::new(), TurnInput::text("a")).await });
        let req = srv.expect("turn/start").await;
        srv.reply(
            &req,
            json!({"turn": {"id": "turn-a", "status": "inProgress"}}),
        )
        .await;
        ta.await.unwrap().unwrap();
        let tb =
            tokio::spawn(async move { sb.start_turn(TurnId::new(), TurnInput::text("b")).await });
        let req = srv.expect("turn/start").await;
        srv.reply(
            &req,
            json!({"turn": {"id": "turn-b", "status": "inProgress"}}),
        )
        .await;
        tb.await.unwrap().unwrap();
    }
    drop(server.take()); // the child dies

    for o in [&mut a, &mut b] {
        let events = until_turn_end(&mut o.events).await;
        assert!(
            matches!(
                events.last(),
                Some(EventKind::TurnEnded {
                    outcome: TurnOutcome::Failed {
                        retryable: true,
                        ..
                    },
                    ..
                })
            ),
            "{events:?}"
        );
        assert!(matches!(
            next(&mut o.events).await,
            HarnessEvent::Exited { error: Some(_) }
        ));
    }
    // Their slots are released and the dead process leaves the pool.
    tokio::time::timeout(Duration::from_secs(2), async {
        while rig.driver.pool().stats().processes != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("dead process still pooled");
    // Further calls fail as closed, and a new session starts a new process.
    assert!(matches!(
        a.session
            .start_turn(TurnId::new(), TurnInput::text("x"))
            .await,
        Err(HarnessError::Closed)
    ));
}

#[tokio::test]
async fn close_park_unloads_the_thread_and_ends_a_running_turn() {
    close_running_turn(false).await;
}
#[tokio::test]
async fn report_steer_during_shell_call_waits_for_close() {
    close_running_turn(true).await;
}
async fn close_running_turn(report: bool) {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let (turn, _) = start_turn(&o, server, "work").await;
    server
        .send(turn_notice("turn/started", "th-1", "inProgress"))
        .await;

    if report {
        let item = json!({"item": cmd_item("inProgress"), "startedAtMs": 1});
        let start = thread_notice("item/started", "th-1", item);
        server.send(start).await;
        wait_for_tool_item(&mut o.events).await;
        let input = TurnInput::text("report");
        let call = o.session.steer_report(turn, RequestId::new(), input);
        let (result, ()) = tokio::join!(call, async {
            let request = server.expect("turn/steer").await;
            server.reply(&request, json!({"turnId": "turn-1"})).await;
        });
        result.unwrap();
        assert!(futures::FutureExt::now_or_never(server.recv()).is_none());
    }
    let session = Arc::clone(&o.session);
    let close = tokio::spawn(async move { session.close(CloseMode::Park).await });
    let interrupt = server.expect("turn/interrupt").await;
    assert_eq!(interrupt["params"]["turnId"], "turn-1");
    server.reply(&interrupt, json!({})).await;
    let unsub = server.expect("thread/archive").await;
    assert_eq!(unsub["params"], json!({"threadId": "th-1"}));
    server
        .reply(&unsub, json!({"status": "unsubscribed"}))
        .await;
    let native: NativeRef = close.await.unwrap().unwrap();
    assert_eq!(native.id.as_deref(), Some("th-1"));

    let events = until_turn_end(&mut o.events).await;
    assert!(matches!(
        events.last(),
        Some(EventKind::TurnEnded {
            outcome: TurnOutcome::Interrupted,
            ..
        })
    ));
    assert!(matches!(
        next(&mut o.events).await,
        HarnessEvent::UnconfirmedExit { error: None }
    ));
    assert_eq!(rig.driver.pool().stats().leased, 0, "slot must be released");
    assert!(matches!(
        o.session.interrupt().await,
        Err(HarnessError::Closed)
    ));
}

#[tokio::test]
async fn wait_history_process_exit_requires_a_successful_stop() {
    let mut rig = rig(test_config());
    let mut server = None;
    let opened = rig.open(&mut server, spec(), "thread").await;
    let handle = super::test_registry::handle_of(&opened.session);
    let mut session = with_command_mailbox(&handle, handle.cmd_tx.clone());
    let (sender, stop) = tokio::sync::watch::channel(Some(Ok(())));
    session.process_floor.stop = stop;
    assert!(session.wait_history_process_exit().await);
    let failure = CodexError::Shutdown("stop failed".into());
    sender.send(Some(Err(failure))).unwrap();
    assert!(!session.wait_history_process_exit().await);
    sender.send(None).unwrap();
    drop(sender);
    assert!(!session.wait_history_process_exit().await);
}

#[tokio::test]
async fn archive_ack_releases_the_thread_without_confirming_process_exit() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let _sibling = rig.open(&mut server, spec(), "th-2").await;
    let server = server.as_mut().unwrap();
    let session = Arc::clone(&o.session);
    let close = tokio::spawn(async move { session.close(CloseMode::Stop).await });
    let archive = server.expect("thread/archive").await;
    assert_eq!(archive["params"], json!({"threadId": "th-1"}));
    server.reply(&archive, json!({})).await;
    close.await.unwrap().unwrap();
    assert!(matches!(
        next(&mut o.events).await,
        HarnessEvent::UnconfirmedExit { error: None }
    ));
    assert_eq!(rig.driver.pool().stats().processes, 1);
    assert_eq!(rig.driver.pool().stats().leased, 1);
}

#[tokio::test]
async fn a_lost_route_that_cannot_be_logged_does_not_stop_a_busy_sibling() {
    let dir = tempfile::tempdir().unwrap();
    let mut rig = rig(CodexConfig {
        quarantine_log: Some(dir.path().join("missing").join("log.json")),
        ..test_config()
    });
    let mut server = None;
    let mut lost = rig.open(&mut server, spec(), "th-1").await;
    let mut peer = rig.open(&mut server, spec(), "th-2").await;
    let server = server.as_mut().unwrap();
    let (turn, _) = start_turn(&peer, server, "other").await;
    let handle = super::test_registry::handle_of(&lost.session);
    handle.conn.drop_route("th-1");
    let unsubscribe = server.expect("thread/unsubscribe").await;
    server.reply(&unsubscribe, json!({})).await;
    assert!(matches!(
        next(&mut lost.events).await,
        HarnessEvent::UnconfirmedExit { error: Some(_) }
    ));
    let stats = rig.driver.pool().stats();
    assert_eq!((stats.quarantined, stats.processes), (1, 1));
    let end = turn_notice("turn/completed", "th-2", "completed");
    server.send(end).await;
    let end = turn_end_of(&mut peer.events, turn).await;
    assert_eq!(end, TurnOutcome::Completed);
}

#[tokio::test]
async fn a_thread_that_codex_closed_is_not_quarantined() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let _sibling = rig.open(&mut server, spec(), "th-2").await;
    let closed = thread_notice("thread/closed", "th-1", json!({}));
    server.as_mut().unwrap().send(closed).await;
    assert!(matches!(
        next(&mut o.events).await,
        HarnessEvent::Exited { error: Some(_) }
    ));
    assert_eq!(rig.driver.pool().stats().quarantined, 0);
}

#[tokio::test]
async fn failed_park_unload_quarantines_the_thread_and_exits_cleanly() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    o.session.close(CloseMode::Park).await.unwrap();
    let archive = server.expect("thread/archive").await;
    server
        .send(json!({"id": archive["id"], "error": {"code": -32603, "message": "archive failed"}}))
        .await;
    // A cleanup failure: no retirement notice, a clean exit, the thread id
    // kept. The thread is quarantined; its process drained and, with no
    // lease left, stopped before the exit.
    assert!(matches!(
        next(&mut o.events).await,
        HarnessEvent::Exited { error: None }
    ));
    assert_eq!(rig.driver.pool().stats().processes, 0);
    assert_eq!(o.session.native_ref().id.as_deref(), Some("th-1"));
}

pub(crate) async fn replay_failure(error: Value, early: bool) -> (TurnId, Vec<HarnessEvent>) {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let mut completion = turn_notice("turn/completed", "th-1", "failed");
    completion["params"]["turn"]["error"] = error;
    let turn = TurnId::new();
    let input = TurnInput::text("work");
    opened.session.start_turn(turn, input).await.unwrap();
    let request = server.expect("turn/start").await;
    let reply = json!({"turn": {"id": "turn-1", "status": "inProgress"}});
    if early {
        server.send(completion).await;
        server.reply(&request, reply).await;
    } else {
        server.reply(&request, reply).await;
        server.send(completion).await;
    }
    server.send(compaction_fence("th-1")).await;
    let mut events = Vec::new();
    loop {
        match next_any(&mut opened.events).await {
            HarnessEvent::Commands(_) => {}
            HarnessEvent::Event(kind @ EventKind::ItemUpserted { .. }) => {
                assert!(is_compaction_observation(kind));
                return (turn, events);
            }
            event => events.push(event),
        }
    }
}

#[tokio::test]
async fn first_turn_content_is_ordered_even_before_the_start_reply() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let turn = TurnId::new();
    opened
        .session
        .start_turn(turn, TurnInput::text("work"))
        .await
        .unwrap();
    let request = server.expect("turn/start").await;
    server
        .send(thread_notice(
            "item/completed",
            "th-1",
            json!({
                "turnId": "turn-1",
                "item": {"type": "agentMessage", "id": "message", "text": "done"}
            }),
        ))
        .await;
    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;
    server.send(compaction_fence("th-1")).await;
    assert!(is_compaction_observation(
        next_kind(&mut opened.events).await
    ));
    server
        .reply(
            &request,
            json!({"turn": {"id": "turn-1", "status": "inProgress"}}),
        )
        .await;
    assert!(
        matches!(next_kind(&mut opened.events).await, EventKind::TurnStarted { turn: started, .. } if started == turn)
    );
    assert!(
        matches!(next_kind(&mut opened.events).await, EventKind::ItemUpserted { item } if item.turn == Some(turn))
    );
    assert!(
        matches!(next_kind(&mut opened.events).await, EventKind::TurnEnded { turn: ended, outcome: TurnOutcome::Completed, .. } if ended == turn)
    );
}

#[tokio::test]
async fn confirmed_process_exit_ends_the_turn_without_a_local_marker() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "th-1").await;
    let (turn, _) = start_turn(&opened, server.as_mut().unwrap(), "work").await;
    assert!(
        matches!(next_kind(&mut opened.events).await, EventKind::TurnStarted { turn: started, .. } if started == turn)
    );
    drop(server);
    assert!(
        matches!(next_any(&mut opened.events).await, HarnessEvent::Event(EventKind::TurnEnded { turn: ended, .. }) if ended == turn)
    );
    assert!(matches!(
        next(&mut opened.events).await,
        HarnessEvent::Exited { .. }
    ));
}

#[tokio::test]
async fn a_quarantined_thread_reports_unconfirmed_exit_while_its_process_stays_live() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "th-1").await;
    let _sibling = rig.open(&mut server, spec(), "th-2").await;
    let server = server.as_mut().unwrap();
    opened.session.close(CloseMode::Park).await.unwrap();
    let archive = server.expect("thread/archive").await;
    server
        .send(json!({"id": archive["id"], "error": {"code": -32603, "message": "archive failed"}}))
        .await;
    assert_eq!(
        next(&mut opened.events).await,
        HarnessEvent::UnconfirmedExit { error: None }
    );
    assert_eq!(rig.driver.pool().stats().leased, 1);
}

#[tokio::test(start_paused = true)]
async fn a_finished_session_exits_while_the_quarantine_log_write_hangs() {
    let dir = tempfile::tempdir().unwrap();
    let mut rig = rig(CodexConfig {
        quarantine_log: Some(dir.path().join("log.json")),
        ..test_config()
    });
    *rig.connector.probe.lock() = Some(Arc::new(OwnPid));
    let mut server = None;
    let mut target = rig.open(&mut server, spec(), "th-1").await;
    let mut peer = rig.open(&mut server, spec(), "th-2").await;
    let late = rig.open(&mut server, spec(), "th-3").await;
    let server = server.as_mut().unwrap();
    let (turn, _) = start_turn(&peer, server, "other").await;
    let _hung = hold_log(rig.driver.pool()).await;
    target.session.close(CloseMode::Stop).await.unwrap();
    server.expect("thread/archive").await;
    // `next` waits for 5 s at most.
    let exit = HarnessEvent::UnconfirmedExit { error: None };
    assert_eq!(next(&mut target.events).await, exit);
    let pool = rig.driver.pool();
    let resume = pool.await_release("th-1", Duration::from_secs(1)).await;
    assert!(matches!(resume, Err(CodexError::Quarantined(_))));
    // A stall past the exit deadline does not stop the server of a busy peer.
    late.session.close(CloseMode::Stop).await.unwrap();
    tokio::time::advance(Duration::from_micros(41_000_001)).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!((pool.stats().quarantined, pool.stats().processes), (2, 1));
    let end = turn_notice("turn/completed", "th-2", "completed");
    server.send(end).await;
    let end = turn_end_of(&mut peer.events, turn).await;
    assert_eq!(end, TurnOutcome::Completed);
}

#[tokio::test]
async fn dropping_the_handle_parks_the_thread() {
    let mut rig = rig(test_config());
    let mut server = None;
    let o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let Opened {
        session,
        mut events,
    } = o;
    drop(session);
    let unsub = server.expect("thread/archive").await;
    server
        .reply(&unsub, json!({"status": "unsubscribed"}))
        .await;
    assert_eq!(
        next(&mut events).await,
        HarnessEvent::UnconfirmedExit { error: None }
    );
}

#[tokio::test]
async fn codex_thread_shell_id_stays_out_of_spawn_profile() {
    const KEY: &str = "FLEET_SESSION_ID";
    const SHELL_KEY: &str = "shell_environment_policy.set.FLEET_SESSION_ID";
    // Avoid unrelated native provider and shell PATH config reads.
    let mut rig = rig(CodexConfig {
        extra_thread_config: vec![("model_provider".into(), json!("openai"))],
        extra_env: vec![("PATH".into(), None)],
        ..test_config()
    });
    *rig.connector.user_agent.lock() = "fake/0.164.0 (test)";
    let mut server = None;
    let mut opened = Vec::new();
    let parent = SessionId::new();
    for (method, source, thread) in [
        ("thread/start", None, "started"),
        ("thread/resume", Some("saved"), "saved"),
        ("thread/fork", Some("fork-source"), "forked"),
    ] {
        let mut spec = spec();
        spec.parent = Some(parent);
        spec.env.push((KEY.into(), Some(parent.to_string())));
        spec.resume = source.map(|id| NativeRef {
            id: Some(id.into()),
            extra: Value::Null,
        });
        if method == "thread/fork" {
            spec.resume_mode = fleet_harness::ResumeMode::Fork { at: None };
        }
        let expected = spec.session.to_string();
        let (sink, events) = channel(16);
        let driver = rig.driver.clone();
        let open = tokio::spawn(async move { driver.open(spec, sink).await });
        if server.is_none() {
            server = Some(rig.servers.recv().await.unwrap());
        }
        let server = server.as_mut().unwrap();
        let request = tokio::time::timeout(Duration::from_secs(5), server.expect(method))
            .await
            .expect("the open request reached the shared app-server");
        server
            .reply(&request, json!({"thread": {"id": thread}}))
            .await;
        opened.push((open.await.unwrap().unwrap(), events));
        assert_eq!(request["params"]["config"][SHELL_KEY], expected, "{method}");
        assert_eq!(request["params"]["config"]["agents.enabled"], false);
        for key in ["features.multi_agent", "features.multi_agent_v2"] {
            assert_eq!(request["params"]["config"][key], false, "{method}");
        }
    }
    assert_eq!(rig.connector.connects.load(Ordering::SeqCst), 1);
    assert_eq!(rig.driver.pool().stats().leased, 3);
    let profile = rig.connector.spawn_profile.lock();
    let profile = profile.as_ref().unwrap();
    assert!(
        profile
            .env()
            .iter()
            .any(|(name, value)| name == KEY && value.is_none()),
        "the spawn profile must remove any inherited session ID"
    );
    assert!(
        profile
            .config_overrides()
            .iter()
            .all(|(key, _)| key != SHELL_KEY)
    );
}

#[tokio::test]
async fn resume_sends_thread_resume_and_unarchives_when_needed() {
    let mut rig = rig(test_config());
    let mut s = spec();
    let credential = SessionCredential::new(s.session, [0x5a; 32]);
    let credential_value = credential.to_env_value();
    s.credential = Some(credential);
    s.resume = Some(NativeRef {
        id: Some("th-old".to_owned()),
        extra: Value::Null,
    });
    let (sink, mut events) = channel(16);
    let driver = rig.driver.clone();
    let open = tokio::spawn(async move { driver.open(s, sink).await });
    let mut server = rig.servers.recv().await.unwrap();

    let read = server.expect("config/read").await;
    server.reply(&read, json!({"config": {}})).await;
    let first = server.expect("thread/resume").await;
    assert_eq!(first["params"]["config"]["model_provider"], "openai");
    assert_eq!(
        first["params"]["config"]["shell_environment_policy.set.FLEET_SESSION_CREDENTIAL"],
        credential_value
    );
    assert_eq!(first["params"]["threadId"], "th-old");
    assert_eq!(first["params"]["excludeTurns"], true);
    server
        .send(json!({"id": first["id"], "error": {"code": -32600,
            "message": "session th-old is archived. Run `codex unarchive th-old` to unarchive it first."}}))
        .await;
    let unarchive = server.expect("thread/unarchive").await;
    assert_eq!(unarchive["params"], json!({"threadId": "th-old"}));
    server
        .reply(&unarchive, json!({"thread": {"id": "th-old"}}))
        .await;
    let second = server.expect("thread/resume").await;
    assert_eq!(
        second["params"]["config"]["shell_environment_policy.set.FLEET_SESSION_CREDENTIAL"],
        credential_value
    );
    server
        .reply(
            &second,
            json!({"thread": {"id": "th-old", "model": "gpt-test"}}),
        )
        .await;

    let session = open.await.unwrap().unwrap();
    assert_eq!(session.native_ref().id.as_deref(), Some("th-old"));
    assert!(matches!(
        next(&mut events).await,
        HarnessEvent::NativeRef(_)
    ));
}

/// A resumed proxy thread must not retain its saved provider when Fleet selects native.
#[tokio::test]
async fn native_resume_explicitly_selects_the_effective_provider() {
    for configured in [None, Some("company_native")] {
        let mut rig = rig(test_config());
        let mut s = spec();
        s.resume = Some(NativeRef {
            id: Some("previously-proxied".to_owned()),
            extra: Value::Null,
        });
        let (sink, _events) = channel(16);
        let driver = rig.driver.clone();
        let open = tokio::spawn(async move { driver.open(s, sink).await });
        let mut server = rig.servers.recv().await.unwrap();
        let read = server.expect("config/read").await;
        server
            .reply(&read, json!({"config": {"model_provider": configured}}))
            .await;
        let resume = server.expect("thread/resume").await;
        assert_eq!(resume["params"]["threadId"], "previously-proxied");
        assert_eq!(
            resume["params"]["modelProvider"],
            configured.unwrap_or("openai")
        );
        assert!(
            resume["params"]["config"]
                .as_object()
                .unwrap()
                .keys()
                .all(|key| !key.starts_with("model_providers.fleet_endpoint"))
        );
        server
            .reply(&resume, json!({"thread": {"id": "previously-proxied"}}))
            .await;
        open.await.unwrap().unwrap();
    }
}

#[cfg(unix)]
async fn patch_shim_thread_config(cfg: CodexConfig, spec: SessionSpec) -> Value {
    let mut rig = rig(cfg);
    let (sink, _events) = channel(16);
    let open = tokio::spawn(async move { rig.driver.open(spec, sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    let request = server.expect("thread/start").await;
    server
        .reply(&request, json!({"thread": {"id": "patch"}}))
        .await;
    open.await.unwrap().unwrap();
    request["params"]["config"].clone()
}

#[cfg(unix)]
#[tokio::test]
async fn patch_shim_preserves_configured_shell_path() {
    const PATH_KEY: &str = "shell_environment_policy.set.PATH";
    let temp = tempfile::tempdir().unwrap();
    for (ferric, expected) in [
        (false, "/thread/bin:/opt/homebrew/bin:/usr/local/bin"),
        (true, "/ferric/bin:/bin:/opt/homebrew/bin:/usr/local/bin"),
    ] {
        let cfg = CodexConfig {
            binary: "sh".into(),
            patch_bin: Some(temp.path().to_owned()),
            extra_thread_config: vec![(PATH_KEY.into(), json!("/thread/bin"))],
            ..test_config()
        };
        let mut session = spec();
        let process_path = if ferric {
            "/ferric/bin:/bin"
        } else {
            "/process/bin:/bin"
        };
        session.env.push(("PATH".into(), Some(process_path.into())));
        if ferric {
            session
                .env
                .push(("FERRIC_HOME".into(), Some("/ferric".into())));
        }
        let config = patch_shim_thread_config(cfg, session).await;
        let actual = config[PATH_KEY].as_str().unwrap();
        let (head, tail) = actual
            .split_once(':')
            .expect("prepend shim to configured shell PATH");
        assert!(std::path::Path::new(head).starts_with(temp.path()));
        assert_eq!(tail, expected, "preserve configured shell PATH");
        assert_eq!(
            config["allow_login_shell"].as_bool(),
            ferric.then_some(false)
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn patch_shim_uses_selected_binary_with_restricted_environment() {
    use std::{
        fs,
        io::Write as _,
        os::unix::fs::PermissionsExt as _,
        process::{Command, Stdio},
    };

    let temp = tempfile::tempdir().unwrap();
    let shims = temp.path().join("shim");
    fs::create_dir(&shims).unwrap();
    let legacy = shims.join("apply_patch");
    fs::write(&legacy, b"#!/bin/sh\nexec \"${FLEET_CODEX_PATCH_BINARY:?Codex binary is not set}\" --codex-run-as-apply-patch \"$@\"\n").unwrap();
    fs::set_permissions(&legacy, fs::Permissions::from_mode(0o700)).unwrap();
    let mut targets = Vec::new();
    for (name, marker) in [("Codex 'one'", "first"), ("Codex $two", "second")] {
        let binary = temp.path().join(name);
        fs::write(
            &binary,
            format!("#!/bin/sh\nIFS= read -r input\nprintf '%s\\n' '{marker}' \"$@\" \"$input\"\nexit 23\n"),
        ).unwrap();
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
        let cfg = CodexConfig {
            binary: binary.clone(),
            patch_bin: Some(shims.clone()),
            extra_thread_config: vec![("shell_environment_policy.set.PATH".into(), json!("/bin"))],
            ..test_config()
        };
        let mut session = spec();
        session.env.push(("PATH".into(), Some("/bin".into())));
        let config = patch_shim_thread_config(cfg, session).await;
        let path = config["shell_environment_policy.set.PATH"]
            .as_str()
            .unwrap()
            .to_owned();
        targets.push((binary, marker, path));
    }
    let run = |path: &str, command: &str, input: &[u8]| {
        let mut child = Command::new("/bin/sh")
            .args(["-c", command])
            .env_clear()
            .env("PATH", path)
            .env("HOME", temp.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let _ = child.stdin.take().unwrap().write_all(input);
        child.wait_with_output().unwrap()
    };
    let with_arg = |path: &str| run(path, "exec apply_patch 'patch text'", b"stdin text\n");
    for (_, marker, path) in &targets {
        let result = with_arg(path);
        assert_eq!(
            result.status.code(),
            Some(23),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert_eq!(
            result.stdout,
            format!("{marker}\n--codex-run-as-apply-patch\npatch text\nstdin text\n").as_bytes()
        );
        let patch = "-n *** Begin Patch\n*** Add File: a\n+  $HOME 'é' \\  \n*** End Patch\n\n";
        let result = run(path, "exec apply_patch", patch.as_bytes());
        assert!(
            result.status.code() == Some(23)
                && result.stdout
                    == format!("{marker}\n--codex-run-as-apply-patch\n{patch}\n\n").as_bytes(),
            "shim did not forward stdin as one exact PATCH argument"
        );
        for (input, code, err_needle) in [
            (b"".as_slice(), 2, "Usage: apply_patch"),
            (b"bad\xff", 1, "Failed to read PATCH from stdin"),
            (b"\xf4\x90\x80\x80", 1, "Failed to read PATCH from stdin"),
            (b"\xf5\x80\x80\x80", 1, "Failed to read PATCH from stdin"),
            (b"a\0b", 1, "exceeds 131071 bytes or contains NUL"),
        ] {
            let result = run(path, "exec apply_patch", input);
            assert_eq!(result.status.code(), Some(code));
            assert_eq!(result.stdout, b"");
            assert!(
                String::from_utf8_lossy(&result.stderr).contains(err_needle),
                "stderr missing {err_needle:?}: {}",
                String::from_utf8_lossy(&result.stderr)
            );
        }
        let closed = run(path, "patch=previous exec apply_patch <&-", b"");
        assert_eq!(closed.status.code(), Some(1));
        assert_eq!(closed.stdout, b"");
        let dir_in = run(
            path,
            &format!(
                "patch=previous exec apply_patch < '{}'",
                temp.path().display()
            ),
            b"",
        );
        assert_eq!(dir_in.status.code(), Some(1));
        assert_eq!(dir_in.stdout, b"");
        let max_valid = "x".repeat(131_071);
        let at_limit = run(
            path,
            "LC_ALL=en_US.UTF-8 exec apply_patch",
            max_valid.as_bytes(),
        );
        assert_eq!(at_limit.status.code(), Some(23));
        assert_eq!(
            at_limit.stdout,
            format!("{marker}\n--codex-run-as-apply-patch\n{max_valid}\n\n").as_bytes()
        );
        let empty = run(path, "exec apply_patch ''", b"stdin text\n");
        assert_eq!(empty.status.code(), Some(23));
        assert_eq!(
            empty.stdout,
            format!("{marker}\n--codex-run-as-apply-patch\n\nstdin text\n").as_bytes()
        );
        let extra = run(path, "exec apply_patch one two", b"");
        assert_eq!(extra.status.code(), Some(2));
        assert_eq!(extra.stdout, b"");
        let oversized = run(
            path,
            "LC_ALL=en_US.UTF-8 exec apply_patch",
            &vec![b'x'; 131_072],
        );
        assert_eq!(oversized.status.code(), Some(1));
        assert_eq!(oversized.stdout, b"");
        let shim = std::env::split_paths(path)
            .next()
            .unwrap()
            .join("apply_patch");
        assert_eq!(shim.metadata().unwrap().permissions().mode() & 0o777, 0o700);
    }
    assert_ne!(targets[0].2, targets[1].2);
    let (missing, _, path) = &targets[0];
    fs::rename(missing, temp.path().join("moved-codex")).unwrap();
    let result = with_arg(path);
    assert!(!result.status.success());
    let error = String::from_utf8_lossy(&result.stderr);
    assert!(error.contains(missing.to_str().unwrap()), "{error}");
    assert!(
        error.contains("not found") || error.contains("No such file"),
        "{error}"
    );
}

#[tokio::test]
async fn native_resume_refuses_to_guess_when_provider_lookup_fails() {
    let mut rig = rig(test_config());
    let mut s = spec();
    s.resume = Some(NativeRef {
        id: Some("previously-proxied".to_owned()),
        extra: Value::Null,
    });
    let (sink, _events) = channel(16);
    let driver = rig.driver.clone();
    let open = tokio::spawn(async move { driver.open(s, sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    let read = server.expect("config/read").await;
    server
        .send(json!({"id": read["id"], "error": {"code": -32603, "message": "config unavailable"}}))
        .await;
    assert!(open.await.unwrap().is_err());
    assert_eq!(rig.driver.pool().stats().leased, 0);
}

#[tokio::test]
async fn routed_resume_explicitly_overrides_the_saved_native_provider() {
    use fleet_core::endpoint::{EndpointApi, EndpointCompat};
    use fleet_harness::endpoint::{ResolvedAuth, ResolvedEndpoint};
    for scope in [crate::EndpointScope::Thread, crate::EndpointScope::Process] {
        let mut rig = rig(CodexConfig {
            endpoint_scope: scope,
            ..test_config()
        });
        let mut s = spec();
        s.resume = Some(NativeRef {
            id: Some("previously-native".to_owned()),
            extra: Value::Null,
        });
        s.endpoint = Some(ResolvedEndpoint {
            name: "proxy".into(),
            api: EndpointApi::OpenAiResponses,
            base_url: "http://127.0.0.1:9/v1".to_owned(),
            auth: ResolvedAuth::None,
            headers: std::collections::BTreeMap::new(),
            compat: EndpointCompat::default(),
            model_override: None,
        });
        let (sink, _events) = channel(16);
        let driver = rig.driver.clone();
        let open = tokio::spawn(async move { driver.open(s, sink).await });
        let mut server = rig.servers.recv().await.unwrap();
        let resume = server.expect("thread/resume").await;
        assert_eq!(resume["params"]["modelProvider"], "fleet_endpoint");
        assert_eq!(resume["params"]["threadId"], "previously-native");
        server
            .reply(&resume, json!({"thread": {"id": "previously-native"}}))
            .await;
        open.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn fork_unarchives_a_parked_source_and_keeps_a_distinct_conversation() {
    let mut rig = rig(test_config());
    let mut s = spec();
    s.resume = Some(NativeRef {
        id: Some("parked-source".to_owned()),
        extra: Value::Null,
    });
    s.resume_mode = fleet_harness::ResumeMode::Fork { at: None };
    let (sink, _events) = channel(16);
    let driver = rig.driver.clone();
    let open = tokio::spawn(async move { driver.open(s, sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    let read = server.expect("config/read").await;
    server.reply(&read, json!({"config": {}})).await;
    let first = server.expect("thread/fork").await;
    assert_eq!(first["params"]["modelProvider"], "openai");
    server.send(json!({"id": first["id"], "error": {"code": -32600, "message": "session parked-source is archived"}})).await;
    let unarchive = server.expect("thread/unarchive").await;
    assert_eq!(unarchive["params"]["threadId"], "parked-source");
    server
        .reply(&unarchive, json!({"thread": {"id": "parked-source"}}))
        .await;
    let retry = server.expect("thread/fork").await;
    assert_eq!(retry["params"], first["params"]);
    server
        .reply(&retry, json!({"thread": {"id": "new-fork"}}))
        .await;
    let session = open.await.unwrap().unwrap();
    assert_eq!(session.native_ref().id.as_deref(), Some("new-fork"));
}

#[tokio::test]
async fn ferric_failure_refuses_codex_resume_retry_after_unarchive() {
    assert_ferric_refuses_retry(fleet_harness::ResumeMode::Continue, "thread/resume", false).await;
}

#[tokio::test]
async fn ferric_failure_refuses_codex_fork_retry_after_unarchive() {
    assert_ferric_refuses_retry(
        fleet_harness::ResumeMode::Fork { at: None },
        "thread/fork",
        false,
    )
    .await;
}

#[tokio::test]
async fn ferric_failure_refuses_codex_before_unarchive() {
    assert_ferric_refuses_retry(fleet_harness::ResumeMode::Continue, "thread/resume", true).await;
}

async fn assert_ferric_refuses_retry(
    resume_mode: fleet_harness::ResumeMode,
    method: &str,
    before_unarchive: bool,
) {
    let mut rig = rig(test_config());
    let mut spec = spec();
    spec.resume = Some(NativeRef {
        id: Some("th-old".to_owned()),
        extra: Value::Null,
    });
    spec.resume_mode = resume_mode;
    let ready = watch_ferric(&mut spec);
    let (sink, _events) = channel(16);
    let driver = rig.driver.clone();
    let mut open = tokio::spawn(async move { driver.open(spec, sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    let read = server.expect("config/read").await;
    server.reply(&read, json!({"config": {}})).await;
    let first = server.expect(method).await;
    if before_unarchive {
        ready.store(false, Ordering::Relaxed);
    }
    server
        .send(json!({"id": first["id"], "error": {"code": -32600,
            "message": "session th-old is archived"}}))
        .await;
    if !before_unarchive {
        let unarchive = server.expect("thread/unarchive").await;
        ready.store(false, Ordering::Relaxed);
        server.reply(&unarchive, json!({})).await;
    }
    tokio::select! {
        result = &mut open => assert!(matches!(result, Ok(Err(HarnessError::Unavailable(_))))),
        retry = server.recv() => panic!("unexpected retry: {retry}"),
    }
}

struct EchoHost {
    calls: AtomicUsize,
}

#[async_trait]
impl ToolHost for EchoHost {
    fn tools(&self) -> Vec<ToolDef> {
        vec![ToolDef {
            name: CompactString::new("fleet_ping"),
            description: "ping".to_owned(),
            input_schema: json!({"type": "object"}),
        }]
    }
    async fn call(&self, _ctx: fleet_harness::ToolCallCtx, name: &str, args: Value) -> ToolOutput {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if name == "fleet_ping" {
            ToolOutput::ok(format!("pong {}", args["who"].as_str().unwrap_or("?")))
        } else {
            ToolOutput::error("unknown tool")
        }
    }
}

#[tokio::test]
async fn dynamic_tools_are_declared_and_served_over_the_connection() {
    let mut rig = rig(test_config());
    let host = Arc::new(EchoHost {
        calls: AtomicUsize::new(0),
    });
    let mut s = spec();
    s.tools = Some(InjectedTools {
        host: Arc::clone(&host) as Arc<dyn ToolHost>,
        http: None,
    });
    let (sink, mut events) = channel(64);
    let driver = rig.driver.clone();
    let open = tokio::spawn(async move { driver.open(s, sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    let params = server.answer_thread_start("th-1").await;
    assert_eq!(params["dynamicTools"][0]["name"], "fleet_ping");
    let session = open.await.unwrap().unwrap();
    // The ref records the declaration, so a later resume knows the thread
    // has these tools.
    assert_eq!(
        session.native_ref().extra,
        json!({"dynamic_tools": ["fleet_ping"]})
    );
    assert!(matches!(
        next(&mut events).await,
        HarnessEvent::NativeRef(n) if n.extra == json!({"dynamic_tools": ["fleet_ping"]})
    ));
    let mut o = Opened { session, events };
    start_turn(&o, server_mut(&mut server), "ping").await;
    server
        .send(turn_notice("turn/started", "th-1", "inProgress"))
        .await;
    server
        .send(json!({"id": 5, "method": "item/tool/call", "params": {
            "threadId": "th-1", "turnId": "turn-1", "callId": "dyn-1", "namespace": null,
            "tool": "fleet_ping", "arguments": {"who": "me"}}}))
        .await;
    assert_eq!(
        server.recv().await,
        json!({"id": 5, "result": {"contentItems": [{"type": "inputText", "text": "pong me"}], "success": true}})
    );
    assert_eq!(host.calls.load(Ordering::SeqCst), 1);

    // Unknown tool: the host reports an error, which becomes success=false.
    server
        .send(json!({"id": 6, "method": "item/tool/call", "params": {
            "threadId": "th-1", "turnId": "turn-1", "callId": "dyn-2", "tool": "nope", "arguments": {}}}))
        .await;
    let reply = server.recv().await;
    assert_eq!(reply["id"], 6);
    assert_eq!(reply["result"]["success"], false);
    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;
    until_turn_end(&mut o.events).await;
}

fn server_mut(server: &mut Server) -> &mut Server {
    server
}

// ---- fleet tools on a resumed thread ------------------------------------

#[tokio::test]
async fn open_rechecks_prerequisites_after_waiting_for_a_thread() {
    let rig = rig(test_config());
    let mut spec = spec();
    spec.resume = Some(NativeRef {
        id: Some("th-old".to_owned()),
        extra: serde_json::Value::Null,
    });
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let check = ready.clone();
    spec.check_open = Some(Arc::new(move || {
        if check.load(Ordering::Relaxed) {
            Ok(())
        } else {
            Err(HarnessError::Unavailable("build tool unavailable".into()))
        }
    }));
    let lock = rig
        .driver
        .pool()
        .lock_thread("th-old", Duration::from_secs(5))
        .await
        .unwrap();
    let (sink, _events) = channel(16);
    let mut open = std::pin::pin!(rig.driver.open(spec, sink));
    assert!(futures::poll!(&mut open).is_pending());
    ready.store(false, Ordering::Relaxed);
    drop(lock);
    let result = tokio::time::timeout(Duration::from_secs(2), open).await;
    assert_eq!(rig.connector.connects.load(Ordering::Relaxed), 0);
    assert!(matches!(result, Ok(Err(HarnessError::Unavailable(_)))));
}

#[tokio::test]
async fn ferric_failure_refuses_codex_replacement_process() {
    let mut rig = rig(test_config());
    let mut spec = spec();
    let ready = watch_ferric(&mut spec);
    *rig.connector.close_first_while_ferric_fails.lock() = Some(ready);
    let (sink, _events) = channel(16);
    let open = rig.driver.open(spec, sink);
    let replacement = async {
        let _first = rig.servers.recv().await.unwrap();
        rig.servers.recv().await.unwrap()
    };
    tokio::select! {
        result = open => assert!(matches!(result, Err(HarnessError::Unavailable(_)))),
        _ = replacement => panic!("a replacement process started despite the refusal"),
    }
    assert_eq!(rig.connector.connects.load(Ordering::Relaxed), 1);
}

/// Resumes thread `th-old` with `extra` and optional `tools`; returns the
/// opened session, the process end and the `thread/resume` params.
async fn open_resumed(
    rig: &mut Rig,
    extra: Value,
    tools: Option<InjectedTools>,
) -> (Opened, Server, Value) {
    let mut s = spec();
    s.tools = tools;
    s.resume = Some(NativeRef {
        id: Some("th-old".to_owned()),
        extra,
    });
    let (sink, mut events) = channel(64);
    let driver = rig.driver.clone();
    let open = tokio::spawn(async move { driver.open(s, sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    let read = server.expect("config/read").await;
    server.reply(&read, json!({"config": {}})).await;
    let resume = server.expect("thread/resume").await;
    server
        .reply(&resume, json!({"thread": {"id": "th-old"}}))
        .await;
    let session = open.await.unwrap().unwrap();
    // The handle announces the resume ref before anything else.
    assert!(matches!(
        next(&mut events).await,
        HarnessEvent::NativeRef(_)
    ));
    (Opened { session, events }, server, resume["params"].clone())
}

fn echo_tools(host: &Arc<EchoHost>, http: bool) -> InjectedTools {
    InjectedTools {
        host: Arc::clone(host) as Arc<dyn ToolHost>,
        http: http.then(|| fleet_harness::tools::McpHttpRoute {
            url: "http://127.0.0.1:9/mcp".to_owned(),
            bearer: "route-token".to_owned(),
        }),
    }
}

/// Runs one turn in which Codex calls `tool`; returns the reply result and
/// the events up to the turn end.
async fn call_tool_in_a_turn(
    o: &mut Opened,
    server: &mut Server,
    tool: &str,
) -> (Value, Vec<EventKind>) {
    start_turn(o, server, "go").await;
    server
        .send(turn_notice("turn/started", "th-old", "inProgress"))
        .await;
    server
        .send(json!({"id": 5, "method": "item/tool/call", "params": {
            "threadId": "th-old", "turnId": "turn-1", "callId": "dyn-1", "namespace": null,
            "tool": tool, "arguments": {"who": "me"}}}))
        .await;
    let reply = server.recv().await;
    assert_eq!(reply["id"], 5);
    server
        .send(turn_notice("turn/completed", "th-old", "completed"))
        .await;
    (reply["result"].clone(), until_turn_end(&mut o.events).await)
}

fn is_tool_unavailable(event: &EventKind) -> bool {
    matches!(event, EventKind::Notice { notice } if notice.code == "tool_unavailable")
}

#[tokio::test]
async fn a_resumed_thread_with_dynamic_fleet_tools_serves_them_without_a_second_route() {
    let mut rig = rig(test_config());
    let host = Arc::new(EchoHost {
        calls: AtomicUsize::new(0),
    });
    let extra = json!({"dynamic_tools": ["fleet_ping"]});
    let (mut o, mut server, params) =
        open_resumed(&mut rig, extra.clone(), Some(echo_tools(&host, true))).await;
    // `thread/resume` takes no dynamic tools, and the tools the thread has
    // are not offered a second time through the HTTP route.
    assert!(params.get("dynamicTools").is_none());
    assert!(
        params["config"].get("mcp_servers.fleet").is_none(),
        "{params}"
    );
    // The record is kept for the next resume.
    assert_eq!(o.session.native_ref().extra, extra);

    let (result, events) = call_tool_in_a_turn(&mut o, &mut server, "fleet_ping").await;
    assert_eq!(
        result,
        json!({"contentItems": [{"type": "inputText", "text": "pong me"}], "success": true})
    );
    assert_eq!(host.calls.load(Ordering::SeqCst), 1);
    assert!(!events.iter().any(is_tool_unavailable), "{events:?}");
}

#[tokio::test]
async fn a_legacy_resume_without_the_record_serves_current_fleet_tools_and_keeps_the_route() {
    let mut rig = rig(test_config());
    let host = Arc::new(EchoHost {
        calls: AtomicUsize::new(0),
    });
    // A row that predates the record: nothing says the thread has dynamic
    // tools, so the route stays, and a call for a current tool is served.
    let (mut o, mut server, params) =
        open_resumed(&mut rig, Value::Null, Some(echo_tools(&host, true))).await;
    assert_eq!(
        params["config"]["mcp_servers.fleet"]["url"],
        "http://127.0.0.1:9/mcp"
    );
    assert_eq!(o.session.native_ref().extra, Value::Null);

    let (result, _) = call_tool_in_a_turn(&mut o, &mut server, "fleet_ping").await;
    assert_eq!(result["success"], true);
    assert_eq!(host.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_dynamic_call_nobody_can_serve_says_so_and_leaves_a_notice() {
    let mut rig = rig(test_config());
    // A resumed thread whose session has no tool host.
    let (mut o, mut server, _) =
        open_resumed(&mut rig, json!({"dynamic_tools": ["fleet_ping"]}), None).await;
    let (result, events) = call_tool_in_a_turn(&mut o, &mut server, "fleet_ping").await;
    assert_eq!(result["success"], false);
    let text = result["contentItems"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("`fleet_ping` is not available in this session")
            && text.contains("without a tool host"),
        "{text}"
    );
    assert!(!text.contains("no active session"), "{text}");
    let notices: Vec<_> = events
        .iter()
        .filter_map(|e| match e {
            EventKind::Notice { notice } if notice.code == "tool_unavailable" => Some(notice),
            _ => None,
        })
        .collect();
    assert_eq!(notices.len(), 1, "{events:?}");
    assert_eq!(notices[0].severity, Severity::Warning);
    assert_eq!(notices[0].message, text);
}

#[tokio::test]
async fn a_tool_fleet_no_longer_offers_is_refused_not_forwarded_to_the_host() {
    let mut rig = rig(test_config());
    let host = Arc::new(EchoHost {
        calls: AtomicUsize::new(0),
    });
    let (mut o, mut server, _) = open_resumed(
        &mut rig,
        json!({"dynamic_tools": ["fleet_ping", "fleet_gone"]}),
        Some(echo_tools(&host, false)),
    )
    .await;
    let (result, events) = call_tool_in_a_turn(&mut o, &mut server, "fleet_gone").await;
    assert_eq!(result["success"], false);
    assert!(
        result["contentItems"][0]["text"]
            .as_str()
            .unwrap()
            .contains("`fleet_gone` is not available"),
        "{result}"
    );
    assert_eq!(host.calls.load(Ordering::SeqCst), 0);
    assert!(events.iter().any(is_tool_unavailable), "{events:?}");
}

#[tokio::test]
async fn ambient_mcp_servers_are_disabled_per_thread() {
    let mut rig = rig(CodexConfig {
        disable_ambient_mcp: true,
        ..test_config()
    });
    let (sink, _events) = channel(16);
    let driver = rig.driver.clone();
    let mut s = spec();
    s.env.push(("PATH".into(), Some("/fixture/bin".into())));
    let session_id = s.session.to_string();
    let open = tokio::spawn(async move { driver.open(s, sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    let read = server.expect("config/read").await;
    assert_eq!(read["params"], json!({"cwd": "/work/tree"}));
    server
        .reply(
            &read,
            json!({"config": {"shell_environment_policy": {"exclude": ["PATH"]}, "mcp_servers": {
                "node_repl": {"command": "x", "enabled": true},
                "off": {"command": "y", "enabled": false},
                "fleet": {"url": "http://x", "enabled": true},
                "dotted.name": {"command": "z"},
            }}}),
        )
        .await;
    let params = server.answer_thread_start("th-1").await;
    open.await.unwrap().unwrap();
    assert_eq!(
        params["config"],
        json!({
            "features.plugins": false,
            "features.apps": false,
            "features.multi_agent": false,
            "features.multi_agent_v2": false,
            "mcp_servers.node_repl.enabled": false,
            "shell_environment_policy.set.FLEET_SESSION_ID": session_id,
        })
    );
}

#[tokio::test]
async fn an_open_can_be_repeated_until_it_asks_for_the_thread() {
    let mut config = test_config();
    config.disable_ambient_mcp = true;
    let mut rig = rig(config);
    let counter = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let asked = Arc::new(AtomicBool::new(false));
    let guarded = || {
        let mut spec = spec();
        let epoch = fleet_harness::AuthorityEpoch::now(Arc::clone(&counter));
        spec.open_authority = Some((epoch, Arc::clone(&asked)));
        spec
    };
    let (driver, spec, (sink, _events)) = (rig.driver.clone(), guarded(), channel(16));
    let first = tokio::spawn(async move { driver.open(spec, sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    let read = server.expect("config/read").await;
    counter.fetch_add(1, Ordering::SeqCst);
    server.reply(&read, json!({"config": {}})).await;
    let first = first.await.unwrap();
    assert!(matches!(first, Err(HarnessError::AuthorityChanged)));
    assert!(!asked.load(Ordering::SeqCst));
    assert_eq!(rig.driver.pool().stats().leased, 0);
    let mut server = Some(server);
    let opened = rig.open(&mut server, guarded(), "th-1").await;
    assert!(asked.load(Ordering::SeqCst), "no repeat from here on");
    start_turn(&opened, server.as_mut().unwrap(), "once").await;
}

#[tokio::test]
async fn a_level_lowered_during_the_build_check_sends_no_fork() {
    let mut rig = rig(test_config());
    let mut spec = spec();
    spec.resume = Some(NativeRef {
        id: Some("th-old".to_owned()),
        extra: Value::Null,
    });
    spec.resume_mode = fleet_harness::ResumeMode::Fork { at: None };
    let counter = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let asked = Arc::new(AtomicBool::new(false));
    let epoch = fleet_harness::AuthorityEpoch::now(Arc::clone(&counter));
    spec.open_authority = Some((epoch, Arc::clone(&asked)));
    let last = Arc::new(AtomicBool::new(false));
    let lowers = Arc::clone(&last);
    spec.check_open = Some(Arc::new(move || {
        if lowers.load(Ordering::SeqCst) {
            counter.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }));
    let (sink, _events) = channel(16);
    let driver = rig.driver.clone();
    let mut open = tokio::spawn(async move { driver.open(spec, sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    let read = server.expect("config/read").await;
    // Only the check directly before `thread/fork` comes after this reply.
    last.store(true, Ordering::SeqCst);
    server.reply(&read, json!({"config": {}})).await;
    tokio::select! {
        result = &mut open => assert!(matches!(result, Ok(Err(HarnessError::AuthorityChanged)))),
        fork = server.recv() => panic!("unexpected request: {fork}"),
    }
    assert!(!asked.load(Ordering::SeqCst));
}

#[tokio::test]
async fn config_read_failure_does_not_fail_the_open() {
    let mut rig = rig(CodexConfig {
        disable_ambient_mcp: true,
        ..test_config()
    });
    let (sink, _events) = channel(16);
    let driver = rig.driver.clone();
    let mut s = spec();
    s.env.push(("PATH".into(), Some("/fixture/bin".into())));
    let session_id = s.session.to_string();
    let open = tokio::spawn(async move { driver.open(s, sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    let read = server.expect("config/read").await;
    server
        .send(json!({"id": read["id"], "error": {"code": -32603, "message": "boom"}}))
        .await;
    let params = server.answer_thread_start("th-1").await;
    open.await.unwrap().unwrap();
    assert_eq!(
        params["config"],
        json!({
            "features.plugins": false,
            "features.apps": false,
            "features.multi_agent": false,
            "features.multi_agent_v2": false,
            "shell_environment_policy.set.FLEET_SESSION_ID": session_id,
        })
    );
}

#[cfg(unix)]
#[tokio::test]
async fn inherited_shell_path_respects_native_policy_with_ambient_mcp_enabled() {
    const FIXTURE: &str = "FLEET_CODEX_NATIVE_POLICY_FIXTURE";
    if std::env::var_os(FIXTURE).is_none() {
        let output = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "session::tests::inherited_shell_path_respects_native_policy_with_ambient_mcp_enabled",
            ])
            .env_clear()
            .env(FIXTURE, "1")
            .env("PATH", "/fixture/bin")
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
        return;
    }
    for (policy, expected) in [
        (json!({"inherit": "none"}), None),
        (json!({"exclude": ["PATH"]}), None),
        (
            json!({"set": {"PATH": "/native/bin:/usr/local/bin"}}),
            Some("/native/bin:/usr/local/bin:/opt/homebrew/bin"),
        ),
        (Value::Null, None),
    ] {
        let Rig {
            driver,
            mut servers,
            ..
        } = rig(test_config());
        let (sink, _events) = channel(16);
        let open = tokio::spawn(async move { driver.open(spec(), sink).await });
        let mut server = servers.recv().await.unwrap();
        let read = server.expect("config/read").await;
        if policy.is_null() {
            server
                .send(json!({"id": read["id"], "error": {"code": -32603, "message": "boom"}}))
                .await;
        } else {
            server
                .reply(
                    &read,
                    json!({"config": {"shell_environment_policy": policy}}),
                )
                .await;
        }
        let params = server.answer_thread_start("th-1").await;
        open.await.unwrap().unwrap();
        assert_eq!(
            params["config"]["shell_environment_policy.set.PATH"].as_str(),
            expected
        );
    }
}

#[test]
fn only_a_missing_thread_counts_as_a_gone_conversation() {
    let gone = "no rollout found for thread id 019f8b17-16cf-7671";
    // The "401" in this ID makes it a sign-in error, which never counts.
    let sign_in = "no rollout found for thread id 019f8b17-4013-7671";
    for message in [gone, sign_in, "thread x is closing"] {
        let error = crate::protocol::envelope::RpcError {
            code: -32600,
            message: message.into(),
            data: None,
        };
        let method = "thread/resume";
        let error = HarnessError::from(CodexError::Rpc { method, error });
        assert_eq!(error.conversation_gone(), message == gone, "{error:?}");
    }
}

#[tokio::test]
async fn open_failure_releases_the_lease() {
    let mut rig = rig(test_config());
    let (sink, _events) = channel(16);
    let driver = rig.driver.clone();
    let s = spec();
    let open = tokio::spawn(async move { driver.open(s, sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    let req = server.expect("thread/start").await;
    server
        .send(json!({"id": req["id"], "error": {"code": -32600, "message": "bad cwd"}}))
        .await;
    assert!(open.await.unwrap().is_err());
    assert_eq!(rig.driver.pool().stats().leased, 0);
}

#[tokio::test]
async fn driver_shutdown_stops_open_sessions_cleanly() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    start_turn(&o, server, "work").await;
    rig.driver.shutdown().await;
    let events = until_turn_end(&mut o.events).await;
    assert!(matches!(
        events.last(),
        Some(EventKind::TurnEnded {
            outcome: TurnOutcome::Interrupted,
            ..
        })
    ));
    assert!(matches!(
        next(&mut o.events).await,
        HarnessEvent::Exited { error: None }
    ));
    // No new sessions after shutdown.
    let (sink, _e) = channel(4);
    assert!(rig.driver.open(spec(), sink).await.is_err());
}

#[test]
fn request_ids_in_events_are_fleet_ids_not_wire_ids() {
    // The fleet id is minted by the adapter; the wire id never leaks.
    let a = RequestId::new();
    let b = RequestId::new();
    assert_ne!(a, b);
}

/// The turns of the transcript items that report an interruption by Codex.
fn interruption_warnings(events: &[EventKind]) -> Vec<Option<TurnId>> {
    let is_warning = |body: &ItemBody| matches!(body, ItemBody::Notice(notice) if notice.code == "codex_turn_interrupted");
    events
        .iter()
        .filter_map(|event| match event {
            EventKind::ItemUpserted { item } if is_warning(&item.body) => Some(item.turn),
            _ => None,
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn an_interruption_by_codex_stays_in_the_transcript_and_a_later_stop_does_not_hide_it() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let (turn, _) = start_turn(&o, server, "work").await;
    server
        .send(turn_notice("turn/completed", "th-1", "interrupted"))
        .await;
    let events = until_turn_end(&mut o.events).await;
    assert_eq!(interruption_warnings(&events), [Some(turn)]);

    // Codex ends the next turn before it answers its start; then the person
    // stops the turn, which still runs for Fleet.
    let next_turn = TurnId::new();
    o.session
        .start_turn(next_turn, TurnInput::text("next"))
        .await
        .unwrap();
    let request = server.expect("turn/start").await;
    server
        .send(turn_notice_for(
            "turn/completed",
            "th-1",
            "turn-2",
            "interrupted",
        ))
        .await;
    // The actor reports this frame after it has read the completion.
    server.send(compaction_fence("th-1")).await;
    assert!(is_compaction_observation(next_kind(&mut o.events).await));
    o.session.interrupt().await.unwrap();
    server
        .reply(
            &request,
            json!({"turn": {"id": "turn-2", "status": "inProgress"}}),
        )
        .await;
    let events = until_turn_end(&mut o.events).await;
    assert_eq!(interruption_warnings(&events), [Some(next_turn)]);
}

#[tokio::test]
async fn interrupt_racing_start_turn_is_remembered_until_the_codex_turn_id_is_known() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();

    let turn = TurnId::new();
    o.session
        .start_turn(turn, TurnInput::text("x"))
        .await
        .unwrap();
    let turn_start = server.expect("turn/start").await;
    // Interrupt while Codex has not answered turn/start yet: returns at once.
    tokio::time::timeout(Duration::from_millis(50), o.session.interrupt())
        .await
        .expect("interrupt must not wait for the turn id")
        .unwrap();
    server
        .reply(
            &turn_start,
            json!({"turn": {"id": "turn-1", "status": "inProgress"}}),
        )
        .await;
    // Once the id is known the interrupt goes out.
    let req = server.expect("turn/interrupt").await;
    assert_eq!(req["params"]["turnId"], "turn-1");
    server.reply(&req, json!({})).await;
    server
        .send(turn_notice("turn/completed", "th-1", "interrupted"))
        .await;
    let events = until_turn_end(&mut o.events).await;
    assert_eq!(interruption_warnings(&events).len(), 0);
    assert!(matches!(
        events.last(),
        Some(EventKind::TurnEnded {
            outcome: TurnOutcome::Interrupted,
            ..
        })
    ));
    assert_quiet(&mut o.events).await;
}

#[tokio::test]
async fn parkable_only_when_idle_and_nothing_is_pending() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    assert!(o.session.parkable());
    start_turn(&o, server, "touch x").await;
    assert!(!o.session.parkable(), "a turn is running");
    let request = approval_request(&mut o, server).await;
    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;
    until_turn_end(&mut o.events).await;
    // The completed turn withdrew the approval.
    assert!(o.session.parkable());
    let _ = request;
}

/// A scripted app-server that answers every request the way Codex would, so
/// hundreds of sessions can run without a human in the loop.
async fn auto_server(mut server: Server) {
    let mut threads = 0_u32;
    loop {
        let req = server.recv().await;
        let method = req["method"].as_str().unwrap_or_default().to_owned();
        match method.as_str() {
            "config/read" => server.reply(&req, json!({"config": {}})).await,
            "thread/start" => {
                threads += 1;
                server
                    .reply(
                        &req,
                        json!({"thread": {"id": format!("t{threads}-{}", std::process::id())}}),
                    )
                    .await;
            }
            "turn/start" => {
                let thread = req["params"]["threadId"].as_str().unwrap().to_owned();
                let text = req["params"]["input"][0]["text"]
                    .as_str()
                    .unwrap()
                    .to_owned();
                let turn = format!("turn-{thread}");
                server
                    .reply(&req, json!({"turn": {"id": turn, "status": "inProgress"}}))
                    .await;
                server
                    .send(
                        json!({"method": "turn/started", "params": {"threadId": thread,
                        "turn": {"id": turn, "status": "inProgress", "items": []}}}),
                    )
                    .await;
                for chunk in 0..5 {
                    server
                        .send(json!({"method": "item/agentMessage/delta", "params": {
                            "threadId": thread, "turnId": turn, "itemId": "m", "delta": format!("{chunk}")}}))
                        .await;
                }
                server
                    .send(json!({"method": "item/completed", "params": {"threadId": thread, "turnId": turn,
                        "item": {"type": "agentMessage", "id": "m", "text": format!("echo {text} from {thread}")},
                        "completedAtMs": 1}}))
                    .await;
                server
                    .send(
                        json!({"method": "turn/completed", "params": {"threadId": thread,
                        "turn": {"id": turn, "status": "completed", "items": []}}}),
                    )
                    .await;
            }
            "thread/unsubscribe" | "thread/archive" => server.reply(&req, json!({})).await,
            other => panic!("auto server got unexpected {other}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scale_smoke_130_sessions_over_three_processes() {
    const SESSIONS: usize = 130;
    let mut rig = rig(CodexConfig {
        max_threads_per_process: 64,
        ..test_config()
    });
    // Serve every started process with the auto server.
    let mut servers = std::mem::replace(&mut rig.servers, mpsc::unbounded_channel().1);
    let serving = tokio::spawn(async move {
        while let Some(server) = servers.recv().await {
            tokio::spawn(auto_server(server));
        }
    });

    let opens = (0..SESSIONS).map(|_| {
        let driver = rig.driver.clone();
        tokio::spawn(async move {
            let (sink, events) = channel(256);
            let session = driver.open(spec(), sink).await.expect("open");
            (session, events)
        })
    });
    let mut sessions: Vec<Opened> = futures::future::join_all(opens)
        .await
        .into_iter()
        .map(|r| {
            let (session, events) = r.unwrap();
            Opened { session, events }
        })
        .collect();
    assert_eq!(
        rig.connector.connects.load(Ordering::SeqCst),
        3,
        "ceil(130/64) processes"
    );
    let stats = rig.driver.pool().stats();
    assert_eq!((stats.processes, stats.leased), (3, SESSIONS));

    // One turn each, all at once.
    let turns = sessions.iter_mut().enumerate().map(|(i, o)| {
        let session = Arc::clone(&o.session);
        async move {
            let turn = TurnId::new();
            session
                .start_turn(turn, TurnInput::text(format!("n{i}")))
                .await
                .unwrap();
            (i, turn)
        }
    });
    let started = futures::future::join_all(turns).await;
    for (i, turn) in started {
        let o = &mut sessions[i];
        let mut starts = 0;
        let mut reply = String::new();
        loop {
            match next(&mut o.events).await {
                HarnessEvent::Event(EventKind::TurnStarted { turn: t, .. }) => {
                    assert_eq!(t, turn);
                    starts += 1;
                }
                HarnessEvent::Event(EventKind::ItemUpserted {
                    item:
                        Item {
                            body: ItemBody::Message { content, .. },
                            ..
                        },
                }) => {
                    if let [fleet_core::event::ContentBlock::Text { text }] = content.as_slice() {
                        reply.clone_from(text);
                    }
                }
                HarnessEvent::Event(EventKind::TurnEnded {
                    turn: t, outcome, ..
                }) => {
                    assert_eq!(t, turn);
                    assert!(matches!(outcome, TurnOutcome::Completed));
                    break;
                }
                _ => {}
            }
        }
        assert_eq!(starts, 1);
        // Each session saw exactly its own reply.
        assert!(
            reply.starts_with(&format!("echo n{i} from ")),
            "session {i} got {reply:?}"
        );
    }

    for o in &sessions {
        o.session.close(CloseMode::Park).await.unwrap();
    }
    // `close` only enqueues; each session releases its slot before its terminal event.
    for o in &mut sessions {
        loop {
            if matches!(
                next(&mut o.events).await,
                HarnessEvent::UnconfirmedExit { error: None }
            ) {
                break;
            }
        }
    }
    assert_eq!(rig.driver.pool().stats().leased, 0);
    rig.driver.shutdown().await;
    serving.abort();
}

#[tokio::test]
async fn a_spoofed_effect_is_rejected_and_the_offered_effect_wins() {
    // Regression (Gate 2b #5): `{option: "deny", effect: allow_always}` was
    // honoured as an allow for the session.
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    start_turn(&o, server, "touch x").await;
    let request = approval_request(&mut o, server).await;

    // An option that was never offered is refused, and the request stays open.
    let err = o
        .session
        .respond(
            request.id,
            Decision::Selected {
                option: "allow_forever".into(),
                effect: DecisionEffect::AllowAlways,
                message: None,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, HarnessError::Protocol(_)), "{err:?}");

    // A real option with a lying effect: the option's own effect decides.
    o.session
        .respond(
            request.id,
            Decision::Selected {
                option: "deny".into(),
                effect: DecisionEffect::AllowAlways,
                message: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        server.recv().await,
        json!({"id": 0, "result": {"decision": "decline"}})
    );
    loop {
        match next_kind(&mut o.events).await {
            EventKind::ApprovalResolved {
                request: r,
                decision,
            } => {
                assert_eq!(r, request.id);
                // The recorded decision carries the offered effect, not the claim.
                assert!(
                    matches!(
                        decision,
                        Decision::Selected {
                            effect: DecisionEffect::DenyOnce,
                            ..
                        }
                    ),
                    "{decision:?}"
                );
                break;
            }
            EventKind::ItemUpserted {
                item:
                    Item {
                        body: ItemBody::ToolCall(c),
                        ..
                    },
            } => {
                assert_eq!(c.status, fleet_core::event::ToolStatus::Denied);
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    // Only the first valid answer counts.
    assert!(matches!(
        o.session.respond(request.id, Decision::Cancelled).await,
        Err(HarnessError::UnknownRequest(_))
    ));
}

#[tokio::test]
async fn a_stalled_consumer_route_drop_interrupts_and_unsubscribes_the_thread() {
    // Regression (Gate 2b #10): the connection dropped the route of a stalled
    // session, the session ended and released its lease, and the server kept
    // running the thread.
    let mut rig = rig_with_inbox(test_config(), 4);
    // Nobody reads this one-slot sink until later: the actor stalls on its
    // first emit, so its inbox fills up.
    let (sink, mut events) = channel(1);
    let driver = rig.driver.clone();
    let open = tokio::spawn(async move { driver.open(spec(), sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    server.answer_thread_start("th-1").await;
    let session = open.await.unwrap().unwrap();

    session
        .start_turn(TurnId::new(), TurnInput::text("work"))
        .await
        .unwrap();
    let req = server.expect("turn/start").await;
    server
        .reply(
            &req,
            json!({"turn": {"id": "turn-1", "status": "inProgress"}}),
        )
        .await;
    for i in 0..12 {
        server
            .send(thread_notice(
                "item/completed",
                "th-1",
                json!({"item": {"type": "agentMessage", "id": format!("m{i}"), "text": "t"},
                       "completedAtMs": 1}),
            ))
            .await;
    }
    // The stall timeout (500 ms in this rig) passes, the route is dropped ...
    tokio::time::sleep(Duration::from_millis(900)).await;
    // ... then the consumer wakes up and the session finds its inbox ended.
    let drain = tokio::spawn(async move {
        let mut seen = Vec::new();
        while let Some(event) = events.recv().await {
            let exited = matches!(
                event,
                HarnessEvent::Exited { .. } | HarnessEvent::UnconfirmedExit { .. }
            );
            seen.push(event);
            if exited {
                break;
            }
        }
        seen
    });
    // The server is told to stop the turn and to let go of the thread.
    let interrupt = server.expect("turn/interrupt").await;
    assert_eq!(
        interrupt["params"],
        json!({"threadId": "th-1", "turnId": "turn-1"})
    );
    let unsub = server.expect("thread/unsubscribe").await;
    assert_eq!(unsub["params"], json!({"threadId": "th-1"}));

    let seen = drain.await.unwrap();
    assert!(seen.iter().any(|e| matches!(
        e,
        HarnessEvent::LocalTurnEnd {
            outcome: TurnOutcome::Failed {
                retryable: true,
                ..
            },
            ..
        }
    )));
    assert!(matches!(
        seen.last(),
        Some(HarnessEvent::UnconfirmedExit { error: Some(_) })
    ));
    assert_eq!(rig.driver.pool().stats().leased, 0);
}

#[tokio::test]
async fn opening_a_thread_another_session_owns_is_busy_and_does_not_steal_its_events() {
    // Regression (Gate 2b nit): the second open replaced the first session's
    // route.
    let mut rig = rig(test_config());
    let mut server = None;
    let mut first = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();

    let (sink, _events) = channel(16);
    let driver = rig.driver.clone();
    let second = tokio::spawn(async move { driver.open(spec(), sink).await });
    server.answer_thread_start("th-1").await;
    assert!(matches!(second.await.unwrap(), Err(HarnessError::Busy)));
    assert_eq!(
        rig.driver.pool().stats().leased,
        1,
        "the refused open must release its slot"
    );

    // The first session still gets its events.
    start_turn(&first, server, "hello").await;
    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;
    let events = until_turn_end(&mut first.events).await;
    assert!(matches!(
        events.last(),
        Some(EventKind::TurnEnded {
            outcome: TurnOutcome::Completed,
            ..
        })
    ));
}

struct BlockingHost {
    ctxs: parking_lot::Mutex<Vec<fleet_harness::ToolCallCtx>>,
    release: tokio::sync::Notify,
    started: tokio::sync::Notify,
}

#[async_trait]
impl ToolHost for BlockingHost {
    fn tools(&self) -> Vec<ToolDef> {
        vec![ToolDef {
            name: CompactString::new("fleet_block"),
            description: "blocks".to_owned(),
            input_schema: json!({"type": "object"}),
        }]
    }
    async fn call(&self, ctx: fleet_harness::ToolCallCtx, _name: &str, _args: Value) -> ToolOutput {
        self.ctxs.lock().push(ctx);
        self.started.notify_one();
        self.release.notified().await;
        ToolOutput::ok("released")
    }
}

#[tokio::test]
async fn dynamic_tool_calls_are_capped_and_carry_their_context() {
    let mut rig = rig(test_config());
    let host = Arc::new(BlockingHost {
        ctxs: parking_lot::Mutex::new(Vec::new()),
        release: tokio::sync::Notify::new(),
        started: tokio::sync::Notify::new(),
    });
    let mut s = spec();
    s.tools = Some(InjectedTools {
        host: Arc::clone(&host) as Arc<dyn ToolHost>,
        http: None,
    });
    let (sink, events) = channel(256);
    let driver = rig.driver.clone();
    let open = tokio::spawn(async move { driver.open(s, sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    server.answer_thread_start("th-1").await;
    let session = open.await.unwrap().unwrap();
    let mut o = Opened { session, events };
    assert!(matches!(
        next(&mut o.events).await,
        HarnessEvent::NativeRef(_)
    ));
    let (turn, _) = start_turn(&o, &mut server, "go").await;
    server
        .send(turn_notice("turn/started", "th-1", "inProgress"))
        .await;
    // The first call is announced as an item before its request arrives.
    server
        .send(thread_notice(
            "item/started",
            "th-1",
            json!({"turnId": "turn-1", "item": {"type": "dynamicToolCall", "id": "dyn-0", "tool": "fleet_block",
                            "arguments": {}, "status": "inProgress"}, "startedAtMs": 1}),
        ))
        .await;
    wait_for_tool_item(&mut o.events).await;
    for i in 0..=super::MAX_TOOL_CALLS {
        server
            .send(
                json!({"id": 100 + i, "method": "item/tool/call", "params": {
                "threadId": "th-1", "turnId": "turn-1", "callId": format!("dyn-{i}"),
                "tool": "fleet_block", "arguments": {}}}),
            )
            .await;
    }
    // Call number 17 is refused at once, as a failed tool result.
    let refused = server.recv().await;
    assert_eq!(refused["id"], 100 + super::MAX_TOOL_CALLS);
    assert_eq!(refused["result"]["success"], false);
    assert!(
        refused["result"]["contentItems"][0]["text"]
            .as_str()
            .unwrap()
            .contains("too many concurrent tool calls")
    );
    assert_eq!(host.ctxs.lock().len(), super::MAX_TOOL_CALLS);

    // The context identifies turn, item (when known) and provider call id.
    let ctxs = host.ctxs.lock().clone();
    assert!(ctxs.iter().all(|c| c.turn == Some(turn)));
    let first = ctxs
        .iter()
        .find(|c| c.native_call_id.as_deref() == Some("dyn-0"))
        .expect("ctx for dyn-0");
    assert!(first.item.is_some(), "dyn-0 was announced as an item");
    let second = ctxs
        .iter()
        .find(|c| c.native_call_id.as_deref() == Some("dyn-1"))
        .expect("ctx for dyn-1");
    assert!(second.item.is_none());

    // Releasing the 16 running calls answers all of them.
    host.release.notify_waiters();
    let mut answered = std::collections::BTreeSet::new();
    for _ in 0..super::MAX_TOOL_CALLS {
        let r = server.recv().await;
        assert_eq!(r["result"]["success"], true);
        answered.insert(r["id"].as_u64().unwrap());
    }
    assert_eq!(answered.len(), super::MAX_TOOL_CALLS);
}

#[tokio::test]
async fn steer_sent_while_turn_start_is_in_flight_waits_for_the_turn_id() {
    let mut rig = rig(test_config());
    let mut server = None;
    let o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    o.session
        .start_turn(TurnId::new(), TurnInput::text("go"))
        .await
        .unwrap();
    let turn_start = server.expect("turn/start").await;
    // The steer is answered once it is sent, after the turn id.
    let session = Arc::clone(&o.session);
    let steering = tokio::spawn(async move { session.steer(TurnInput::text("also this")).await });
    server
        .reply(
            &turn_start,
            json!({"turn": {"id": "turn-1", "status": "inProgress"}}),
        )
        .await;
    let steer = server.expect("turn/steer").await;
    assert_eq!(steer["params"]["expectedTurnId"], "turn-1");
    assert_eq!(steer["params"]["input"][0]["text"], "also this");
    steering.await.unwrap().unwrap();
}

#[tokio::test]
async fn review4_a_steer_dropped_before_native_submit_carries_proof() {
    let mut rig = rig(test_config());
    let mut server = None;
    let opened = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    opened
        .session
        .start_turn(TurnId::new(), TurnInput::text("go"))
        .await
        .unwrap();
    let turn_start = server.expect("turn/start").await;
    let session = Arc::clone(&opened.session);
    let steering =
        tokio::spawn(async move { session.steer(TurnInput::text("do not dispatch")).await });
    opened.shared_waits_for_steers(1).await;
    server.send(json!({"id": turn_start["id"], "error": {"code": -32603, "message": "synthetic refusal"}})).await;
    let refused = steering.await.unwrap();
    assert!(
        matches!(refused, Err(HarnessError::NotDispatched(error)) if matches!(*error, HarnessError::Protocol(_)))
    );
}

fn with_command_mailbox(
    handle: &super::CodexSession,
    cmd_tx: mpsc::Sender<super::Cmd>,
) -> super::CodexSession {
    super::CodexSession {
        thread_id: handle.thread_id.clone(),
        os_pid: None,
        process_floor: handle.process_floor.clone(),
        native_extra: Value::Null,
        shared: Arc::clone(&handle.shared),
        cmd_tx,
        close_tx: handle.close_tx.clone(),
        conn: handle.conn.clone(),
        cfg: handle.cfg.clone(),
        enqueue: handle.enqueue.clone(),
        compact_release: handle.compact_release.clone(),
        history: Arc::clone(&handle.history),
        build_check: handle.build_check.clone(),
        #[cfg(unix)]
        install: Arc::clone(&handle.install),
    }
}

#[tokio::test]
async fn a_closed_route_cannot_claim_a_turn() {
    let mut rig = rig(test_config());
    let mut server = None;
    let opened = rig.open(&mut server, spec(), "th-1").await;
    let session = super::test_registry::handle_of(&opened.session);
    session.conn.drop_route("th-1");
    let input = TurnInput::text("hello");
    let send = session.start_turn_checked(TurnId::new(), input, None);
    let closed = matches!(send.await, Err(HarnessError::NotDispatched(error)) if matches!(*error, HarnessError::Closed));
    assert!(closed, "Closed route accepted");
    let state = session.shared.lock();
    assert!(state.turn.is_none() && state.pending_start_reply_count == 0);
}

#[tokio::test]
async fn gate230_closed_command_queue_proves_no_turn_submitted() {
    let mut rig = rig(test_config());
    let mut server = None;
    let opened = rig.open(&mut server, spec(), "th-1").await;
    let handle = super::test_registry::handle_of(&opened.session);
    let (cmd_tx, mailbox) = mpsc::channel(1);
    drop(mailbox);
    let detached = with_command_mailbox(&handle, cmd_tx);
    let error = detached
        .start_turn_checked(TurnId::new(), TurnInput::text("not sent"), None)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, HarnessError::NotDispatched(cause) if matches!(**cause, HarnessError::Closed)),
        "{error:?}"
    );
}

#[tokio::test]
async fn review5_a_steer_with_no_acknowledgement_before_adapter_exit_is_unsent() {
    let mut rig = rig(test_config());
    let mut server = None;
    let opened = rig.open(&mut server, spec(), "th-1").await;
    start_turn(&opened, server.as_mut().unwrap(), "go").await;
    let handle = super::test_registry::handle_of(&opened.session);
    let (cmd_tx, mut mailbox) = mpsc::channel(1);
    let detached = with_command_mailbox(&handle, cmd_tx);
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(detached.steer(TurnInput::text("not sent")), async {
            assert!(matches!(mailbox.recv().await, Some(super::Cmd::Steer(_))));
        })
    })
    .await
    .unwrap();
    assert!(
        matches!(&result, Err(HarnessError::NotDispatched(error)) if matches!(**error, HarnessError::Closed)),
        "{result:?}"
    );
}

/// A steer deferred until the Codex turn id is known is checked against its
/// authority epoch when it would go out: one that moved while the steer
/// waited sends nothing, and the steer is refused.
#[tokio::test]
async fn a_deferred_steer_whose_epoch_moved_meanwhile_is_not_sent() {
    use fleet_harness::AuthorityEpoch;
    use std::sync::atomic::{AtomicU64, Ordering};
    let mut rig = rig(test_config());
    let mut server = None;
    let o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    o.session
        .start_turn(TurnId::new(), TurnInput::text("go"))
        .await
        .unwrap();
    let turn_start = server.expect("turn/start").await;
    let counter = Arc::new(AtomicU64::new(0));
    let epoch = AuthorityEpoch::now(Arc::clone(&counter));
    let session = Arc::clone(&o.session);
    let steering = tokio::spawn(async move {
        session
            .steer_checked(TurnInput::text("stale steer"), Some(epoch))
            .await
    });
    // The steer passed the handle and waits in the actor for the turn id
    // (where the code before this fix sent it with no check at all).
    o.shared_waits_for_steers(1).await;
    counter.fetch_add(1, Ordering::SeqCst);
    server
        .reply(
            &turn_start,
            json!({"turn": {"id": "turn-1", "status": "inProgress"}}),
        )
        .await;
    let refused = steering.await.unwrap();
    assert!(
        matches!(refused, Err(HarnessError::AuthorityChanged)),
        "{refused:?}"
    );
    nothing_went_out_before_a_fence_steer(&o, server).await;
}

#[tokio::test]
async fn explicit_mcp_servers_survive_the_ambient_cleanup() {
    use fleet_harness::tools::{McpServerSpec, McpTransport};
    let mut rig = rig(CodexConfig {
        disable_ambient_mcp: true,
        ..test_config()
    });
    let (sink, _events) = channel(16);
    let driver = rig.driver.clone();
    let mut s = spec();
    s.env.push(("PATH".into(), None));
    s.mcp_servers = vec![McpServerSpec {
        name: "node_repl".into(),
        transport: McpTransport::Stdio {
            command: "node".into(),
            args: Vec::new(),
            env: Vec::new(),
        },
    }];
    let session_id = s.session.to_string();
    let open = tokio::spawn(async move { driver.open(s, sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    let read = server.expect("config/read").await;
    server
        .reply(
            &read,
            json!({"config": {"mcp_servers": {
                "node_repl": {"command": "ambient", "enabled": true},
                "other": {"command": "y", "enabled": true},
            }}}),
        )
        .await;
    let params = server.answer_thread_start("th-1").await;
    open.await.unwrap().unwrap();
    assert_eq!(
        params["config"],
        json!({
            "features.plugins": false,
            "features.apps": false,
            "features.multi_agent": false,
            "features.multi_agent_v2": false,
            "mcp_servers.node_repl": {"command": "node", "args": [], "enabled": true},
            "mcp_servers.other.enabled": false,
            "shell_environment_policy.set.FLEET_SESSION_ID": session_id,
        })
    );
}

// ---- plugin capability transition -------------------------------------------

const TRANSITION_SOURCE_ID: &str = "00000000-0000-4000-8000-000000000001";

/// A scripted `CODEX_HOME` holding the rollout of `thread`.
fn codex_home_with_rollout(thread: &str, lines: &[Value]) -> tempfile::TempDir {
    let home = tempfile::tempdir().unwrap();
    write_rollout(&home.path().join("sessions/2026/11/02"), thread, lines);
    home
}

fn write_rollout(dir: &std::path::Path, thread: &str, lines: &[Value]) {
    std::fs::create_dir_all(dir).unwrap();
    let mut text = String::new();
    for line in lines {
        text.push_str(&line.to_string());
        text.push('\n');
    }
    std::fs::write(
        dir.join(format!("rollout-2026-11-02T10-00-00-{thread}.jsonl")),
        text,
    )
    .unwrap();
}

fn record(kind: &str, payload: Value) -> Value {
    let mut record = json!({"timestamp": "2026-11-02T10:00:00Z", "type": kind});
    record["payload"] = payload;
    record
}

fn message(role: &str, text: &str) -> Value {
    json!({"type": "message", "role": role, "content": [{"type": "input_text", "text": text}]})
}

fn old_rollout() -> Vec<Value> {
    vec![
        record("session_meta", json!({"id": TRANSITION_SOURCE_ID})),
        record("response_item", message("developer", "base instructions")),
        record(
            "response_item",
            message("developer", "<skills_instructions>\n- old-skill"),
        ),
        record("turn_context", json!({"turn_id": "t1"})),
        record(
            "response_item",
            message("user", "remember the word pelican"),
        ),
        record(
            "response_item",
            json!({"type": "reasoning", "summary": [], "encrypted_content": "zz"}),
        ),
        record(
            "response_item",
            json!({"type": "message", "role": "assistant",
                   "content": [{"type": "output_text", "text": "ok"}]}),
        ),
    ]
}

fn transition_spec() -> SessionSpec {
    let mut s = spec();
    s.plugin_roots = vec!["/store/roots/abc123".into()];
    s.plugin_fingerprint = Some("fp-new".to_owned());
    s.resume = Some(NativeRef {
        id: Some(TRANSITION_SOURCE_ID.to_owned()),
        extra: json!({"plugins": "fp-old"}),
    });
    s
}

fn home_config(home: &std::path::Path) -> CodexConfig {
    CodexConfig {
        extra_env: vec![(
            "CODEX_HOME".to_owned(),
            Some(home.to_string_lossy().into_owned()),
        )],
        ..test_config()
    }
}

#[test]
fn ferric_failure_refuses_codex_transition_after_history_wait() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let home = codex_home_with_rollout(TRANSITION_SOURCE_ID, &old_rollout());
        let mut rig = rig(home_config(home.path()));
        let (release, hold) = std::sync::mpsc::channel();
        let mut spec = transition_spec();
        let ready = watch_ferric(&mut spec);
        let check = spec.check_open.take().unwrap();
        let connector = Arc::clone(&rig.connector);
        let hold = parking_lot::Mutex::new(Some(hold));
        spec.check_open = Some(Arc::new(move || {
            if connector.connection.lock().is_some()
                && let Some(hold) = hold.lock().take()
            {
                tokio::task::spawn_blocking(move || {
                    hold.recv_timeout(Duration::from_secs(5)).unwrap();
                });
            }
            check()
        }));
        let (sink, _events) = channel(16);
        let mut open = std::pin::pin!(rig.driver.open(spec, sink));
        let mut server = tokio::select! {
            server = rig.servers.recv() => server.unwrap(),
            result = &mut open => panic!("open completed before loading history: {result:?}"),
        };
        assert!(futures::poll!(&mut open).is_pending());
        ready.store(false, Ordering::Relaxed);
        release.send(()).unwrap();
        tokio::select! {
            result = &mut open => assert!(matches!(result, Err(HarnessError::Unavailable(_)))),
            start = server.recv() => panic!("unexpected thread request: {start}"),
        }
    });
}

fn transition_fork_spec() -> SessionSpec {
    let mut spec = transition_spec();
    spec.resume_mode = fleet_harness::ResumeMode::Fork { at: None };
    spec
}

#[tokio::test]
async fn fork_transition_records_the_child_before_injecting_history() {
    let home = codex_home_with_rollout(TRANSITION_SOURCE_ID, &old_rollout());
    let mut rig = rig(home_config(home.path()));
    let (mut sink, _events) = channel(16);
    let (recorded, mut record) = mpsc::channel(1);
    let allow = Arc::new(tokio::sync::Semaphore::new(0));
    let ack = Arc::clone(&allow);
    sink.set_fork_native_recorder(move |native| {
        let recorded = recorded.clone();
        let ack = Arc::clone(&ack);
        async move {
            recorded.send(native).await.unwrap();
            ack.acquire().await.unwrap().forget();
            Ok(())
        }
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        let driver = rig.driver.clone();
        let open = tokio::spawn(async move { driver.open(transition_fork_spec(), sink).await });
        let mut server = rig.servers.recv().await.unwrap();
        server.answer_thread_start("synthetic-child").await;
        let native = tokio::select! {
            child = record.recv() => child.unwrap(),
            frame = server.recv() => panic!("fork advanced without recording its child: {frame}"),
        };
        assert_eq!(native.id.as_deref(), Some("synthetic-child"));
        allow.add_permits(1);
        let inject = server.expect("thread/inject_items").await;
        assert_eq!(inject["params"]["threadId"], "synthetic-child");
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(5)).await;
        let archive = server.expect("thread/archive").await;
        assert_eq!(archive["params"]["threadId"], "synthetic-child");
        server.reply(&archive, json!({})).await;
        assert!(matches!(open.await.unwrap(), Err(HarnessError::Timeout(_))));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn fork_transition_archives_a_late_thread_start_reply() {
    let home = codex_home_with_rollout(TRANSITION_SOURCE_ID, &old_rollout());
    let mut rig = rig(home_config(home.path()));
    let (mut sink, _events) = channel(16);
    let (recorded, mut record) = mpsc::channel(1);
    let (discarded, mut discard) = mpsc::channel(1);
    sink.set_fork_discard_recorder(move |native| {
        let discarded = discarded.clone();
        async move {
            discarded.send(native).await.unwrap();
            Ok(())
        }
    });
    sink.set_fork_native_recorder(move |native| {
        let recorded = recorded.clone();
        async move {
            recorded.send(native).await.unwrap();
            Ok(())
        }
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        let driver = rig.driver.clone();
        let open = tokio::spawn(async move { driver.open(transition_fork_spec(), sink).await });
        let mut server = rig.servers.recv().await.unwrap();
        let start = server.expect("thread/start").await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(5)).await;
        assert!(matches!(open.await.unwrap(), Err(HarnessError::Timeout(_))));
        server
            .reply(&start, json!({"thread": {"id": "late-child"}}))
            .await;
        let archive = server.expect("thread/archive").await;
        assert_eq!(archive["params"]["threadId"], "late-child");
        assert_eq!(record.try_recv().unwrap().id.as_deref(), Some("late-child"));
        server.reply(&archive, json!({})).await;
        let unsubscribed = server.expect("thread/unsubscribe").await;
        assert_eq!(unsubscribed["params"]["threadId"], "late-child");
        assert_eq!(
            discard.try_recv().unwrap().id.as_deref(),
            Some("late-child")
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_changed_selection_starts_a_new_thread_and_replays_the_conversation() {
    let home = codex_home_with_rollout(TRANSITION_SOURCE_ID, &old_rollout());
    let mut rig = rig(home_config(home.path()));
    let (sink, mut events) = channel(64);
    let driver = rig.driver.clone();
    let open = tokio::spawn(async move { driver.open(transition_spec(), sink).await });
    let mut server = rig.servers.recv().await.unwrap();

    // 1. A fresh thread with the new roots and the plugins feature on.
    let start = server.expect("thread/start").await;
    let expected_root = std::path::absolute("/store/roots/abc123")
        .unwrap()
        .to_string_lossy()
        .into_owned();
    assert_eq!(
        start["params"]["selectedCapabilityRoots"],
        json!([{"id": "abc123", "location":
            {"type": "environment", "environmentId": "local", "path": expected_root}}])
    );
    assert_eq!(start["params"]["config"]["features.plugins"], true);
    server
        .reply(&start, json!({"thread": {"id": "th-new"}}))
        .await;

    // 2. The conversation, without the old context prefix or reasoning.
    let inject = server.expect("thread/inject_items").await;
    assert_eq!(inject["params"]["threadId"], "th-new");
    assert_eq!(
        inject["params"]["items"],
        json!([
            message("user", "remember the word pelican"),
            {"type": "message", "role": "assistant",
             "content": [{"type": "output_text", "text": "ok"}]},
        ])
    );
    server.reply(&inject, json!({})).await;

    // 3. The old thread is released.
    let unsubscribe = server.expect("thread/unsubscribe").await;
    assert_eq!(
        unsubscribe["params"],
        json!({"threadId": TRANSITION_SOURCE_ID})
    );
    server.reply(&unsubscribe, json!({})).await;

    let session = open.await.unwrap().unwrap();
    // The session's ref is the new thread and records the fingerprint, so
    // closing does not lose it.
    let native = session.native_ref();
    assert_eq!(native.id.as_deref(), Some("th-new"));
    assert_eq!(native.extra, json!({"plugins": "fp-new"}));
    // Notices come first (as for every open), then the resume handle.
    match next_kind(&mut events).await {
        EventKind::Notice { notice } => {
            assert_eq!(notice.code, "plugins_transition");
            assert!(
                notice.message.contains("2 history items"),
                "{}",
                notice.message
            );
        }
        other => panic!("expected the transition notice, got {other:?}"),
    }
    match next(&mut events).await {
        HarnessEvent::NativeRef(n) => {
            assert_eq!(n.id.as_deref(), Some("th-new"));
            assert_eq!(n.extra, json!({"plugins": "fp-new"}));
        }
        other => panic!("expected the native ref, got {other:?}"),
    }
}

#[tokio::test]
async fn a_conversation_that_never_ran_just_gets_a_fresh_thread() {
    let home = codex_home_with_rollout(
        TRANSITION_SOURCE_ID,
        &[
            record("session_meta", json!({"id": TRANSITION_SOURCE_ID})),
            record("response_item", message("developer", "prefix only")),
        ],
    );
    let mut rig = rig(home_config(home.path()));
    let (sink, _events) = channel(16);
    let driver = rig.driver.clone();
    let open = tokio::spawn(async move { driver.open(transition_spec(), sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    server.answer_thread_start("th-new").await;
    // No inject_items: the next frame is the release of the old thread.
    let next = server.recv().await;
    assert_eq!(next["method"], "thread/unsubscribe");
    server.reply(&next, json!({})).await;
    let session = open.await.unwrap().unwrap();
    assert_eq!(session.native_ref().id.as_deref(), Some("th-new"));
}

#[tokio::test]
async fn a_failed_replay_drops_the_new_thread_and_leaves_the_old_one_alone() {
    let home = codex_home_with_rollout(TRANSITION_SOURCE_ID, &old_rollout());
    let mut rig = rig(home_config(home.path()));
    let (sink, _events) = channel(16);
    let driver = rig.driver.clone();
    let open = tokio::spawn(async move { driver.open(transition_spec(), sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    server.answer_thread_start("th-new").await;
    let inject = server.expect("thread/inject_items").await;
    server
        .send(json!({"id": inject["id"], "error": {"code": -32603, "message": "boom"}}))
        .await;
    // The provisional thread is archived; nothing touches the old one.
    let archive = server.expect("thread/archive").await;
    assert_eq!(archive["params"], json!({"threadId": "th-new"}));
    server.reply(&archive, json!({})).await;
    let err = open.await.unwrap().unwrap_err();
    assert!(
        matches!(err, HarnessError::Protocol(ref m) if m.contains("boom")),
        "{err}"
    );
    assert_eq!(rig.driver.pool().stats().leased, 0);
}

#[tokio::test]
async fn a_missing_history_file_is_an_error_before_anything_is_started() {
    let home = tempfile::tempdir().unwrap();
    assert_history_refusal(home.path(), 4, "history file was not found").await;
    write_rollout(&home.path().join("sessions"), TRANSITION_SOURCE_ID, &[]);
    assert_history_refusal(home.path(), 0, "search limit of 0 entries in the sessions").await;
    assert_history_refusal(home.path(), 4, "first record does not identify this thread").await;
}

async fn assert_history_refusal(home: &std::path::Path, budget: usize, expected: &str) {
    let mut cfg = home_config(home);
    cfg.extra_env
        .push(("PATH".into(), Some("/fixture/bin".into())));
    let mut rig = rig(cfg);
    rig.driver.rollout_entry_budget = budget;
    let (sink, _events) = channel(16);
    let driver = rig.driver.clone();
    let mut open = tokio::spawn(async move { driver.open(transition_spec(), sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    // History validation precedes both config reads and thread requests.
    let outcome = tokio::select! {
        biased;
        request = server.recv() => panic!("request before history validation: {}", request["method"]),
        result = &mut open => result.unwrap(),
        () = tokio::time::sleep(Duration::from_secs(5)) => panic!("open must fail promptly"),
    };
    let message = match outcome {
        Err(HarnessError::HistoryUnavailable(m)) => m,
        other => panic!("expected unavailable history, got {other:?}"),
    };
    assert!(message.contains(expected), "{message}");
}

#[tokio::test]
async fn an_unchanged_selection_resumes_in_place_and_keeps_its_marker() {
    let mut rig = rig(test_config());
    let (sink, mut events) = channel(16);
    let driver = rig.driver.clone();
    let mut s = transition_spec();
    s.plugin_fingerprint = Some("fp-old".to_owned());
    let open = tokio::spawn(async move { driver.open(s, sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    let read = server.expect("config/read").await;
    server.reply(&read, json!({"config": {}})).await;
    let resume = server.expect("thread/resume").await;
    assert_eq!(resume["params"]["threadId"], TRANSITION_SOURCE_ID);
    assert_eq!(resume["params"]["config"]["features.plugins"], true);
    assert!(resume["params"].get("selectedCapabilityRoots").is_none());
    server
        .reply(&resume, json!({"thread": {"id": TRANSITION_SOURCE_ID}}))
        .await;
    let session = open.await.unwrap().unwrap();
    assert_eq!(session.native_ref().extra, json!({"plugins": "fp-old"}));
    assert!(matches!(
        next(&mut events).await,
        HarnessEvent::NativeRef(n) if n.extra == json!({"plugins": "fp-old"})
    ));
}

// ---- skills as `$` commands ---------------------------------------------

fn skill(name: &str, description: &str, enabled: bool) -> Value {
    json!({"name": name, "description": description, "enabled": enabled,
           "path": format!("/skills/{name}/SKILL.md"), "scope": "user"})
}

fn skills_answer(skills: &[Value]) -> Value {
    json!({"data": [{"cwd": "/work/tree", "errors": [], "skills": skills}]})
}

/// Reads events until a command report arrives.
async fn next_report(events: &mut EventStream) -> fleet_core::commands::CommandReport {
    loop {
        if let HarnessEvent::Commands(report) = next_any(events).await {
            return report;
        }
    }
}

fn names(report: &fleet_core::commands::CommandReport) -> Vec<&str> {
    report.commands.iter().map(|c| c.name.as_str()).collect()
}

/// An open session whose server hands `skills/list` to the test.
async fn open_with_manual_skills(
    rig: &mut Rig,
    thread: &str,
) -> (Arc<dyn HarnessSession>, EventStream, Server) {
    let (sink, mut events) = channel(256);
    let driver = rig.driver.clone();
    let open = tokio::spawn(async move { driver.open(spec(), sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    server.manual_skills();
    server.answer_thread_start(thread).await;
    let session = open.await.unwrap().unwrap();
    assert!(matches!(
        next_any(&mut events).await,
        HarnessEvent::NativeRef(_)
    ));
    (session, events, server)
}

#[tokio::test]
async fn a_thread_reports_its_skills_as_dollar_commands_without_delaying_the_open() {
    let mut rig = rig(test_config());
    // `open_with_manual_skills` returns before the test answers `skills/list`:
    // the open did not wait for it.
    let (session, mut events, mut server) = open_with_manual_skills(&mut rig, "th-1").await;
    assert_eq!(session.native_ref().id.as_deref(), Some("th-1"));
    let ask = server.expect("skills/list").await;
    assert_eq!(
        ask["params"],
        json!({"cwds": ["/work/tree"], "forceReload": false})
    );
    server
        .reply(
            &ask,
            skills_answer(&[
                skill("review", "Review the diff", true),
                skill("hidden", "turned off", false),
                skill("review", "a second one", true),
                skill("deploy", "Ship it", true),
            ]),
        )
        .await;
    let report = next_report(&mut events).await;
    assert_eq!(report.syntax, fleet_core::commands::CommandSyntax::Dollar);
    assert_eq!(names(&report), ["deploy", "review"]);
    assert_eq!(report.commands[1].description, "Review the diff");
    assert!(
        report
            .commands
            .iter()
            .all(|c| c.kind == fleet_core::commands::CommandKind::Skill)
    );
    assert_eq!(
        rig.driver.command_syntax(None),
        fleet_core::commands::CommandSyntax::Dollar
    );
}

#[tokio::test]
async fn a_thread_that_does_not_load_plugins_does_not_offer_the_ambient_plugin_skills() {
    // The fleet default turns `features.plugins` off for a thread without a
    // plugin selection; `skills/list` still lists the user's plugin skills
    // (they carry a `pluginId`), which that thread cannot use.
    let answer = skills_answer(&[
        skill("review", "Review", true),
        json!({"name": "omc:plan", "description": "from a plugin", "enabled": true,
               "path": "/p/SKILL.md", "scope": "user", "pluginId": "omc@market"}),
    ]);
    for (fingerprint, roots, expected) in [
        (None, false, vec!["review"]),
        (Some("mcp-only"), false, vec!["review"]),
        (Some("fp-1"), true, vec!["omc:plan", "review"]),
    ] {
        let mut rig = rig(CodexConfig {
            disable_ambient_mcp: true,
            ..test_config()
        });
        let mut s = spec();
        s.plugin_fingerprint = fingerprint.map(str::to_owned);
        if roots {
            s.plugin_roots.push("/fleet/plugin".into());
        }
        let (sink, mut events) = channel(256);
        let driver = rig.driver.clone();
        let open = tokio::spawn(async move { driver.open(s, sink).await });
        let mut server = rig.servers.recv().await.unwrap();
        server.manual_skills();
        let read = server.expect("config/read").await;
        server
            .reply(&read, json!({"config": {"mcp_servers": {}}}))
            .await;
        let started = server.answer_thread_start("th-1").await;
        assert_eq!(started["config"]["features.plugins"], json!(roots));
        let _session = open.await.unwrap().unwrap();
        let ask = server.expect("skills/list").await;
        server.reply(&ask, answer.clone()).await;
        assert_eq!(names(&next_report(&mut events).await), expected);
    }
}

#[tokio::test]
async fn skills_changed_rereads_with_a_reload_and_announces_only_a_changed_list() {
    let mut rig = rig(CodexConfig {
        skills_jitter: Duration::from_millis(20),
        ..test_config()
    });
    let (_session, mut events, mut server) = open_with_manual_skills(&mut rig, "th-1").await;
    let first = server.expect("skills/list").await;
    let one = [skill("review", "Review the diff", true)];
    server.reply(&first, skills_answer(&one)).await;
    assert_eq!(names(&next_report(&mut events).await), ["review"]);

    // A change that leaves the list as it was: re-read (with a reload), not
    // announced again.
    server.send(json!({"method": "skills/changed"})).await;
    let again = server.expect("skills/list").await;
    assert_eq!(
        again["params"],
        json!({"cwds": ["/work/tree"], "forceReload": true})
    );
    server.reply(&again, skills_answer(&one)).await;
    let quiet = tokio::time::timeout(Duration::from_millis(300), next_report(&mut events)).await;
    assert!(quiet.is_err(), "an unchanged list is not announced again");

    // A change that adds a skill is announced.
    server.send(json!({"method": "skills/changed"})).await;
    let third = server.expect("skills/list").await;
    // Each change forces a rescan again (the previous one was for the
    // previous change).
    assert_eq!(third["params"]["forceReload"], true);
    server
        .reply(
            &third,
            skills_answer(&[one[0].clone(), skill("fmt", "Format", true)]),
        )
        .await;
    assert_eq!(names(&next_report(&mut events).await), ["fmt", "review"]);
}

#[tokio::test]
async fn a_failing_skills_list_never_fails_the_session_and_a_later_change_recovers() {
    let mut rig = rig(CodexConfig {
        skills_jitter: Duration::from_millis(20),
        ..test_config()
    });
    let (session, mut events, mut server) = open_with_manual_skills(&mut rig, "th-1").await;
    let ask = server.expect("skills/list").await;
    server
        .send(json!({"id": ask["id"], "error": {"code": -32601, "message": "unknown method"}}))
        .await;

    // The session works: a whole turn runs, with no report and no notice.
    let turn = TurnId::new();
    session
        .start_turn(turn, TurnInput::text("hi"))
        .await
        .unwrap();
    let req = server.expect("turn/start").await;
    server
        .reply(
            &req,
            json!({"turn": {"id": "turn-1", "status": "inProgress", "items": []}}),
        )
        .await;
    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;
    let mut seen = Vec::new();
    loop {
        let event = next_any(&mut events).await;
        let done = matches!(event, HarnessEvent::Event(EventKind::TurnEnded { .. }));
        seen.push(event);
        if done {
            break;
        }
    }
    assert!(
        !seen.iter().any(|e| matches!(
            e,
            HarnessEvent::Commands(_) | HarnessEvent::Event(EventKind::Notice { .. })
        )),
        "{seen:?}"
    );

    // A later change asks again, and now it works.
    server.send(json!({"method": "skills/changed"})).await;
    let retry = server.expect("skills/list").await;
    server
        .reply(&retry, skills_answer(&[skill("review", "Review", true)]))
        .await;
    assert_eq!(names(&next_report(&mut events).await), ["review"]);
}

#[tokio::test]
async fn a_change_while_a_read_is_in_flight_costs_exactly_one_more_read() {
    let mut rig = rig(CodexConfig {
        skills_jitter: Duration::from_millis(30),
        ..test_config()
    });
    let (_session, mut events, mut server) = open_with_manual_skills(&mut rig, "th-1").await;
    let first = server.expect("skills/list").await;
    // Three changes arrive while the first read is unanswered.
    for _ in 0..3 {
        server.send(json!({"method": "skills/changed"})).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    server
        .reply(&first, skills_answer(&[skill("a", "A", true)]))
        .await;
    assert_eq!(names(&next_report(&mut events).await), ["a"]);
    // One more read follows, with a reload; answering it ends the matter.
    let second = server.expect("skills/list").await;
    assert_eq!(second["params"]["forceReload"], true);
    server
        .reply(
            &second,
            skills_answer(&[skill("a", "A", true), skill("b", "B", true)]),
        )
        .await;
    assert_eq!(names(&next_report(&mut events).await), ["a", "b"]);
    let extra = tokio::time::timeout(Duration::from_millis(400), server.recv()).await;
    assert!(extra.is_err(), "no third read: {extra:?}");
}

#[tokio::test(start_paused = true)]
async fn one_notification_makes_each_of_many_threads_read_once_spread_over_the_jitter() {
    const THREADS: usize = 24;
    let mut rig = rig(CodexConfig {
        skills_jitter: Duration::from_millis(100),
        ..test_config()
    });
    // While the opens run, the fake server answers `skills/list` silently.
    let mut server = None;
    let mut opened = Vec::new();
    for n in 0..THREADS {
        opened.push(rig.open(&mut server, spec(), &format!("th-{n}")).await);
    }
    let server = server.as_mut().unwrap();
    // The last session's initial read is still in the pipe: `recv` answers it.
    let quiet = tokio::time::timeout(Duration::from_millis(100), server.recv()).await;
    assert!(quiet.is_err(), "the initial reads were all answered");
    server.manual_skills();
    // Five notifications in one write: the reader sees them back to back.
    let burst = "{\"method\":\"skills/changed\"}\n".repeat(5);
    server.send_raw(burst.as_bytes()).await;

    let started = tokio::time::Instant::now();
    let mut ids = std::collections::BTreeSet::new();
    let mut arrivals = Vec::new();
    let mut forced = 0;
    while ids.len() < THREADS {
        let req = server.expect("skills/list").await;
        arrivals.push(started.elapsed());
        forced += usize::from(req["params"]["forceReload"] == true);
        assert!(ids.insert(req["id"].as_i64().unwrap()));
        server.reply(&req, skills_answer(&[])).await;
    }
    // The server's cache is per process: the first thread to ask forces the
    // rescan, the others read what it refreshed.
    assert_eq!(forced, 1, "one forced reload per change, not per thread");
    // One read per thread, not one per notification ...
    let extra = tokio::time::timeout(Duration::from_secs(5), server.recv()).await;
    assert!(extra.is_err(), "more reads than threads: {extra:?}");
    // ... spread over the jitter window instead of fired together.
    let first = arrivals[0];
    let last = *arrivals.last().unwrap();
    assert!(
        last.saturating_sub(first) >= Duration::from_millis(50),
        "reads arrived together: {arrivals:?}"
    );
    assert!(last <= Duration::from_millis(100) + Duration::from_millis(5));
}

#[test]
fn a_turn_start_failure_is_retryable_only_when_codex_may_have_taken_the_turn() {
    use crate::protocol::envelope::RpcError;
    assert!(super::turn_may_have_started(&CodexError::Timeout {
        method: "turn/start"
    }));
    assert!(super::turn_may_have_started(&CodexError::Protocol(
        "`turn/start` result: missing field `turn`".into()
    )));
    // Never sent: Codex cannot have started anything.
    assert!(!super::turn_may_have_started(&CodexError::Protocol(
        "serializing `turn/start`: key must be a string".into()
    )));
    assert!(!super::turn_may_have_started(&CodexError::Protocol(
        "inbox channel is gone".into()
    )));
    assert!(!super::turn_may_have_started(&CodexError::Rpc {
        method: "turn/start",
        error: RpcError {
            code: -32600,
            message: "refused".into(),
            data: None,
        },
    }));
}

#[tokio::test]
async fn speed_is_explicit_on_each_turn_and_changes_only_for_the_next_turn() {
    use fleet_core::SessionSpeed::{Fast, Normal, Ultrafast};
    let mut rig = rig(test_config());
    let mut server = None;
    let mut s = spec();
    s.speed = Fast;
    let mut o = rig.open(&mut server, s, "th-speed").await;
    let server = server.as_mut().unwrap();
    for (native, speed, expected, next) in [
        ("turn-1", Fast, "priority", Ultrafast),
        ("turn-2", Ultrafast, "ultrafast", Normal),
        ("turn-3", Normal, "default", Normal),
    ] {
        let (_, req) = start_turn_with_native_id(&o, server, "go", native).await;
        assert_eq!(req["params"]["serviceTier"], expected, "{speed:?}");
        // A choice during the running turn sends no live reconfiguration;
        // the next reserved turn takes the new tier.
        o.session.set_speed(next).await.unwrap();
        server
            .send(turn_notice_for(
                "turn/completed",
                "th-speed",
                native,
                "completed",
            ))
            .await;
        until_turn_end(&mut o.events).await;
    }
}

#[tokio::test]
async fn account_model_catalog_exposes_ultrafast_only_when_advertised() {
    use fleet_core::SessionSpeed::Ultrafast;
    let mut rig = rig(test_config());
    let changed = Arc::new(tokio::sync::Notify::new());
    let signal = Arc::clone(&changed);
    rig.driver
        .on_list_changed(Arc::new(move || signal.notify_one()));
    let driver = rig.driver.clone();
    let catalog = tokio::spawn(async move { driver.models(None).await });
    let mut server = rig.servers.recv().await.unwrap();
    let req = server.recv().await;
    assert_eq!(req["method"], "model/list");
    server
        .reply(
            &req,
            json!({"data": [
                {"model":"allowed", "serviceTiers":[{"id":"ultrafast"}]},
                {"model":"legacy", "additionalSpeedTiers":["ultrafast"]},
                {"model":"missing"},
                {"model":"empty", "serviceTiers":[], "additionalSpeedTiers":["ultrafast"]},
                {"model":"malformed", "serviceTiers":{}, "additionalSpeedTiers":["ultrafast"]},
                {"model":"null", "serviceTiers":null, "additionalSpeedTiers":["ultrafast"]}
            ]}),
        )
        .await;
    let models = catalog.await.unwrap();
    assert_eq!(models.len(), 6);
    for model in &models {
        assert_eq!(
            model.speed_levels.contains(&Ultrafast),
            matches!(model.id.as_str(), "allowed" | "legacy"),
            "{}",
            model.id
        );
    }
    // Account notifications invalidate the cache before another caller can
    // use an entitlement belonging to the previous sign-in.
    changed.notified().await; // First catalog was published.
    server
        .send(json!({"method":"account/updated", "params":{}}))
        .await;
    changed.notified().await; // Old-account facts were invalidated.
    let driver = rig.driver.clone();
    let next = tokio::spawn(async move { driver.models(None).await });
    let req = server.recv().await;
    assert_eq!(req["method"], "model/list");
    server
        .reply(
            &req,
            json!({"data":[{"model":"allowed", "serviceTiers":[]}]}),
        )
        .await;
    assert!(!next.await.unwrap()[0].speed_levels.contains(&Ultrafast));
}

#[tokio::test(start_paused = true)]
async fn shared_stop_waits_for_proof_but_reserves_time_to_reap() {
    for delay_ms in [20_000, 29_999, 30_000, 10_000] {
        let mut rig = rig_with(CodexConfig::default(), 8, 1);
        let mut server = None;
        let mut target = rig.open(&mut server, spec(), "th-1").await;
        let mut peer = rig.open(&mut server, spec(), "th-2").await;
        let server = server.as_mut().unwrap();
        let (local, _) = start_turn(&target, server, "work").await;
        let (turn, _) = start_turn(&peer, server, "other").await;
        let handle = super::test_registry::handle_of(&target.session);
        let start = tokio::time::Instant::now();
        target.session.close(CloseMode::Stop).await.unwrap();
        server.expect("turn/interrupt").await;
        let archive = server.expect("thread/archive").await;
        if delay_ms == 30_000 {
            handle.conn.closed().await;
            assert_eq!(start.elapsed().as_secs(), 30);
            while next(&mut target.events).await != (HarnessEvent::Exited { error: None }) {}
            assert!(start.elapsed() < Duration::from_secs(40));
            continue;
        }
        let limit = start + Duration::from_millis(delay_ms);
        let closed = tokio::time::timeout_at(limit, handle.conn.closed()).await;
        assert!(closed.is_err(), "retired during peer turn");
        let end = |id, status| turn_notice("turn/completed", id, status);
        if delay_ms == 10_000 {
            let held = handle.conn.reserve().await.unwrap();
            let approval = json!({"id": 7, "method": "item/commandExecution/requestApproval",
                "params": {"threadId": "th-1", "turnId": "turn-1", "itemId": "ask"}});
            server.send(approval).await;
            server.send(end("th-1", "interrupted")).await;
            let events = &mut target.events;
            while !matches!(next_any(events).await, HarnessEvent::LocalTurnEnd { .. }) {}
            assert_eq!(next(events).await, HarnessEvent::HistoryTurnClosed(local));
            let followup = turn_notice_for("turn/started", "th-1", "second", "inProgress");
            server.send(followup).await;
            while handle.shared.lock().turn.is_none() {
                next(events).await;
            }
            drop(held);
            while next(events).await != (HarnessEvent::Exited { error: None }) {}
            assert!(matches!(&*handle.process_floor.stop.borrow(), Some(Ok(()))));
            let line = crate::connection::LAST_NOWAIT.take();
            let request: Value = serde_json::from_slice(&line).unwrap();
            assert_eq!(request["method"], "turn/interrupt");
            assert_eq!(request["params"]["turnId"], "second");
            continue;
        }
        if delay_ms == 20_000 {
            let events = &mut target.events;
            let lines = 0..=super::TEARDOWN_EVENTS;
            for index in lines.clone() {
                server.send(thread_notice("item/completed", "th-1", json!({
                    "turnId": "turn-1", "item": {"type": "agentMessage", "id": format!("line-{index}"), "text": "late"}
                }))).await;
            }
            fence_teardown(server, "lines").await;
            assert_eq!(turn_end_of(events, local).await, TurnOutcome::Interrupted);
            for index in lines {
                let id = format!("line-{index}");
                let line = next_kind(events).await;
                assert!(matches!(line, EventKind::ItemUpserted { item }
                    if item.turn == Some(local) && item.native_id.as_deref() == Some(id.as_str())));
            }
            server.reply(&archive, json!({})).await;
        } else {
            server.send(end("th-1", "interrupted")).await;
            tokio::time::advance(Duration::from_millis(1)).await;
        }
        while next(&mut target.events).await != (HarnessEvent::UnconfirmedExit { error: None }) {}
        server.send(end("th-2", "completed")).await;
        let outcome = turn_end_of(&mut peer.events, turn).await;
        assert_eq!(outcome, TurnOutcome::Completed);
    }
    let mut rig = rig(test_config());
    let (mut resumed, server, _) = open_resumed(&mut rig, Value::Null, None).await;
    let mut server = Some(server);
    let _peer = rig.open(&mut server, spec(), "th-2").await;
    let server = server.as_mut().unwrap();
    let handle = super::test_registry::handle_of(&resumed.session);
    resumed.session.close(CloseMode::Stop).await.unwrap();
    server.expect("thread/archive").await;
    let followup = turn_notice("turn/started", "th-old", "inProgress");
    server.send(followup).await;
    let exit = HarnessEvent::Exited { error: None };
    while resumed.events.recv().await.unwrap() != exit {}
    assert!(matches!(&*handle.process_floor.stop.borrow(), Some(Ok(()))));
}

#[tokio::test]
async fn a_turn_end_queued_with_a_failed_archive_still_counts() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let _sibling = rig.open(&mut server, spec(), "th-2").await;
    let server = server.as_mut().unwrap();
    start_turn(&o, server, "work").await;
    server
        .send(turn_notice("turn/started", "th-1", "inProgress"))
        .await;
    let session = Arc::clone(&o.session);
    let close = tokio::spawn(async move { session.close(CloseMode::Stop).await });
    // Codex takes the interrupt but has not ended the turn yet.
    let interrupt = server.expect("turn/interrupt").await;
    server.reply(&interrupt, json!({})).await;
    let archive = server.expect("thread/archive").await;
    // The turn's end and the archive's failure arrive together, so both are
    // ready when teardown looks: the end must still count, and a proved
    // turn end with a failed archive quarantines instead of retiring.
    server
        .send(turn_notice("turn/completed", "th-1", "interrupted"))
        .await;
    server
        .send(json!({"id": archive["id"], "error": {"code": -32603, "message": "archive failed"}}))
        .await;
    close.await.unwrap().unwrap();
    loop {
        match next(&mut o.events).await {
            HarnessEvent::UnconfirmedExit { error } => {
                assert_eq!(error, None);
                break;
            }
            HarnessEvent::Event(EventKind::Notice { notice }) => {
                assert_ne!(notice.code, "codex_process_retired", "{notice:?}");
            }
            _ => {}
        }
    }
    assert_eq!(rig.driver.pool().stats().leased, 1);
}

#[tokio::test(start_paused = true)]
async fn start_pickup_keeps_a_registration_after_an_early_echo() {
    let mut rig = rig(test_config());
    let (observe, observed) = tokio::sync::oneshot::channel();
    *rig.connector.observe_connection.lock() = Some(observe);
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "th-1").await;
    let connection = observed.await.unwrap();
    let server = server.as_mut().unwrap();
    let release = super::test_registry::hold_start_pickup(&opened.session);
    let turn = TurnId::new();
    let session = Arc::clone(&opened.session);
    let start_turn =
        tokio::spawn(async move { session.start_turn(turn, TurnInput::text("work")).await });
    let start = server.expect("turn/start").await;
    let request = start["id"].as_i64().unwrap();
    assert!(connection.request_pending(request));
    server.send(thread_notice("item/started", "th-1", json!({
        "turnId": "native-early", "item": {"id": "echo", "type": "userMessage", "clientId": turn.to_string(), "content": []}
    }))).await;
    assert!(
        matches!(next_kind(&mut opened.events).await, EventKind::TurnStarted { turn: started, .. } if started == turn)
    );
    release.send(()).unwrap();
    start_turn.await.unwrap().unwrap();
    server.send(compaction_fence("th-1")).await;
    loop {
        if is_compaction_observation(next_kind(&mut opened.events).await) {
            break;
        }
    }
    assert!(connection.request_pending(request));
}

#[tokio::test(start_paused = true)]
async fn an_ended_prompt_cannot_transfer_its_controls_to_a_system_turn() {
    let mut rig = rig(CodexConfig {
        interrupt_grace: Duration::from_secs(10),
        ..test_config()
    });
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let turn = TurnId::new();
    opened
        .session
        .start_turn(turn, TurnInput::text("work"))
        .await
        .unwrap();
    let start = server.expect("turn/start").await;
    let session = Arc::clone(&opened.session);
    let steer = tokio::spawn(async move { session.steer(TurnInput::text("steer")).await });
    opened.shared_waits_for_steers(1).await;
    opened.session.interrupt().await.unwrap();
    server
        .send(turn_notice_for(
            "turn/started",
            "th-1",
            "system",
            "inProgress",
        ))
        .await;
    server.send(compaction_fence("th-1")).await;
    assert!(is_compaction_observation(
        next_kind(&mut opened.events).await
    ));
    server
        .send(json!({"id": start["id"], "error": {"code": -32600, "message": "refused"}}))
        .await;
    assert!(
        matches!(until_turn_end(&mut opened.events).await.last(), Some(EventKind::TurnEnded {
        turn: ended, outcome: TurnOutcome::Interrupted, ..
    }) if *ended == turn)
    );
    let system = loop {
        if let EventKind::TurnStarted {
            turn,
            provenance: fleet_core::event::Provenance::System,
        } = next_kind(&mut opened.events).await
        {
            break turn;
        }
    };
    assert!(steer.await.unwrap().is_err());
    let shared = super::test_registry::shared_of(&opened.session);
    let retained_control = shared.lock().interrupt_control_pending;
    tokio::time::advance(Duration::from_secs(11)).await;
    server
        .send(turn_notice_for(
            "turn/completed",
            "th-1",
            "system",
            "completed",
        ))
        .await;
    let system_events = until_turn_end(&mut opened.events).await;
    assert!(matches!(system_events.last(), Some(EventKind::TurnEnded {
        turn: ended, outcome: TurnOutcome::Completed, ..
    }) if *ended == system));
    assert!(
        system_events.iter().any(|event| matches!(
            event, EventKind::Notice { notice } if notice.code == "steer_dropped"
        )),
        "the old steer was not retired with its owner"
    );
    opened
        .session
        .start_turn(TurnId::new(), TurnInput::text("follow-up"))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), server.expect("turn/start"))
        .await
        .expect("the next start is the first request after the system turn");
    assert!(
        !retained_control,
        "the old interrupt control was not retired"
    );
}

#[tokio::test(start_paused = true)]
async fn unanswered_turn_start_expires_after_the_local_end() {
    let mut rig = rig(CodexConfig {
        request_timeout: Duration::from_secs(1),
        ..test_config()
    });
    let (observe, observed) = tokio::sync::oneshot::channel();
    *rig.connector.observe_connection.lock() = Some(observe);
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "th-1").await;
    let connection = observed.await.unwrap();
    let server = server.as_mut().unwrap();
    let turn = TurnId::new();
    opened
        .session
        .start_turn(turn, TurnInput::text("work"))
        .await
        .unwrap();
    let start = server.expect("turn/start").await;
    let request = start["id"].as_i64().unwrap();
    assert!(matches!(until_turn_end(&mut opened.events).await.last(),
        Some(EventKind::TurnEnded { turn: ended, outcome: TurnOutcome::Failed { .. }, .. }) if *ended == turn));
    assert!(connection.request_pending(request));

    tokio::time::advance(super::TEARDOWN_STEP + Duration::from_millis(1)).await;
    for _ in 0..16 {
        if !connection.request_pending(request) {
            return;
        }
        tokio::task::yield_now().await;
    }
    assert!(!connection.request_pending(request));
}

#[tokio::test(start_paused = true)]
async fn an_echoed_end_closes_history_without_its_start_reply() {
    let mut rig = rig(CodexConfig {
        request_timeout: Duration::from_secs(1),
        ..test_config()
    });
    let (observe, observed) = tokio::sync::oneshot::channel();
    *rig.connector.observe_connection.lock() = Some(observe);
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "th-1").await;
    let connection = observed.await.unwrap();
    let server = server.as_mut().unwrap();

    for (index, deadline_first) in [false, true].into_iter().enumerate() {
        let turn = TurnId::new();
        let native = format!("native-{index}");
        opened
            .session
            .start_turn(turn, TurnInput::text("work"))
            .await
            .unwrap();
        let start = server.expect("turn/start").await;
        let request = start["id"].as_i64().unwrap();
        assert!(connection.request_pending(request));
        if deadline_first {
            assert!(matches!(until_turn_end(&mut opened.events).await.last(),
                Some(EventKind::TurnEnded { turn: ended, outcome: TurnOutcome::Failed { .. }, .. }) if *ended == turn));
            assert!(connection.request_pending(request));
        }
        server
            .send(turn_notice_for(
                "turn/completed",
                "th-1",
                &native,
                "completed",
            ))
            .await;
        server.send(thread_notice("item/started", "th-1", json!({
            "turnId": native, "item": {"id": "echo", "type": "userMessage", "clientId": turn.to_string(), "content": []}
        }))).await;
        if deadline_first {
            assert_eq!(
                next(&mut opened.events).await,
                HarnessEvent::HistoryTurnClosed(turn)
            );
        } else {
            assert!(matches!(until_turn_end(&mut opened.events).await.last(),
                Some(EventKind::TurnEnded { turn: ended, outcome: TurnOutcome::Completed, .. }) if *ended == turn));
        }
        assert!(opened.session.history_turn_closed(turn));
        let follow_up = format!("follow-up-{index}");
        server
            .send(turn_notice_for(
                "turn/started",
                "th-1",
                &follow_up,
                "inProgress",
            ))
            .await;
        assert!(matches!(
            next_kind(&mut opened.events).await,
            EventKind::TurnStarted {
                provenance: fleet_core::event::Provenance::System,
                ..
            }
        ));
        assert!(connection.request_pending(request));
        server
            .reply(
                &start,
                json!({"turn":{"id":native,"status":"inProgress","items":[]}}),
            )
            .await;
        server
            .send(turn_notice_for(
                "turn/completed",
                "th-1",
                &follow_up,
                "completed",
            ))
            .await;
        until_turn_end(&mut opened.events).await;
        assert!(!connection.request_pending(request));
    }
}

#[tokio::test(start_paused = true)]
async fn archive_drain_accepts_a_predecessor_start_reply() {
    archive_drain_resolves_predecessor(false, false).await;
    archive_drain_resolves_predecessor(false, true).await;
}

#[tokio::test(start_paused = true)]
async fn archive_drain_accepts_a_predecessor_item_echo() {
    archive_drain_resolves_predecessor(true, false).await;
    archive_drain_resolves_predecessor(true, true).await;
}

async fn archive_drain_resolves_predecessor(echo: bool, running: bool) {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "th-1").await;
    let _sibling = rig.open(&mut server, spec(), "th-2").await;
    let server = server.as_mut().unwrap();
    let turn = TurnId::new();
    opened
        .session
        .start_turn(turn, TurnInput::text("work"))
        .await
        .unwrap();
    let start = server.expect("turn/start").await;
    opened.session.interrupt().await.unwrap();
    assert!(matches!(until_turn_end(&mut opened.events).await.last(),
        Some(EventKind::TurnEnded { turn: ended, outcome: TurnOutcome::Interrupted, .. }) if *ended == turn));

    opened.session.close(CloseMode::Park).await.unwrap();
    let archive = server.expect("thread/archive").await;
    let end = turn_notice("turn/completed", "th-1", "interrupted");
    if running {
        let bare = turn_notice("turn/started", "th-1", "inProgress");
        server.send(bare).await;
        fence_teardown(server, "unbound").await;
    } else {
        server.send(end.clone()).await;
    }
    if echo {
        server.send(thread_notice("item/started", "th-1", json!({
            "turnId": "turn-1", "item": {"id": "echo", "type": "userMessage", "clientId": turn.to_string(), "content": []}
        }))).await;
    } else {
        server
            .reply(
                &start,
                json!({"turn": {"id": "turn-1", "status": "inProgress"}}),
            )
            .await;
    }
    if running {
        let interrupt = server.expect("turn/interrupt").await;
        assert_eq!(interrupt["params"]["turnId"], "turn-1");
        if echo {
            let reply = json!({"turn":{"id":"turn-1","status":"inProgress"}});
            server.reply(&start, reply).await;
        }
        fence_teardown(server, "bound").await;
        server.send(end).await;
    } else {
        fence_teardown(server, "completed").await;
    }
    server
        .send(json!({"id": archive["id"], "error": {"code": -32603, "message": "archive failed"}}))
        .await;
    assert_eq!(
        next(&mut opened.events).await,
        HarnessEvent::HistoryTurnClosed(turn)
    );
    assert_eq!(
        next(&mut opened.events).await,
        HarnessEvent::UnconfirmedExit { error: None }
    );
    assert_eq!(rig.driver.pool().stats().leased, 1);
}

/// A turn whose authority epoch moved is refused before it is queued: the
/// server never sees it, and the session stays free for the next turn,
/// which a current epoch lets through.
#[tokio::test]
async fn a_moved_authority_epoch_refuses_the_turn_before_it_is_queued() {
    use fleet_harness::AuthorityEpoch;
    use std::sync::atomic::{AtomicU64, Ordering};
    let mut rig = rig(test_config());
    let mut server = None;
    let o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let counter = Arc::new(AtomicU64::new(0));
    let stale = AuthorityEpoch::now(Arc::clone(&counter));
    counter.fetch_add(1, Ordering::SeqCst);
    let conn = super::test_registry::handle_of(&o.session).conn.clone();
    let check = Arc::new(move |_: &mut dyn FnMut()| {
        assert!(!conn.pending_unlocked(), "Late authority");
        false
    });
    let last = AuthorityEpoch::now(counter.clone()).with_check(check);
    let input = TurnInput::text("late refusal");
    let turn = TurnId::new();
    let send = o.session.start_turn_checked(turn, input, Some(last));
    let denied = matches!(send.await, Err(HarnessError::AuthorityChanged));
    assert!(denied, "Late authority");
    let refused = o
        .session
        .start_turn_checked(TurnId::new(), TurnInput::text("refused turn"), Some(stale))
        .await;
    assert!(
        matches!(refused, Err(HarnessError::AuthorityChanged)),
        "{refused:?}"
    );
    assert!(o.session.parkable(), "no turn was reserved");

    let session = Arc::clone(&o.session);
    let current = AuthorityEpoch::now(Arc::clone(&counter));
    let call = tokio::spawn(async move {
        session
            .start_turn_checked(
                TurnId::new(),
                TurnInput::text("allowed turn"),
                Some(current),
            )
            .await
    });
    let req = server.expect("turn/start").await;
    let sent = req.to_string();
    assert!(sent.contains("allowed turn"), "{sent}");
    assert!(!sent.contains("refused turn"), "{sent}");
    server
        .reply(
            &req,
            json!({"turn": {"id": "turn-1", "status": "inProgress", "items": []}}),
        )
        .await;
    call.await.unwrap().unwrap();
}

/// A caller that stops waiting for a deferred steer (here its call is
/// dropped, as a daemon timeout does) gets nothing sent: the steer's text
/// may have gone another way meanwhile (as mail), so it must not also reach
/// the turn.
#[tokio::test]
async fn a_deferred_steer_whose_caller_gave_up_is_not_sent() {
    let mut rig = rig(test_config());
    let mut server = None;
    let o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    o.session
        .start_turn(TurnId::new(), TurnInput::text("go"))
        .await
        .unwrap();
    let turn_start = server.expect("turn/start").await;
    let session = Arc::clone(&o.session);
    let steering =
        tokio::spawn(async move { session.steer(TurnInput::text("abandoned steer")).await });
    o.shared_waits_for_steers(1).await;
    steering.abort();
    let _ = steering.await;
    server
        .reply(
            &turn_start,
            json!({"turn": {"id": "turn-1", "status": "inProgress"}}),
        )
        .await;
    nothing_went_out_before_a_fence_steer(&o, server).await;
}

/// Sends a "fence" steer into turn `turn-1` and asserts that it is the next
/// frame: a steer deferred before it (whose task was spawned first and has
/// no await after its writer slot) would have gone out first.
async fn nothing_went_out_before_a_fence_steer(o: &Opened, server: &mut Server) {
    o.session
        .steer(TurnInput::text("fence steer"))
        .await
        .expect("the fence steer is sent");
    let next = server.expect("turn/steer").await;
    assert_eq!(next["params"]["input"][0]["text"], "fence steer", "{next}");
}

/// A steer that waits for the Codex turn id longer than the call budget
/// returns a timeout (the daemon then may queue its text as mail) and is
/// never sent when the turn id comes later.
#[tokio::test]
async fn a_deferred_steer_past_the_call_budget_times_out_and_is_not_sent() {
    let mut rig = rig(CodexConfig {
        // `turn/start` itself must not time out while the clock moves.
        request_timeout: Duration::from_secs(60),
        ..test_config()
    });
    let mut server = None;
    let o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    o.session
        .start_turn(TurnId::new(), TurnInput::text("go"))
        .await
        .unwrap();
    let turn_start = server.expect("turn/start").await;
    let session = Arc::clone(&o.session);
    let steering = tokio::spawn(async move { session.steer(TurnInput::text("late steer")).await });
    o.shared_waits_for_steers(1).await;
    tokio::time::pause();
    tokio::time::advance(fleet_harness::HANDLE_CALL_BUDGET + Duration::from_millis(1)).await;
    // Within 1 s more of the paused clock: under the daemon's call timeout.
    let timed_out = tokio::time::timeout(Duration::from_secs(1), steering)
        .await
        .expect("the steer answers at the call budget")
        .unwrap();
    tokio::time::resume();
    assert!(
        matches!(&timed_out, Err(HarnessError::NotDispatched(error)) if matches!(**error, HarnessError::Timeout(_))),
        "{timed_out:?}"
    );
    server
        .reply(
            &turn_start,
            json!({"turn": {"id": "turn-1", "status": "inProgress"}}),
        )
        .await;
    nothing_went_out_before_a_fence_steer(&o, server).await;
}

/// Fills the connection writer while the server does not read: one steer
/// larger than the pipe holds the writer, and a second fills a writer queue
/// of 1. Returns the writer-wait count after both are queued, so that only a
/// later wait for room moves it.
async fn fill_the_writer(o: &Opened) -> usize {
    for text in ["x".repeat(300 * 1024), "second steer".to_owned()] {
        o.session
            .steer(TurnInput::text(text))
            .await
            .expect("a filling steer is accepted");
    }
    crate::connection::WRITER_WAITS.get()
}

/// Waits until a connection on this thread waited for room on its full
/// writer queue more than `before` times.
async fn wait_writer_full(before: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while crate::connection::WRITER_WAITS.get() == before {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the call waits for room on the writer queue");
}

/// Reads the two filling steers off the pipe.
async fn drain_the_writer(server: &mut Server) {
    let big = server.expect("turn/steer").await;
    assert_eq!(
        big["params"]["input"][0]["text"].as_str().map(str::len),
        Some(300 * 1024)
    );
    let second = server.expect("turn/steer").await;
    assert_eq!(second["params"]["input"][0]["text"], "second steer");
}

#[tokio::test]
async fn ferric_failure_refuses_codex_open_after_writer_wait() {
    let mut rig = rig_with(test_config(), 1024, 1);
    let mut server = None;
    let opened = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    start_turn(&opened, server, "go").await;
    let _ = fill_the_writer(&opened).await;

    let mut spec = spec();
    let ready = watch_ferric(&mut spec);
    let (sink, _events) = channel(16);
    let mut open = std::pin::pin!(rig.driver.open(spec, sink));
    assert!(futures::poll!(&mut open).is_pending());
    ready.store(false, Ordering::Relaxed);
    drain_the_writer(server).await;

    tokio::select! {
        result = &mut open => assert!(matches!(result, Err(HarnessError::Unavailable(_)))),
        request = server.recv() => panic!("unexpected request after writer wait: {request}"),
    }
}

/// A steer whose epoch moves while its task waits for room on the
/// connection's full writer queue is refused where it would be submitted,
/// and nothing of it is written.
#[tokio::test]
async fn a_steer_whose_epoch_moved_while_it_waited_for_the_writer_is_not_sent() {
    use fleet_harness::AuthorityEpoch;
    use std::sync::atomic::{AtomicU64, Ordering};
    let mut rig = rig_with(test_config(), 1024, 1);
    let mut server = None;
    let o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    start_turn(&o, server, "go").await;
    let waits = fill_the_writer(&o).await;
    let counter = Arc::new(AtomicU64::new(0));
    let stale = AuthorityEpoch::now(Arc::clone(&counter));
    let session = Arc::clone(&o.session);
    let steering = tokio::spawn(async move {
        session
            .steer_checked(TurnInput::text("stale steer"), Some(stale))
            .await
    });
    wait_writer_full(waits).await;
    assert!(!steering.is_finished(), "the steer waits for room");
    counter.fetch_add(1, Ordering::SeqCst);
    drain_the_writer(server).await;
    let refused = steering.await.unwrap();
    assert!(
        matches!(refused, Err(HarnessError::AuthorityChanged)),
        "{refused:?}"
    );
    nothing_went_out_before_a_fence_steer(&o, server).await;
}

/// A turn whose epoch moves while the handle waits for room on the
/// connection's full writer queue is refused where `turn/start` would be
/// submitted: no turn is reserved, and nothing of it is written
///.
#[tokio::test]
async fn a_turn_whose_epoch_moved_while_it_waited_for_the_writer_is_not_started() {
    use fleet_harness::AuthorityEpoch;
    use std::sync::atomic::{AtomicU64, Ordering};
    let mut rig = rig_with(test_config(), 1024, 1);
    let mut server = None;
    let o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    start_turn(&o, server, "go").await;
    let waits = fill_the_writer(&o).await;
    // The turn ends while the writer is still full.
    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !o.session.parkable() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the turn ended");
    let counter = Arc::new(AtomicU64::new(0));
    let stale = AuthorityEpoch::now(Arc::clone(&counter));
    let session = Arc::clone(&o.session);
    let starting = tokio::spawn(async move {
        session
            .start_turn_checked(TurnId::new(), TurnInput::text("stale turn"), Some(stale))
            .await
    });
    wait_writer_full(waits).await;
    assert!(!starting.is_finished(), "the start waits for room");
    counter.fetch_add(1, Ordering::SeqCst);
    drain_the_writer(server).await;
    let refused = starting.await.unwrap();
    assert!(
        matches!(refused, Err(HarnessError::AuthorityChanged)),
        "{refused:?}"
    );
    assert!(o.session.parkable(), "no turn was reserved");
    // Nothing more was written: the next frame is the next allowed turn.
    let session = Arc::clone(&o.session);
    let allowed = tokio::spawn(async move {
        session
            .start_turn_checked(
                TurnId::new(),
                TurnInput::text("allowed turn"),
                Some(AuthorityEpoch::now(counter)),
            )
            .await
    });
    let next = server.expect("turn/start").await;
    assert_eq!(next["params"]["input"][0]["text"], "allowed turn", "{next}");
    allowed.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn no_native_interrupt_before_binding() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let fleet = TurnId::new();
    opened
        .session
        .start_turn(fleet, TurnInput::text("synthetic input"))
        .await
        .unwrap();
    let _ = server.expect("turn/start").await;
    server
        .send(turn_notice("turn/started", "th-1", "inProgress"))
        .await;
    opened.session.interrupt().await.unwrap();
    assert!(
        matches!(next_kind(&mut opened.events).await, EventKind::TurnStarted { turn, .. } if turn == fleet)
    );
    assert!(
        matches!(next_any(&mut opened.events).await, HarnessEvent::LocalTurnEnd { turn, outcome: TurnOutcome::Interrupted, .. } if turn == fleet)
    );

    opened
        .session
        .start_turn(TurnId::new(), TurnInput::text("next input"))
        .await
        .unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(2), server.expect("turn/start"))
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_native_start_stays_usable_without_the_start_reply() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let turn = TurnId::new();
    opened
        .session
        .start_turn(turn, TurnInput::text("hello"))
        .await
        .unwrap();
    let unanswered = server.expect("turn/start").await;
    server
        .send(turn_notice("turn/started", "th-1", "inProgress"))
        .await;
    server.send(thread_notice("item/completed", "th-1", json!({
        "turnId": "turn-1",
        "item": {"type": "userMessage", "id": "user-1", "clientId": unanswered["params"]["clientUserMessageId"], "content": [{"type": "text", "text": "hello"}]}
    }))).await;
    assert!(
        matches!(next_kind(&mut opened.events).await, EventKind::TurnStarted { turn: started, .. } if started == turn)
    );
    opened.session.interrupt().await.unwrap();
    let interrupt = tokio::time::timeout(Duration::from_secs(5), server.expect("turn/interrupt"))
        .await
        .expect("the interrupt names the native turn");
    assert_eq!(interrupt["params"]["turnId"], "turn-1");
    server.reply(&interrupt, json!({})).await;
    server
        .send(turn_notice("turn/completed", "th-1", "interrupted"))
        .await;
    let events = until_turn_end(&mut opened.events).await;
    assert!(
        matches!(events.last(), Some(EventKind::TurnEnded { turn: ended, outcome: TurnOutcome::Interrupted, .. }) if *ended == turn)
    );
}

#[tokio::test]
async fn a_steer_whose_epoch_moved_while_it_waited_for_the_state_lock_is_not_sent() {
    use fleet_harness::AuthorityEpoch;
    use std::sync::atomic::{AtomicU64, Ordering};
    let mut rig = rig(test_config());
    let mut server = None;
    let o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    start_turn(&o, server, "go").await;
    let counter = Arc::new(AtomicU64::new(0));
    let stale = AuthorityEpoch::now(Arc::clone(&counter));
    let moved = Arc::clone(&counter);
    super::test_registry::on_steer_locked(&o.session, move || {
        moved.fetch_add(1, Ordering::SeqCst);
    });
    let refused = o
        .session
        .steer_checked(TurnInput::text("stale steer"), Some(stale))
        .await;
    assert!(
        matches!(refused, Err(HarnessError::AuthorityChanged)),
        "{refused:?}"
    );
    assert_eq!(counter.load(Ordering::SeqCst), 1, "the hook ran");
    nothing_went_out_before_a_fence_steer(&o, server).await;
}

fn idle_compaction_snapshot() -> Value {
    json!({"thread": {"id": "synthetic-thread", "status": {"type": "idle"}, "turns": []}})
}

fn allow_compaction() -> fleet_harness::compaction::ThreadCompactionAdmission {
    Box::new(|enqueue| enqueue())
}

#[tokio::test(start_paused = true)]
async fn codex_thread_compaction_legacy_refusal_needs_no_actor_or_writer_permit() {
    for hold_writer in [false, true] {
        let mut rig = rig_with(test_config(), 8, 1);
        let mut server = None;
        let opened = rig.open(&mut server, spec(), "synthetic-thread").await;
        let server = server.as_mut().unwrap();
        let handle = super::test_registry::handle_of(&opened.session);
        let mut actor = None;
        let mut writer = None;
        if hold_writer {
            writer = Some(handle.conn.reserve().await.unwrap());
        } else {
            actor = Some(
                handle
                    .cmd_tx
                    .try_reserve_many(super::COMMAND_QUEUE)
                    .unwrap(),
            );
        }
        let refused = tokio::time::timeout(
            Duration::from_millis(1),
            opened.session.compact(TurnId::new(), None),
        )
        .await
        .unwrap();
        assert!(matches!(refused, Err(HarnessError::Unsupported(_))));
        drop((actor, writer));
        let _ = start_turn(&opened, server, "regular prompt").await;
    }
}

#[tokio::test]
async fn a_changed_selection_replays_history_from_the_spawned_server_home() {
    let home = codex_home_with_rollout(TRANSITION_SOURCE_ID, &old_rollout());
    assert_changed_selection_replays_history(home.path(), crate::transition::MAX_SCANNED_ENTRIES)
        .await;
}

#[tokio::test]
async fn changed_selection_replays_archived_history_after_sessions_limit() {
    let home = tempfile::tempdir().unwrap();
    let sessions = home.path().join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    for index in 0..5 {
        std::fs::write(sessions.join(format!("entry-{index}")), "").unwrap();
    }
    write_rollout(
        &home.path().join("archived_sessions"),
        TRANSITION_SOURCE_ID,
        &old_rollout(),
    );
    assert_changed_selection_replays_history(home.path(), 4).await;
}

async fn assert_changed_selection_replays_history(
    home: &std::path::Path,
    rollout_entry_budget: usize,
) {
    let selection_home = tempfile::tempdir().unwrap();
    let mut rig = rig(home_config(selection_home.path()));
    rig.driver.rollout_entry_budget = rollout_entry_budget;
    *rig.connector.home_reply.lock() = HomeReply::Explicit(home.to_string_lossy().into_owned());
    let (sink, mut events) = channel(64);
    let driver = rig.driver.clone();
    let mut open = tokio::spawn(async move { driver.open(transition_spec(), sink).await });
    let mut server = rig.servers.recv().await.unwrap();

    // 1. A fresh thread with the new roots and the plugins feature on.
    let start = tokio::select! {
        start = server.expect("thread/start") => start,
        outcome = &mut open => panic!("history carryover failed before opening: {outcome:?}"),
    };
    let expected_root = std::path::absolute("/store/roots/abc123")
        .unwrap()
        .to_string_lossy()
        .into_owned();
    assert_eq!(
        start["params"]["selectedCapabilityRoots"],
        json!([{"id": "abc123", "location":
            {"type": "environment", "environmentId": "local", "path": expected_root}}])
    );
    assert_eq!(start["params"]["config"]["features.plugins"], true);
    server
        .reply(&start, json!({"thread": {"id": "th-new"}}))
        .await;

    // 2. The conversation, without the old context prefix or reasoning.
    let inject = server.expect("thread/inject_items").await;
    assert_eq!(inject["params"]["threadId"], "th-new");
    assert_eq!(
        inject["params"]["items"],
        json!([
            message("user", "remember the word pelican"),
            {"type": "message", "role": "assistant",
             "content": [{"type": "output_text", "text": "ok"}]},
        ])
    );
    server.reply(&inject, json!({})).await;

    // 3. The old thread is released.
    let unsubscribe = server.expect("thread/unsubscribe").await;
    assert_eq!(
        unsubscribe["params"],
        json!({"threadId": TRANSITION_SOURCE_ID})
    );
    server.reply(&unsubscribe, json!({})).await;

    let session = open.await.unwrap().unwrap();
    // The session's ref is the new thread and records the fingerprint, so
    // closing does not lose it.
    let native = session.native_ref();
    assert_eq!(native.id.as_deref(), Some("th-new"));
    assert_eq!(native.extra, json!({"plugins": "fp-new"}));
    // Notices come first (as for every open), then the resume handle.
    match next_kind(&mut events).await {
        EventKind::Notice { notice } => {
            assert_eq!(notice.code, "plugins_transition");
            assert!(
                notice.message.contains("2 history items"),
                "{}",
                notice.message
            );
        }
        other => panic!("expected the transition notice, got {other:?}"),
    }
    match next(&mut events).await {
        HarnessEvent::NativeRef(n) => {
            assert_eq!(n.id.as_deref(), Some("th-new"));
            assert_eq!(n.extra, json!({"plugins": "fp-new"}));
        }
        other => panic!("expected the native ref, got {other:?}"),
    }
}

async fn assert_transition_rejects_home_reply(reply: HomeReply) {
    let home = codex_home_with_rollout(TRANSITION_SOURCE_ID, &old_rollout());
    let mut rig = rig(home_config(home.path()));
    *rig.connector.home_reply.lock() = reply;
    let (sink, _events) = channel(16);
    let driver = rig.driver.clone();
    let mut open = tokio::spawn(async move { driver.open(transition_spec(), sink).await });
    let mut server = rig.servers.recv().await.unwrap();
    let result = tokio::select! {
        result = &mut open => result.unwrap(),
        request = server.recv() => panic!("unexpected request before refusing transition: {}", request["method"]),
        () = tokio::time::sleep(Duration::from_secs(5)) => panic!("transition did not fail promptly"),
    };
    assert!(
        matches!(result, Err(HarnessError::HistoryUnavailable(ref error))
        if error.contains("Codex did not report CODEX_HOME"))
    );
}

#[tokio::test]
async fn transition_rejects_empty_reported_home_before_thread_start() {
    assert_transition_rejects_home_reply(HomeReply::Explicit(String::new())).await;
}

#[tokio::test]
async fn transition_rejects_missing_reported_home_before_thread_start() {
    assert_transition_rejects_home_reply(HomeReply::Missing).await;
}

#[tokio::test]
async fn a_start_echo_before_the_reply_still_proves_the_prompt() {
    use fleet_core::ItemId;
    use fleet_harness::HarnessEvent;
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let start_echo = ItemId::new();
    let session = Arc::clone(&o.session);
    let mut input = TurnInput::text("go");
    input.meta.set_echo(start_echo);
    let turn = TurnId::new();
    let call = tokio::spawn(async move { session.start_turn(turn, input).await });
    let start = server.expect("turn/start").await;
    // The turn's end, then the echo that binds it, come before the reply.
    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;
    server
        .send(thread_notice(
            "item/completed",
            "th-1",
            json!({"item": {"type": "userMessage", "id": "u0", "clientId": turn.to_string(),
                   "content": [{"type": "text", "text": "go"}]}, "turnId": "turn-1", "completedAtMs": 1}),
        ))
        .await;
    server
        .reply(
            &start,
            json!({"turn": {"id": "turn-1", "status": "inProgress", "items": []}}),
        )
        .await;
    call.await.unwrap().unwrap();
    let settled = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let HarnessEvent::InputSettled { echo, item } = next_any(&mut o.events).await {
                break (echo, item);
            }
        }
    })
    .await
    .expect("the start echo is proven");
    assert_eq!(settled.0, start_echo);
    assert!(settled.1.is_some());
}

#[tokio::test]
async fn a_start_echo_that_starts_the_turn_keeps_its_proven_id() {
    use fleet_core::ItemId;
    use fleet_harness::HarnessEvent;
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let start_echo = ItemId::new();
    let session = Arc::clone(&o.session);
    let mut input = TurnInput::text("go");
    input.meta.set_echo(start_echo);
    let turn = TurnId::new();
    let call = tokio::spawn(async move { session.start_turn(turn, input).await });
    let start = server.expect("turn/start").await;
    // The echo comes first and binds the turn; the reply follows.
    server
        .send(thread_notice(
            "item/completed",
            "th-1",
            json!({"item": {"type": "userMessage", "id": "u0", "clientId": turn.to_string(),
                   "content": [{"type": "text", "text": "go"}]}, "turnId": "turn-1", "completedAtMs": 1}),
        ))
        .await;
    server
        .reply(
            &start,
            json!({"turn": {"id": "turn-1", "status": "inProgress", "items": []}}),
        )
        .await;
    call.await.unwrap().unwrap();
    let (proven, shown) = tokio::time::timeout(Duration::from_secs(5), async {
        let (mut proven, mut shown) = (None, None);
        while proven.is_none() || shown.is_none() {
            match next_any(&mut o.events).await {
                HarnessEvent::InputSettled { echo, item } if echo == start_echo => proven = item,
                HarnessEvent::Event(EventKind::ItemUpserted { item })
                    if item.native_id.as_deref() == Some("u0") =>
                {
                    shown = Some(item.id);
                }
                _ => {}
            }
        }
        (proven, shown)
    })
    .await
    .expect("the echo is proven and shown");
    assert_eq!(proven, shown, "the proof names the item that is shown");
}

#[tokio::test]
async fn broker_steer_echo_uses_the_written_id_on_the_addressed_thread() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let (turn, _) = start_turn(&opened, server, "go").await;
    let steer = RequestId::new();
    assert!(
        opened
            .session
            .steer_report(TurnId::new(), steer, TurnInput::text("report"))
            .await
            .is_err()
    );

    let session = Arc::clone(&opened.session);
    let call = tokio::spawn(async move {
        session
            .steer_report(turn, steer, TurnInput::text("report"))
            .await
    });
    let request = server.expect("turn/steer").await;
    let wire_text = format!("[fleet steer {steer}]\nreport");
    assert_eq!(request["params"]["input"][0]["text"], wire_text);
    assert_eq!(request["params"]["expectedTurnId"], "turn-1");
    server.reply(&request, json!({"turnId": "turn-1"})).await;
    tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    for (thread, native, item) in [
        ("other-thread", "turn-1", "wrong-thread"),
        ("th-1", "other-turn", "wrong-turn"),
        ("th-1", "turn-1", "right"),
    ] {
        server.send(thread_notice("item/completed", thread, json!({"turnId": native,
            "item": {"type": "userMessage", "id": item, "content": [{"type": "text", "text": wire_text}]}
        }))).await;
    }
    assert!(
        matches!(next_kind(&mut opened.events).await, EventKind::TurnStarted { turn: started, .. } if started == turn)
    );
    assert_eq!(
        next(&mut opened.events).await,
        HarnessEvent::SteerEcho { turn, steer }
    );
    let EventKind::ItemUpserted { item } = next_kind(&mut opened.events).await else {
        panic!("expected the echoed report");
    };
    assert_eq!(item.native_id.as_deref(), Some("right"));
    assert!(matches!(item.body, ItemBody::Message { content, .. }
        if content == TurnInput::text("report").content));
}

async fn submit_test_compaction(opened: &Opened, server: &mut Server) {
    let session = Arc::clone(&opened.session);
    let compaction =
        tokio::spawn(async move { session.compact_thread(false, allow_compaction()).await });
    let read = server.expect("thread/read").await;
    let mut snapshot = idle_compaction_snapshot();
    snapshot["thread"]["id"] = read["params"]["threadId"].clone();
    server.reply(&read, snapshot).await;
    let compact = tokio::time::timeout(
        Duration::from_secs(5),
        server.expect("thread/compact/start"),
    )
    .await
    .expect("compaction admitted");
    server.reply(&compact, json!({})).await;
    assert!(compaction.await.unwrap().unwrap().submitted);
}

async fn expect_gap(events: &mut EventStream) {
    loop {
        if matches!(next_kind(events).await, EventKind::Notice { notice }
            if notice.code == fleet_harness::compaction::CODEX_TRANSCRIPT_GAP)
        {
            return;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn omitted_unknown_notification_records_a_gap_only_on_its_marked_thread() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut marked = rig.open(&mut server, spec(), "marked-thread").await;
    let mut healthy = rig.open(&mut server, spec(), "healthy-thread").await;
    let server = server.as_mut().unwrap();
    submit_test_compaction(&marked, server).await;
    for thread in ["healthy-thread", "marked-thread"] {
        server
            .send(thread_notice(
                "synthetic/new",
                thread,
                json!({"text": "synthetic"}),
            ))
            .await;
    }
    expect_gap(&mut marked.events).await;
    assert!(
        matches!(next_kind(&mut healthy.events).await, EventKind::Notice { notice }
        if notice.code == "unknown_message")
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(10), next(&mut healthy.events))
            .await
            .is_err()
    );
}

#[tokio::test(start_paused = true)]
async fn turn_lifecycle_does_not_hide_unrepresented_embedded_items() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "marked-thread").await;
    let server = server.as_mut().unwrap();
    submit_test_compaction(&opened, server).await;
    start_turn(&opened, server, "synthetic input").await;
    server.send(thread_notice("turn/completed", "marked-thread", json!({"turn": {
        "id": "turn-1", "status": "completed", "items": [{"type": "agentMessage", "id": "included-item", "text": "final reply"}]
    }}))).await;
    expect_gap(&mut opened.events).await;
}

#[tokio::test(start_paused = true)]
async fn review5_plan_explanation_is_durable_and_omitted_fields_are_a_gap() {
    for extra in ["step-status", "step-field", "plan-field"] {
        let mut rig = rig(test_config());
        let mut server = None;
        let mut opened = rig.open(&mut server, spec(), "marked").await;
        let server = server.as_mut().unwrap();
        submit_test_compaction(&opened, server).await;
        start_turn(&opened, server, "synthetic input").await;
        assert!(matches!(
            next_kind(&mut opened.events).await,
            EventKind::TurnStarted { .. }
        ));
        let plan = json!({"turnId": "turn-1", "explanation": "synthetic rationale",
            "plan": [{"step": "synthetic step", "status": "pending"}]});
        server
            .send(thread_notice("turn/plan/updated", "marked", plan.clone()))
            .await;
        let EventKind::ItemUpserted { item } = next_kind(&mut opened.events).await else {
            panic!("expected a plan upsert");
        };
        let stored = serde_json::to_value(item.body).unwrap();
        assert_eq!(stored["explanation"], "synthetic rationale");
        assert!(stored.get("markdown").is_none(), "not a proposed plan");
        assert_quiet(&mut opened.events).await;

        let mut partial = plan;
        match extra {
            "step-status" => partial["plan"][0]["status"] = json!("synthetic new status"),
            "step-field" => partial["plan"][0]["details"] = json!("synthetic step detail"),
            _ => partial["detail"] = json!("synthetic plan detail"),
        }
        server
            .send(thread_notice("turn/plan/updated", "marked", partial))
            .await;
        assert!(matches!(
            next_kind(&mut opened.events).await,
            EventKind::ItemUpserted { .. }
        ));
        expect_gap(&mut opened.events).await;
    }
}

#[tokio::test(start_paused = true)]
async fn review5_matching_content_free_start_echo_is_not_a_gap() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "marked").await;
    let server = server.as_mut().unwrap();
    submit_test_compaction(&opened, server).await;
    start_turn(&opened, server, "synthetic input").await;
    assert!(matches!(
        next_kind(&mut opened.events).await,
        EventKind::TurnStarted { .. }
    ));
    server
        .send(turn_notice("turn/started", "marked", "inProgress"))
        .await;
    assert_quiet(&mut opened.events).await;
    let mut with_error = turn_notice("turn/started", "marked", "inProgress");
    with_error["params"]["turn"]["error"] = json!({"message": "synthetic error"});
    server.send(with_error).await;
    expect_gap(&mut opened.events).await;
}

#[tokio::test(start_paused = true)]
async fn gate_gap_notice_leaves_the_last_sink_slot_for_terminal_delivery() {
    let mut rig = rig(test_config());
    let mut server = None;
    let (mut opened, filler) = rig
        .open_with_capacity(&mut server, spec(), "marked", 1)
        .await;
    let _sibling = rig.open(&mut server, spec(), "healthy").await;
    let server = server.as_mut().unwrap();
    submit_test_compaction(&opened, server).await;
    assert_quiet(&mut opened.events).await;
    let mut proof = opened.session.thread_compaction_release().unwrap();
    opened.session.close(CloseMode::Park).await.unwrap();
    let archive = server.expect("thread/archive").await;
    server
        .send(thread_notice("synthetic/omitted", "marked", json!({})))
        .await;
    server
        .send(thread_notice("thread/closed", "marked", json!({})))
        .await;
    fence_teardown(server, "synthetic-close-fence").await;
    server.reply(&archive, json!({})).await;
    assert!(
        proof
            .wait_for(Option::is_some)
            .await
            .unwrap()
            .as_ref()
            .unwrap()
            .transcript_gap
    );
    tokio::time::timeout(Duration::from_secs(1), async {
        while filler.queued() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the one available slot is filled before the deadline");
    tokio::time::advance(super::EXIT_GRACE).await;
    expect_gap(&mut opened.events).await;
    assert!(
        matches!(
            opened.events.try_recv(),
            Some(
                HarnessEvent::UnconfirmedExit { error: None }
                    | HarnessEvent::Exited { error: None }
            )
        ),
        "the terminal event must already be queued at the deadline"
    );
}

#[tokio::test(start_paused = true)]
async fn review5_gap_notice_does_not_use_a_teardown_event_slot() {
    let mut rig = rig(test_config());
    let mut server = None;
    let (mut opened, filler) = rig.open_with_capacity(&mut server, spec(), "th-1", 1).await;
    let server = server.as_mut().unwrap();
    submit_test_compaction(&opened, server).await;
    start_turn(&opened, server, "synthetic input").await;
    assert!(matches!(
        next_kind(&mut opened.events).await,
        EventKind::TurnStarted { .. }
    ));
    assert_quiet(&mut opened.events).await;
    fill_events(&filler);
    opened.session.close(CloseMode::Park).await.unwrap();
    let interrupt = server.expect("turn/interrupt").await;
    server
        .send(thread_notice("synthetic/omitted", "th-1", json!({})))
        .await;
    for index in 0..super::TEARDOWN_EVENTS {
        server.send(thread_notice("item/completed", "th-1", json!({
            "turnId": "turn-1", "item": {"type": "agentMessage", "id": format!("synthetic-{index}"), "text": "late"}
        }))).await;
    }
    fence_teardown(server, "delivery-fence").await;
    let mut items = 0;
    let mut gap = false;
    while let Ok(event) =
        tokio::time::timeout(Duration::from_millis(50), next(&mut opened.events)).await
    {
        match event {
            HarnessEvent::Event(EventKind::ItemUpserted { .. }) => items += 1,
            HarnessEvent::Event(EventKind::Notice { notice }) => {
                gap |= notice.code == fleet_harness::compaction::CODEX_TRANSCRIPT_GAP;
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }
    server.reply(&interrupt, json!({})).await;
    server
        .send(turn_notice("turn/completed", "th-1", "interrupted"))
        .await;
    let archive = server.expect("thread/archive").await;
    server
        .send(thread_notice("thread/closed", "th-1", json!({})))
        .await;
    server.reply(&archive, json!({})).await;
    loop {
        match next(&mut opened.events).await {
            HarnessEvent::Event(EventKind::ItemUpserted { .. }) => items += 1,
            HarnessEvent::Event(EventKind::Notice { notice }) => {
                gap |= notice.code == fleet_harness::compaction::CODEX_TRANSCRIPT_GAP;
            }
            HarnessEvent::UnconfirmedExit { error } | HarnessEvent::Exited { error } => {
                assert_eq!(
                    error, None,
                    "the warning must not overflow an otherwise full close"
                );
                break;
            }
            HarnessEvent::Event(EventKind::TurnEnded { .. })
            | HarnessEvent::HistoryTurnClosed(_) => {}
            other => panic!("unexpected event: {other:?}"),
        }
    }
    assert_eq!(items, super::TEARDOWN_EVENTS);
    assert!(gap);
}

#[tokio::test(start_paused = true)]
async fn review5_close_waits_for_shared_writer_without_retiring_sibling() {
    for mode in [CloseMode::Park, CloseMode::Stop] {
        for recovers in [true, false] {
            let mut rig = rig_with(test_config(), 8, 1);
            let mut server = None;
            let mut source = rig.open(&mut server, spec(), "th-1").await;
            let mut sibling = rig.open(&mut server, spec(), "th-sibling").await;
            let server = server.as_mut().unwrap();
            start_turn(&source, server, "source").await;
            approval_request(&mut source, server).await;
            start_turn_with_native_id(&sibling, server, "sibling", "sibling-turn").await;
            assert!(matches!(
                next_kind(&mut sibling.events).await,
                EventKind::TurnStarted { .. }
            ));
            let handle = super::test_registry::handle_of(&source.session);
            let mut held = Some(handle.conn.reserve().await.unwrap());
            source.session.close(mode).await.unwrap();
            while !handle.shared.lock().closed {
                tokio::task::yield_now().await;
            }
            if recovers {
                drop(held.take());
                let reply = tokio::time::timeout(Duration::from_secs(1), server.recv())
                    .await
                    .expect("send the cancellation after writer capacity recovers");
                assert_eq!(reply["id"], 0);
                assert_eq!(reply["result"]["decision"], "cancel");
                let interrupt = server.expect("turn/interrupt").await;
                assert_eq!(interrupt["params"]["threadId"], "th-1");
                server.reply(&interrupt, json!({})).await;
                server
                    .send(turn_notice("turn/completed", "th-1", "interrupted"))
                    .await;
                let archive = server.expect("thread/archive").await;
                server.reply(&archive, json!({})).await;
            }
            let error = loop {
                match tokio::time::timeout(Duration::from_secs(15), source.events.recv())
                    .await
                    .unwrap()
                    .unwrap()
                {
                    HarnessEvent::Exited { error } | HarnessEvent::UnconfirmedExit { error } => {
                        break error;
                    }
                    _ => {}
                }
            };
            assert_eq!(error.is_none(), recovers);
            assert!(
                !handle.conn.is_closed(),
                "only the requesting thread may fail"
            );
            drop(held.take());
            server
                .send(turn_notice_for(
                    "turn/completed",
                    "th-sibling",
                    "sibling-turn",
                    "completed",
                ))
                .await;
            assert!(matches!(
                until_turn_end(&mut sibling.events).await.last(),
                Some(EventKind::TurnEnded {
                    outcome: TurnOutcome::Completed,
                    ..
                })
            ));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn review5_detached_close_ignores_only_unattributed_epoch_loss_after_fence() {
    use crate::connection::tests::{fast_config, open, pair};

    for scoped in [false, true] {
        let (conn, mut server) = pair(ConnectionConfig {
            max_line_bytes: 1024,
            ..fast_config()
        })
        .await;
        let mut inbox = open(&conn, &mut server, "marked").await;
        server
            .send(thread_notice("thread/closed", "marked", json!({})))
            .await;
        let frame = inbox.recv().await.unwrap();
        assert!(inbox.confirms_close());
        let item = "x".repeat(1600);
        let line = if scoped {
            format!(
                "{{\"method\":\"item/completed\",\"params\":{{\"threadId\":\"marked\",\"item\":\"{item}\"}}}}\n"
            )
        } else {
            format!(
                "{{\"method\":\"item/completed\",\"params\":{{\"item\":\"{item}\",\"threadId\":\"sibling\"}}}}\n"
            )
        };
        server.send_raw(line.as_bytes()).await;
        let params = json!({});
        let (fence, ()) = tokio::join!(
            conn.request::<_, Value>("synthetic/fence", &params, Duration::from_secs(1)),
            async {
                let request = server.expect("synthetic/fence").await;
                server.reply(&request, json!({})).await;
            }
        );
        fence.unwrap();
        assert!(inbox.observed_history_loss());
        let (proof, observed) = tokio::sync::watch::channel(None);
        let mut tail = super::CompactionCloseTail {
            core: super::Engine::new(
                "synthetic-thread",
                super::Shared::new(PermissionMode::Ask, false),
                std::iter::empty(),
                false,
            ),
            proof,
            items: Vec::new(),
            bytes: 0,
        };
        assert!(!tail.record(&inbox, &frame));
        assert_eq!(observed.borrow().is_some(), !scoped);
    }
}

#[tokio::test(start_paused = true)]
async fn filtered_plan_update_is_recorded_in_the_attached_drain() {
    assert_filtered_plan_gap(false).await;
}

#[tokio::test(start_paused = true)]
async fn filtered_plan_update_is_recorded_in_the_detached_drain() {
    assert_filtered_plan_gap(true).await;
}

async fn assert_filtered_plan_gap(detached: bool) {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "marked-thread").await;
    let _sibling = rig.open(&mut server, spec(), "healthy-thread").await;
    let server = server.as_mut().unwrap();
    submit_test_compaction(&opened, server).await;
    let mut proof = opened.session.thread_compaction_release().unwrap();
    opened.session.close(CloseMode::Park).await.unwrap();
    let archive = server.expect("thread/archive").await;
    if detached {
        server.reply(&archive, json!({})).await;
        assert!(matches!(
            next(&mut opened.events).await,
            HarnessEvent::UnconfirmedExit { error: None }
        ));
    }
    server.send(thread_notice("turn/plan/updated", "marked-thread", json!({
            "turnId": "synthetic-turn", "plan": [{"step": "synthetic step", "status": "pending"}]
        }))).await;
    server
        .send(thread_notice("thread/closed", "marked-thread", json!({})))
        .await;
    if !detached {
        server.reply(&archive, json!({})).await;
        expect_gap(&mut opened.events).await;
    }
    let receipt = proof.wait_for(Option::is_some).await.unwrap();
    assert!(
        receipt.as_ref().unwrap().transcript_gap,
        "detached={detached}"
    );
}

#[tokio::test(start_paused = true)]
async fn dropped_late_client_echo_records_a_gap_but_does_not_block_stop() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "marked-thread").await;
    let server = server.as_mut().unwrap();
    submit_test_compaction(&opened, server).await;
    let (turn, _) = start_turn(&opened, server, "synthetic input").await;
    server
        .send(turn_notice("turn/completed", "marked-thread", "completed"))
        .await;
    until_turn_end(&mut opened.events).await;
    server.send(thread_notice("item/completed", "marked-thread", json!({
        "turnId": "turn-1", "item": {"type": "userMessage", "id": "late-echo", "clientId": turn.to_string(),
            "content": [{"type": "text", "text": "synthetic input"}]}
    }))).await;
    expect_gap(&mut opened.events).await;
    opened.session.close(CloseMode::Stop).await.unwrap();
    let archive = server.expect("thread/archive").await;
    server
        .send(thread_notice("thread/closed", "marked-thread", json!({})))
        .await;
    server.reply(&archive, json!({})).await;
    assert!(matches!(
        next(&mut opened.events).await,
        HarnessEvent::UnconfirmedExit { error: None }
    ));
    assert!(opened.session.thread_compaction_writer_gone());
}

#[tokio::test(start_paused = true)]
async fn ownerless_completed_item_does_not_poison_an_ordinary_close() {
    for mode in [CloseMode::Park, CloseMode::Stop] {
        let mut rig = rig(test_config());
        let mut server = None;
        let mut opened = rig.open(&mut server, spec(), "healthy-thread").await;
        let server = server.as_mut().unwrap();
        server.send(thread_notice("item/completed", "healthy-thread", json!({
            "turnId": "missing-owner", "item": {"type": "agentMessage", "id": "synthetic-item", "text": "synthetic reply"}
        }))).await;
        server
            .send(thread_notice(
                "synthetic/barrier",
                "healthy-thread",
                json!({}),
            ))
            .await;
        assert!(
            matches!(next_kind(&mut opened.events).await, EventKind::Notice { notice }
            if notice.code == "unknown_message")
        );
        opened.session.close(mode).await.unwrap();
        let archive = server.expect("thread/archive").await;
        server.reply(&archive, json!({})).await;
        assert!(matches!(
            next(&mut opened.events).await,
            HarnessEvent::UnconfirmedExit { error: None }
        ));
    }
}

#[tokio::test]
async fn only_an_echo_with_the_sent_client_id_settles_an_input() {
    use fleet_core::ItemId;
    use fleet_harness::HarnessEvent;
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    // A start with an echo id: Codex is asked to echo it.
    let start_echo = ItemId::new();
    let session = Arc::clone(&o.session);
    let mut input = TurnInput::text("go");
    input.meta.set_echo(start_echo);
    let turn = TurnId::new();
    let call = tokio::spawn(async move { session.start_turn(turn, input).await });
    let start = server.expect("turn/start").await;
    // The start goes under its turn id (Codex echoes it as the clientId).
    assert_eq!(start["params"]["clientUserMessageId"], turn.to_string());
    server
        .reply(
            &start,
            json!({"turn": {"id": "turn-1", "status": "inProgress", "items": []}}),
        )
        .await;
    call.await.unwrap().unwrap();
    server
        .send(turn_notice("turn/started", "th-1", "inProgress"))
        .await;
    let steer = |text: &str, echo: ItemId| {
        let session = Arc::clone(&o.session);
        let mut input = TurnInput::text(text);
        input.meta.set_echo(echo);
        tokio::spawn(async move { session.steer(input).await })
    };
    let (first, second, suppressed, refused) =
        (ItemId::new(), ItemId::new(), ItemId::new(), ItemId::new());
    for (text, echo) in [
        ("first", first),
        ("second", second),
        ("suppressed", suppressed),
        ("refused", refused),
    ] {
        steer(text, echo).await.unwrap().unwrap();
        let req = server.expect("turn/steer").await;
        assert_eq!(req["params"]["clientUserMessageId"], echo.to_string());
        if echo == refused {
            server
                .send(json!({"id": req["id"], "error": {"code": -32600, "message": "nope"}}))
                .await;
        } else {
            server.reply(&req, json!({"turnId": "turn-1"})).await;
        }
    }
    let echo = |id: &str, text: &str, client: Option<String>| {
        thread_notice(
            "item/completed",
            "th-1",
            json!({"item": {"type": "userMessage", "id": id, "clientId": client,
                   "content": [{"type": "text", "text": text}]}, "completedAtMs": 1}),
        )
    };
    // Out of order, a stray echo with no client id, and the start's echo.
    server
        .send(echo("u2", "second", Some(second.to_string())))
        .await;
    server.send(echo("ux", "stray", None)).await;
    server
        .send(echo("u1", "first", Some(first.to_string())))
        .await;
    server.send(echo("u0", "go", Some(turn.to_string()))).await;
    let mut items = std::collections::HashMap::new();
    let mut settled = Vec::new();
    while settled.len() < 4 || !["u0", "u1", "u2"].iter().all(|n| items.contains_key(*n)) {
        match next_any(&mut o.events).await {
            HarnessEvent::InputSettled { echo, item } => settled.push((echo, item)),
            HarnessEvent::Event(EventKind::ItemUpserted { item }) => {
                if let Some(native) = item.native_id.clone() {
                    items.insert(native.to_string(), item.id);
                }
            }
            _ => {}
        }
    }
    // The answer to the refused one and the echoes come on two ways.
    let at = settled.iter().position(|s| *s == (refused, None));
    settled.remove(at.unwrap());
    let item = |native: &str| items.get(native).copied();
    assert_eq!(
        settled,
        [
            (second, item("u2")),
            (first, item("u1")),
            (start_echo, item("u0"))
        ]
    );
    assert!(settled.iter().all(|(_, item)| item.is_some()));
    // Nothing more: the suppressed steer stays unproven.
    server
        .send(turn_notice("turn/completed", "th-1", "completed"))
        .await;
    for event in until_turn_end_any(&mut o.events).await {
        assert!(
            !matches!(event, HarnessEvent::InputSettled { .. }),
            "{event:?}"
        );
    }
}

/// Codex refuses a steer because its turn has just ended, or it does not answer.
#[tokio::test(start_paused = true)]
async fn a_steer_that_fails_after_it_went_out_is_reported() {
    use fleet_core::ItemId;
    use fleet_harness::HarnessEvent::{InputDeliveryUnknown, InputSettled};
    for refused in [true, false] {
        let mut rig = rig(CodexConfig {
            request_timeout: Duration::from_secs(1),
            ..test_config()
        });
        let mut server = None;
        let mut o = rig.open(&mut server, spec(), "th-1").await;
        let server = server.as_mut().unwrap();
        let _ = start_turn(&o, server, "go").await;
        let (echo, mut input) = (ItemId::new(), TurnInput::text("steer"));
        input.meta.set_echo(echo);
        o.session.steer(input).await.unwrap();
        let request = server.expect("turn/steer").await;
        let mut lost = InputDeliveryUnknown {
            echo,
            cancelled: false,
        };
        if refused {
            let end = turn_notice("turn/completed", "th-1", "completed");
            server.send(end).await;
            until_turn_end(&mut o.events).await;
            let error = json!({"code": -32600, "message": "no active turn to steer"});
            let answer = json!({"id": request["id"], "error": error});
            server.send(answer).await;
            lost = InputSettled { echo, item: None };
        }
        while next_any(&mut o.events).await != lost {}
    }
}

#[tokio::test]
async fn watchdog_ends_an_interrupted_turn_exactly_once_when_codex_never_confirms() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut o = rig.open(&mut server, spec(), "th-1").await;
    let server = server.as_mut().unwrap();
    let (turn, _) = start_turn(&o, server, "long task").await;
    server
        .send(turn_notice("turn/started", "th-1", "inProgress"))
        .await;
    let session = Arc::clone(&o.session);
    let interrupt = tokio::spawn(async move { session.interrupt().await });
    let req = server.expect("turn/interrupt").await;
    server.reply(&req, json!({})).await;
    interrupt.await.unwrap().unwrap();
    // No turn/completed from Codex: after interrupt_grace the actor ends it.
    let events = until_turn_end(&mut o.events).await;
    assert!(matches!(
        events.last(),
        Some(EventKind::TurnEnded {
            outcome: TurnOutcome::Interrupted,
            ..
        })
    ));
    server
        .send(turn_notice("turn/completed", "th-1", "interrupted"))
        .await;
    assert_eq!(
        next(&mut o.events).await,
        HarnessEvent::HistoryTurnClosed(turn)
    );
    assert_quiet(&mut o.events).await;
    // And the session is usable again.
    start_turn(&o, server, "next").await;
}

async fn until_turn_end_any(events: &mut EventStream) -> Vec<HarnessEvent> {
    let mut out = Vec::new();
    loop {
        let event = next_any(events).await;
        let done = matches!(event, HarnessEvent::Event(EventKind::TurnEnded { .. }));
        out.push(event);
        if done {
            return out;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn codex_thread_compaction_busy_refusal_needs_no_actor_or_writer_permit() {
    for hold_writer in [false, true] {
        let mut rig = rig_with(test_config(), 8, 1);
        let mut server = None;
        let opened = rig.open(&mut server, spec(), "synthetic-thread").await;
        let server = server.as_mut().unwrap();
        let _ = start_turn(&opened, server, "active prompt").await;
        let handle = super::test_registry::handle_of(&opened.session);
        let actor = (!hold_writer).then(|| {
            handle
                .cmd_tx
                .try_reserve_many(super::COMMAND_QUEUE)
                .unwrap()
        });
        let writer = if hold_writer {
            Some(handle.conn.reserve().await.unwrap())
        } else {
            None
        };
        let result = tokio::time::timeout(
            Duration::from_millis(1),
            opened.session.compact_thread(false, allow_compaction()),
        )
        .await
        .unwrap();
        assert!(matches!(result, Err(HarnessError::Busy)));
        drop((actor, writer));
        nothing_went_out_before_a_fence_steer(&opened, server).await;
    }
}

#[tokio::test(start_paused = true)]
async fn codex_thread_compaction_release_requires_close_or_clean_drain_and_reap() {
    for (lease_close, close_after_ack, clean_drain, stop_fails) in [
        (false, false, false, false),
        (false, false, true, true),
        (false, false, true, false),
        (true, false, false, true),
        (true, true, false, true),
    ] {
        let mut rig = rig(test_config());
        rig.connector.stop_fails.store(stop_fails, Ordering::SeqCst);
        let mut server = None;
        let mut opened = rig.open(&mut server, spec(), "synthetic-thread").await;
        let server = server.as_mut().unwrap();
        let session = Arc::clone(&opened.session);
        let outcome =
            tokio::spawn(async move { session.compact_thread(false, allow_compaction()).await });
        let read = server.expect("thread/read").await;
        server.reply(&read, idle_compaction_snapshot()).await;
        let compact = server.expect("thread/compact/start").await;
        server.reply(&compact, json!({})).await;
        assert!(outcome.await.unwrap().unwrap().submitted);
        assert!(!opened.session.thread_compaction_writer_gone());
        opened.session.close(CloseMode::Park).await.unwrap();
        let archive = server.expect("thread/archive").await;
        if lease_close && !close_after_ack {
            server
                .send(thread_notice(
                    "thread/closed",
                    "synthetic-thread",
                    json!({}),
                ))
                .await;
        }
        server.reply(&archive, json!({})).await;
        if close_after_ack {
            assert!(
                tokio::time::timeout(Duration::from_millis(1), next(&mut opened.events))
                    .await
                    .is_err()
            );
            server
                .send(thread_notice(
                    "thread/closed",
                    "synthetic-thread",
                    json!({}),
                ))
                .await;
        }
        loop {
            match next(&mut opened.events).await {
                HarnessEvent::UnconfirmedExit { error } => {
                    assert_eq!(error, None);
                    break;
                }
                HarnessEvent::Event(EventKind::Notice { notice })
                    if notice.code == "codex_process_retired" => {}
                other => panic!("expected a terminal event, got {other:?}"),
            }
        }
        assert_eq!(opened.session.thread_compaction_writer_gone(), lease_close);
        if !lease_close {
            let mut proof = opened.session.thread_compaction_release().unwrap();
            if clean_drain {
                let connection = super::test_registry::handle_of(&opened.session)
                    .conn
                    .clone();
                server.close_stdout().await;
                connection.closed().await;
            }
            rig.driver.pool().shutdown().await;
            assert_eq!(
                proof.wait_for(Option::is_some).await.is_ok(),
                clean_drain && !stop_fails,
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn codex_thread_compaction_ack_does_not_hold_a_send() {
    let mut rig = rig(test_config());
    let mut server = None;
    let opened = rig.open(&mut server, spec(), "synthetic-thread").await;
    let server = server.as_mut().unwrap();
    let session = Arc::clone(&opened.session);
    let outcome =
        tokio::spawn(async move { session.compact_thread(false, allow_compaction()).await });
    let read = server.expect("thread/read").await;
    assert_eq!(read["params"]["includeTurns"], true);
    server.reply(&read, idle_compaction_snapshot()).await;
    let compact = server.expect("thread/compact/start").await;
    assert_eq!(compact["params"], json!({"threadId": "synthetic-thread"}));
    let _ = start_turn(&opened, server, "prompt during acknowledgement wait").await;
    assert!(!outcome.is_finished());
    server.reply(&compact, json!({})).await;
    let receipt = outcome.await.unwrap().unwrap();
    assert!(receipt.submitted);
    assert!(!receipt.observed);
}

#[tokio::test(start_paused = true)]
async fn codex_thread_compaction_native_start_during_preflight_refuses_without_late_write() {
    let mut rig = rig(test_config());
    let mut server = None;
    let opened = rig.open(&mut server, spec(), "synthetic-thread").await;
    let server = server.as_mut().unwrap();
    let session = Arc::clone(&opened.session);
    let outcome =
        tokio::spawn(async move { session.compact_thread(false, allow_compaction()).await });
    let read = server.expect("thread/read").await;
    let _ = start_turn(&opened, server, "prompt during preflight").await;
    server.reply(&read, idle_compaction_snapshot()).await;
    assert!(matches!(outcome.await.unwrap(), Err(HarnessError::Busy)));
    nothing_went_out_before_a_fence_steer(&opened, server).await;
}

#[tokio::test(start_paused = true)]
async fn codex_compaction_late_wire_reply_resolves_the_predecessor() {
    let mut cfg = test_config();
    cfg.request_timeout = Duration::from_secs(1);
    let mut rig = rig(cfg);
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "synthetic-thread").await;
    let server = server.as_mut().unwrap();

    let previous = TurnId::new();
    opened
        .session
        .start_turn(previous, TurnInput::text("synthetic prompt"))
        .await
        .unwrap();
    let request = server.expect("turn/start").await;
    let ended = until_turn_end(&mut opened.events).await;
    assert!(
        matches!(ended.last(), Some(EventKind::TurnEnded { turn, outcome: TurnOutcome::Failed { retryable: true, .. }, .. }) if *turn == previous)
    );
    assert!(!opened.session.history_turn_closed(previous));

    server
        .send(thread_notice(
            "turn/completed",
            "synthetic-thread",
            json!({
                "turn": {"id": "synthetic-previous", "status": "interrupted"}
            }),
        ))
        .await;
    server
        .reply(
            &request,
            json!({"turn": {"id": "synthetic-previous", "status": "inProgress"}}),
        )
        .await;
    server
        .send(thread_notice(
            "turn/started",
            "synthetic-thread",
            json!({
                "turn": {"id": "synthetic-system", "status": "inProgress"}
            }),
        ))
        .await;
    assert_eq!(
        next(&mut opened.events).await,
        HarnessEvent::HistoryTurnClosed(previous)
    );
    assert!(opened.session.history_turn_closed(previous));
    assert!(
        matches!(next_kind(&mut opened.events).await, EventKind::TurnStarted { turn, provenance: fleet_core::event::Provenance::System } if turn != previous)
    );
}

#[tokio::test(start_paused = true)]
async fn codex_thread_compaction_observation_does_not_wait_for_ack() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "synthetic-thread").await;
    let server = server.as_mut().unwrap();
    let session = Arc::clone(&opened.session);
    let outcome =
        tokio::spawn(async move { session.compact_thread(true, allow_compaction()).await });
    let read = server.expect("thread/read").await;
    server.reply(&read, idle_compaction_snapshot()).await;
    let _without_reply = server.expect("thread/compact/start").await;
    server.send(thread_notice("item/started", "synthetic-thread", json!({
        "turnId": "synthetic-turn", "item": {"id": "synthetic-item", "type": "contextCompaction"}
    }))).await;
    let receipt = outcome.await.unwrap().unwrap();
    assert!(!receipt.submitted);
    assert!(receipt.observed);
    assert!(
        matches!(next_kind(&mut opened.events).await, EventKind::ItemUpserted { item } if item.turn.is_none() && matches!(&item.body, ItemBody::Notice(notice) if notice.code == "compaction_observed"))
    );
}

#[tokio::test(start_paused = true)]
async fn codex_thread_compaction_deadline_is_unknown_and_late_item_is_history() {
    let mut rig = rig(test_config());
    let mut server = None;
    let mut opened = rig.open(&mut server, spec(), "synthetic-thread").await;
    let server = server.as_mut().unwrap();
    let session = Arc::clone(&opened.session);
    let outcome =
        tokio::spawn(async move { session.compact_thread(true, allow_compaction()).await });
    let read = server.expect("thread/read").await;
    server.reply(&read, idle_compaction_snapshot()).await;
    let _not_acknowledged = server.expect("thread/compact/start").await;
    tokio::time::advance(Duration::from_secs(60)).await;
    let receipt = outcome.await.unwrap().unwrap();
    assert!(!receipt.submitted && !receipt.observed);
    server.send(thread_notice("item/completed", "synthetic-thread", json!({
        "turnId": "synthetic-late-turn", "item": {"type": "contextCompaction", "id": "synthetic-late-item"}
    }))).await;
    assert!(
        matches!(next_kind(&mut opened.events).await, EventKind::ItemUpserted { item } if item.turn.is_none())
    );
    let _ = start_turn(&opened, server, "send after compaction deadline").await;
}

#[tokio::test(start_paused = true)]
async fn codex_thread_compaction_ingress_invalidates_an_idle_snapshot() {
    let mut rig = rig(test_config());
    let mut server = None;
    let opened = rig.open(&mut server, spec(), "synthetic-thread").await;
    let server = server.as_mut().unwrap();
    for update in [
        "thread/status/changed",
        "thread/goal/updated",
        "thread/queue/changed",
    ] {
        let session = Arc::clone(&opened.session);
        let outcome =
            tokio::spawn(async move { session.compact_thread(false, allow_compaction()).await });
        let read = server.expect("thread/read").await;
        server
            .send(thread_notice(
                update,
                "synthetic-thread",
                json!({"status": {"type": "active"}}),
            ))
            .await;
        server.reply(&read, idle_compaction_snapshot()).await;
        assert!(
            matches!(outcome.await.unwrap(), Err(HarnessError::Busy)),
            "{update}"
        );
    }
    let _ = start_turn(&opened, server, "still usable").await;
}
