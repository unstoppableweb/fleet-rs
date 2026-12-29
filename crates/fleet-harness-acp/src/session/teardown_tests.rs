use super::*;
use crate::router::{FormIngress, RawSessionUpdate};
use agent_client_protocol::{Channel, Client, TransportFrame};
use fleet_core::acp_lifecycle::NativeBinding;
use fleet_core::acp_lifecycle::NativeStore;
use fleet_core::model::HarnessKind;
use fleet_core::{OperationId, SessionId};
use fleet_harness::EventStream;
use fleet_harness::acp::AcpJournal;
use fleet_store::acp_lifecycle::{OperationChange, OperationFailure, OperationKind};
use fleet_store::{Store, StoreConfig, WriteCmd, forks};
use futures::StreamExt as _;
use serde_json::{Value, json};
use std::sync::atomic::AtomicUsize;
use std::task::Poll;

const STALL: Duration = Duration::from_secs(1);

#[tokio::test(start_paused = true)]
async fn open_succeeds_when_session_new_replies_after_twelve_seconds() {
    use tracing_subscriber::{Layer as _, layer::SubscriberExt as _};

    let layer = tracing_subscriber::fmt::layer()
        .with_writer(|| {
            let _ = futures::FutureExt::now_or_never(tokio::time::advance(Duration::from_secs(9)));
            std::io::sink()
        })
        .with_filter(tracing_subscriber::filter::filter_fn(|meta| {
            meta.name() == "acp_open_step"
        }));
    tempfile::keep_log_lines();
    let _trace = tracing::subscriber::set_default(tracing_subscriber::registry().with(layer));
    let (conn, mut peer) =
        connect_prompt_peer(Connection::in_memory(crate::DEFAULT_STALL_TIMEOUT)).await;
    let tuning = Tuning {
        new_session_timeout: Duration::from_secs(120),
        compact_timeout: STALL,
        cancel_grace: STALL,
        close_timeout: STALL,
        emit_replay: false,
    };
    let spec = SessionSpec::new(SessionId::new(), HarnessKind::Acp, std::env::temp_dir());
    let (sink, _events) = fleet_harness::sink::channel(8);
    let open = open_test_session(Slot::in_memory(conn), spec, sink, tuning, None);
    let reply = async {
        let request = peer.recv().await;
        assert_eq!(request["method"], "session/new");
        tokio::time::sleep(Duration::from_secs(12)).await;
        peer.send(
            json!({"jsonrpc":"2.0","id":request["id"],"result":{"sessionId":"synthetic-session"}}),
        )
        .await;
    };
    let started = Instant::now();
    let (result, ()) = Box::pin(tokio::time::timeout(Duration::from_secs(25), async {
        tokio::join!(open, reply)
    }))
    .await
    .expect("open and peer finish within 25 seconds");
    assert!(result.is_ok(), "open succeeds with a 12 s reply");
    assert!(started.elapsed() >= Duration::from_secs(21));
}

#[tokio::test(start_paused = true)]
async fn an_open_that_the_caller_cancels_logs_one_cancelled_step() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .with_writer(log.reopen().unwrap())
        .finish();
    tempfile::keep_log_lines();
    let _trace = tracing::subscriber::set_default(subscriber);
    let (conn, mut peer) = connect_prompt_peer(Connection::in_memory(STALL)).await;
    let tuning = Tuning {
        new_session_timeout: STALL * 4,
        compact_timeout: STALL,
        cancel_grace: STALL,
        close_timeout: STALL,
        emit_replay: false,
    };
    let spec = SessionSpec::new(SessionId::new(), HarnessKind::Acp, std::env::temp_dir());
    let (sink, _events) = fleet_harness::sink::channel(8);
    let open = open_test_session(Slot::in_memory(conn), spec, sink, tuning, None);
    let (result, request) =
        Box::pin(async { tokio::join!(tokio::time::timeout(STALL * 2, open), peer.recv()) }).await;
    assert_eq!(request["method"], "session/new");
    assert!(result.is_err(), "the caller deadline expires");

    let events: Vec<Value> = std::fs::read_to_string(log.path())
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .filter(|event: &Value| event["fields"]["step"] == "session/new")
        .collect();
    assert_eq!(events.len(), 1, "one started New step is logged");
    assert_eq!(events[0]["fields"]["outcome"], "cancelled");

    for (outer, cancel_ms) in [(2, 2500), (6, 4500)] {
        let (conn, mut peer) = connect_prompt_peer(Connection::in_memory(STALL)).await;
        let mut spec = SessionSpec::new(SessionId::new(), HarnessKind::Acp, std::env::temp_dir());
        spec.select = Some(Box::new(SelectChoice {
            id: "other".into(),
            value: "tiny".into(),
        }));
        spec.reasoning_effort = Some("high".into());
        let (sink, _events) = fleet_harness::sink::channel(8);
        let slot = Slot::in_memory(Arc::clone(&conn));
        let open = open_test_session(slot, spec, sink, tuning, None);
        let deadline = Instant::now() + Duration::from_millis(cancel_ms);
        let reply = async {
            let new = peer.recv().await;
            assert_eq!(new["method"], "session/new");
            tokio::time::sleep(STALL).await;
            peer.send(json!({"jsonrpc":"2.0", "id":new["id"], "result":{
                "sessionId":"synthetic-session", "configOptions":[
                    {"id":"other", "name":"Other", "type":"select", "category":"model",
                     "currentValue":"large", "options":[{"value":"tiny", "name":"Tiny"}]},
                    {"id":"effort", "name":"Effort", "type":"select", "category":"thought_level",
                     "currentValue":"low", "options":[{"value":"high", "name":"High"}]}
                ]
            }}))
            .await;
            let request = peer.recv().await;
            assert_eq!(request["method"], "session/set_config_option");
            assert_eq!(request["params"]["configId"], "effort");
            let Ok(line) = tokio::time::timeout_at(deadline, peer.input.next_line()).await else {
                panic!("missing config cancel");
            };
            let cancel: Value = serde_json::from_str(&line.unwrap().unwrap()).unwrap();
            assert_eq!(cancel["method"], "$/cancel_request");
            assert_eq!(cancel["params"]["requestId"], request["id"]);
        };
        let bounded = tokio::time::timeout(STALL * outer, open);
        let (result, ()) = Box::pin(async { tokio::join!(bounded, reply) }).await;
        assert_eq!(result.is_err(), outer == 2);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn final_select_reply_is_applied_before_a_later_config_update() {
    use tokio::io::AsyncWriteExt as _;

    let (gate, update) = std::sync::mpsc::sync_channel(0);
    let mut agent = AcpAgentConfig::new("synthetic-agent", "unused");
    agent.config_values_gate = Some(Arc::new(move |locked| gate.send(locked).unwrap()));
    let conn = Connection::in_memory_with_config(STALL, agent);
    let (conn, mut peer) = connect_prompt_peer(conn).await;
    let up = conn.wait_ready().await.unwrap();
    let slot = Slot::in_memory(Arc::clone(&conn));
    let (launch, _) = launch_in_mode(up.cx.clone(), conn, false, PermissionMode::Ask);
    let mut spec = SessionSpec::new(SessionId::new(), HarnessKind::Acp, std::env::temp_dir());
    spec.select = serde_json::from_value(json!({"id":"other","value":"tiny"})).unwrap();
    let (sink, _events) = fleet_harness::sink::channel(8);
    let open = tokio::spawn(open_test_session(slot, spec, sink, launch.tuning, None));
    let mut options = json!([
        {"id":"model","name":"Model","type":"select","category":"model","currentValue":"fast","options":[{"value":"fast","name":"Fast"},{"value":"slow","name":"Slow"}]},
        {"id":"effort","name":"Effort","type":"select","category":"thought_level","currentValue":"low","options":[{"value":"low","name":"Low"},{"value":"high","name":"High"}]},
        {"id":"other","name":"Other","type":"select","category":"model","currentValue":"large","options":[{"value":"large","name":"Large"},{"value":"tiny","name":"Tiny"}]}
    ]);
    let new = peer.recv().await;
    assert_eq!(new["method"], "session/new");
    let id = "synthetic-session";
    let result = json!({"sessionId":id,"configOptions":options});
    peer.send(json!({"jsonrpc":"2.0","id":new["id"],"result":result}))
        .await;
    let request = peer.recv().await;
    assert_eq!(request["method"], "session/set_config_option");
    assert_eq!(request["params"]["configId"], "other");
    assert_eq!(request["params"]["value"], "tiny");
    options[2]["currentValue"] = json!("tiny");
    let reply = json!({"jsonrpc":"2.0","id":request["id"],"result":{"configOptions":options}});
    options[0]["currentValue"] = json!("slow");
    let notice = json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":id,
        "update":{"sessionUpdate":"config_option_update","configOptions":options}}});
    let frames = format!("{reply}\n{notice}\n");
    peer.output.write_all(frames.as_bytes()).await.unwrap();
    assert!(update.recv_timeout(STALL).unwrap());
    let session = open.await.unwrap().unwrap();
    let options = session.shared.options.lock();
    assert_eq!(current_of(&options.values, Named::Model), Some("slow"));
}

async fn test_slot(
    pool: &crate::pool::Pool,
    conn: &Connection,
    mode: PermissionMode,
    native: Option<&str>,
) -> Result<Slot, HarnessError> {
    pool.acquire(crate::pool::Placement {
        agent: &conn.agent,
        routed: false,
        mode,
        env: Vec::new(),
        inherited: crate::env::InheritedEnv::Vars(Vec::new()),
        plugins: None,
        native,
        deadline: Instant::now() + STALL,
        model_choice: None,
    })
    .await
}

async fn attach_with_blocked_output(launch: &Launch, pool: &crate::pool::Pool) -> Arc<AcpSession> {
    assert!(launch.sink.try_send(HarnessEvent::Exited { error: None }));
    let end = Instant::now() + launch.conn.router.stall_timeout();
    let staging = launch.conn.router.begin_new(end, None).await.unwrap();
    launch
        .conn
        .router
        .route_update(
            "synthetic-session",
            json!({
                "sessionUpdate":"available_commands_update", "availableCommands":[]
            }),
        )
        .await;
    let session = attach_on_pool(launch, pool, None).await;
    staging.finish(end).await.unwrap();
    session
}

async fn attach_on_pool(
    launch: &Launch,
    pool: &crate::pool::Pool,
    journal: Option<BoundJournal>,
) -> Arc<AcpSession> {
    let slot = test_slot(pool, &launch.conn, PermissionMode::Ask, None)
        .await
        .unwrap();
    let (inbox, rx) = mpsc::channel(SESSION_INBOX);
    launch
        .attach_owned(
            &acp::SessionId::new("synthetic-session"),
            slot,
            &inbox,
            rx,
            false,
            Attachment {
                journal,
                ..Attachment::default()
            },
        )
        .unwrap()
}

fn other_key(conn: &Connection) -> Arc<Connection> {
    let mut other = Connection::in_memory(STALL);
    let inner = Arc::get_mut(&mut other).unwrap();
    inner.id = conn.id + 1;
    inner.key = crate::pool::PoolKey::new(
        &conn.agent,
        PermissionMode::Plan,
        &[],
        &crate::env::InheritedEnv::Vars(Vec::new()),
    );
    other
}

#[tokio::test(start_paused = true)]
async fn r2_queued_stop_owns_the_native_id_through_stalled_close_settlement() {
    overlapping_stop(false).await;
}

#[tokio::test(start_paused = true)]
async fn refused_stop_settles_after_the_stalled_close_and_allows_continue() {
    overlapping_stop(true).await;
}

async fn overlapping_stop(refuse_at_cap: bool) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let (to_agent, agent_in) = tokio::io::duplex(4096);
    let (from_agent, mut agent_out) = tokio::io::duplex(4096);
    let (conn, serve) = crate::connection::tests::serve_in_memory(STALL, to_agent, from_agent);
    let pool = crate::pool::Pool::with_test_connection(Arc::clone(&conn));
    let (other, other_serve, done) = other_stream(&pool, &conn);
    let mut lines = BufReader::new(agent_in).lines();
    let peer = async {
        let mut read = async || -> Value {
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap()
        };
        let mut send = async |frame: Value| {
            agent_out
                .write_all(format!("{frame}\n").as_bytes())
                .await
                .unwrap();
        };
        let init = read().await;
        send(json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1}})).await;
        let up = conn.wait_ready().await.unwrap();
        let (launch, mut events) =
            launch_in_mode(up.cx.clone(), Arc::clone(&conn), true, PermissionMode::Ask);
        let session = attach_with_blocked_output(&launch, &pool).await;
        let claim = || {
            test_slot(
                &pool,
                &conn,
                PermissionMode::Plan,
                Some("synthetic-session"),
            )
        };
        let token = session.shared.route_token.load(Ordering::Acquire);
        let stalled = if refuse_at_cap {
            let reservation = conn
                .router
                .reserve_stalled_close("synthetic-session", token)
                .unwrap();
            let shared = Arc::clone(&session.shared);
            tokio::spawn(async move {
                assert!(
                    shared
                        .close_remote(Instant::now() + STALL * 2, reservation)
                        .await
                );
            })
        } else {
            session.close(CloseMode::Stop).await.unwrap();
            session.shared.start_stalled_close(token).unwrap()
        };
        let stalled_request = read().await;
        assert_eq!(stalled_request["method"], "session/close");
        if refuse_at_cap {
            session.close(CloseMode::Stop).await.unwrap();
            assert!(session.shared.turns.lock().stop_reservation.is_some());
            session.shared.close_and_cancel();
        }
        send(json!({"jsonrpc":"2.0","id":stalled_request["id"],"result":{}})).await;
        stalled.await.unwrap();
        assert!(!session.tx.is_closed(), "Stop must still be queued");
        assert!(conn.permission_claims.attached("synthetic-session"));
        assert!(matches!(claim().await, Err(HarnessError::Busy)));

        if refuse_at_cap {
            conn.permission_claims.fill_outbound_for_test();
        }
        events.recv().await.unwrap();
        assert!(matches!(
            events.recv().await,
            Some(HarnessEvent::Commands(_))
        ));
        if refuse_at_cap {
            assert!(matches!(
                events.recv().await,
                Some(HarnessEvent::UnconfirmedExit { .. })
            ));
            assert!(futures::poll!(std::pin::pin!(read())).is_pending());
        } else {
            let explicit_request = read().await;
            assert_eq!(explicit_request["method"], "session/close");
            assert_ne!(explicit_request["id"], stalled_request["id"]);
            assert!(matches!(claim().await, Err(HarnessError::Busy)));
            send(json!({"jsonrpc":"2.0","id":explicit_request["id"],"result":{}})).await;
            assert!(matches!(
                events.recv().await,
                Some(HarnessEvent::Exited { error: None })
            ));
        }
        assert!(!conn.permission_claims.attached("synthetic-session"));
        let slot = claim().await.unwrap();
        assert_eq!(slot.connection().id, other.id);
        continue_on_other_key(slot, launch.tuning, other_serve, done).await;
        agent_out.shutdown().await.unwrap();
    };
    let (result, ()) =
        tokio::time::timeout(STALL * 5, Box::pin(async { tokio::join!(serve, peer) }))
            .await
            .unwrap();
    result.unwrap();
}

fn other_stream(
    pool: &crate::pool::Pool,
    conn: &Connection,
) -> (Arc<Connection>, BoxFuture<'static, ()>, oneshot::Sender<()>) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let (to_agent, other_input) = tokio::io::duplex(4096);
    let (from_agent, mut other_output) = tokio::io::duplex(4096);
    let (other, serve) =
        crate::connection::tests::serve_in_memory_on(other_key(conn), STALL, to_agent, from_agent);
    pool.add_test_connection(Arc::clone(&other));
    let (done, resumed) = oneshot::channel();
    (
        other,
        Box::pin(async move {
            let (served, ()) = tokio::join!(serve, async move {
                let mut lines = BufReader::new(other_input).lines();
                for (method, result) in [
                    (
                        "initialize",
                        json!({"protocolVersion":1, "agentCapabilities":{"loadSession":true}}),
                    ),
                    (
                        "session/load",
                        json!({"modes":{"currentModeId":"plan", "availableModes":[{"id":"plan","name":"Plan"}]}}),
                    ),
                ] {
                    let frame: Value =
                        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                    assert_eq!(frame["method"], method);
                    if method == "session/load" {
                        assert_eq!(frame["params"]["sessionId"], "synthetic-session");
                    }
                    let reply = json!({"jsonrpc":"2.0","id":frame["id"],"result":result});
                    other_output
                        .write_all(format!("{reply}\n").as_bytes())
                        .await
                        .unwrap();
                }
                resumed.await.unwrap();
                other_output.shutdown().await.unwrap();
            });
            served.unwrap();
        }),
        done,
    )
}

async fn continue_on_other_key(
    slot: Slot,
    tuning: Tuning,
    serve: BoxFuture<'static, ()>,
    done: oneshot::Sender<()>,
) {
    let open_session = async {
        let mut spec = SessionSpec::new(
            fleet_core::SessionId::new(),
            fleet_core::model::HarnessKind::Acp,
            std::env::temp_dir(),
        );
        spec.permission_mode = PermissionMode::Plan;
        spec.resume = Some(NativeRef {
            id: Some("synthetic-session".into()),
            extra: Value::Null,
        });
        let (sink, _events) = fleet_harness::sink::channel(8);
        let resumed = open_test_session(slot, spec, sink, tuning, None)
            .await
            .unwrap();
        assert_eq!(
            resumed.native_ref().id.as_deref(),
            Some("synthetic-session")
        );
        done.send(()).unwrap();
    };
    tokio::join!(open_session, serve);
}

#[tokio::test(start_paused = true)]
async fn r2_stalled_output_without_native_close_releases_only_its_id() {
    let (client, mut agent) = Channel::duplex();
    let connected = Client.v1().connect_with(client, async move |cx| {
        let conn = Connection::in_memory(STALL);
        let pool = crate::pool::Pool::with_test_connection(Arc::clone(&conn));
        let (other, serve, done) = other_stream(&pool, &conn);
        let (launch, _blocked_events) =
            launch_in_mode(cx, Arc::clone(&conn), false, PermissionMode::Ask);
        let session = attach_with_blocked_output(&launch, &pool).await;
        let (sibling, mut inbox) = mpsc::channel(1);
        conn.router
            .register("sibling", sibling, Arc::new(|| {}), Arc::new(|| {}))
            .unwrap();
        let claim = || {
            test_slot(
                &pool,
                &conn,
                PermissionMode::Plan,
                Some("synthetic-session"),
            )
        };
        assert!(matches!(claim().await, Err(HarnessError::Busy)));
        tokio::task::yield_now().await;
        conn.router.overflowed_updates(
            "synthetic-session",
            session.shared.route_token.load(Ordering::Acquire),
        );
        let continue_session = async {
            session.tx.closed().await;
            let slot = claim().await.unwrap();
            assert_eq!(slot.connection().id, other.id);
            continue_on_other_key(slot, launch.tuning, serve, done).await;
        };
        Box::pin(tokio::time::timeout(STALL, continue_session))
            .await
            .expect("stall must release the claim without waiting on the full sink");
        conn.router
            .route_update("sibling", json!({"ok": true}))
            .await;
        assert!(
            matches!(inbox.recv().await, Some(Inbound::Update(update)) if update["ok"] == true)
        );
        assert!(conn.permission_claims.attached("sibling"));
        assert!(futures::poll!(agent.rx.next()).is_pending());
        Ok(agent)
    });
    tokio::time::timeout(STALL * 3, connected)
        .await
        .unwrap()
        .unwrap();
}

fn attach(cx: Cx, conn: Arc<Connection>, close: bool) -> (Arc<AcpSession>, EventStream) {
    attach_in_mode(cx, conn, close, PermissionMode::Ask)
}

pub(crate) fn attach_in_mode(
    cx: Cx,
    conn: Arc<Connection>,
    close: bool,
    created_mode: PermissionMode,
) -> (Arc<AcpSession>, EventStream) {
    let (launch, events) = launch_in_mode(cx, conn, close, created_mode);
    (try_attach(&launch).unwrap(), events)
}

fn launch_in_mode(
    cx: Cx,
    conn: Arc<Connection>,
    close: bool,
    created_mode: PermissionMode,
) -> (Launch, EventStream) {
    let (sink, events) = fleet_harness::sink::channel(1);
    let mut caps = conn.caps_now().unwrap_or_default();
    caps.close = close;
    let launch = Launch {
        owner: fleet_core::SessionId::new(),
        build_check: None,
        open_check: None,
        authority: None,
        cx,
        agent: Arc::clone(&conn.agent),
        conn,
        caps,
        sink,
        created_mode,
        tuning: Tuning {
            new_session_timeout: STALL,
            compact_timeout: STALL,
            cancel_grace: STALL,
            close_timeout: STALL * 2,
            emit_replay: false,
        },
    };
    (launch, events)
}

fn try_attach(launch: &Launch) -> Result<Arc<AcpSession>, HarnessError> {
    attach_claim(launch, None)
}

fn attach_claim(launch: &Launch, claim: Option<Claim>) -> Result<Arc<AcpSession>, HarnessError> {
    let (inbox, rx) = mpsc::channel(SESSION_INBOX);
    launch.attach_owned(
        &acp::SessionId::new("synthetic-session"),
        Slot::in_memory(Arc::clone(&launch.conn)),
        &inbox,
        rx,
        false,
        Attachment {
            claim,
            ..Attachment::default()
        },
    )
}

async fn peer_message(agent: &mut Channel, method: &str) -> Value {
    let Some(TransportFrame::Single(message)) = agent.rx.next().await else {
        panic!("expected {method} request");
    };
    let message = serde_json::to_value(message).unwrap();
    assert_eq!(message["method"], method);
    assert_eq!(message["params"]["sessionId"], "synthetic-session");
    message["id"].clone()
}

struct PromptPeer {
    input: tokio::io::Lines<tokio::io::BufReader<tokio::io::DuplexStream>>,
    output: tokio::io::DuplexStream,
    wire: tokio::task::JoinHandle<Result<(), agent_client_protocol::Error>>,
}

impl PromptPeer {
    async fn recv(&mut self) -> Value {
        let line = tokio::time::timeout(STALL, self.input.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        serde_json::from_str(&line).unwrap()
    }

    async fn send(&mut self, frame: Value) {
        use tokio::io::AsyncWriteExt as _;
        self.output
            .write_all(format!("{frame}\n").as_bytes())
            .await
            .unwrap();
    }

    async fn drain(&mut self, session: &AcpSession) -> Vec<Value> {
        session
            .shared
            .cx
            .send_notification(CancelNotification::new(acp::SessionId::new(
                "synthetic-agent",
            )))
            .unwrap();
        let mut prompts = Vec::new();
        loop {
            let frame = self.recv().await;
            if frame["method"] == "session/cancel"
                && frame["params"]["sessionId"] == "synthetic-agent"
            {
                return prompts;
            }
            if frame["method"] == "session/prompt" {
                prompts.push(frame["id"].clone());
            }
        }
    }
}

async fn connect_prompt_peer(conn: Arc<Connection>) -> (Arc<Connection>, PromptPeer) {
    use tokio::io::{AsyncBufReadExt as _, BufReader};

    let (to_agent, peer_in) = tokio::io::duplex(4096);
    let (from_agent, peer_out) = tokio::io::duplex(4096);
    let budget = conn.router.stall_timeout();
    let (conn, serve) =
        crate::connection::tests::serve_in_memory_on(conn, budget, to_agent, from_agent);
    let mut peer = PromptPeer {
        input: BufReader::new(peer_in).lines(),
        output: peer_out,
        wire: tokio::spawn(serve),
    };
    let init = peer.recv().await;
    assert_eq!(init["method"], "initialize");
    let caps = conn.agent.env.iter().find(|(key, _)| key == "MOCK_CAPS");
    let caps: Value = serde_json::from_str(caps.map_or("{}", |(_, value)| value)).unwrap();
    peer.send(json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1,"agentCapabilities":caps}}))
        .await;
    (conn, peer)
}

async fn prompt_fixture() -> (Arc<AcpSession>, EventStream, PromptPeer) {
    prompt_fixture_on(Connection::in_memory(STALL)).await
}

async fn prompt_fixture_on(conn: Arc<Connection>) -> (Arc<AcpSession>, EventStream, PromptPeer) {
    let (conn, peer) = connect_prompt_peer(conn).await;
    let up = conn.wait_ready().await.unwrap();
    let (session, events) = attach(up.cx.clone(), Arc::clone(&conn), false);
    session.shared.ready.store(true, Ordering::Release);
    (session, events, peer)
}

#[tokio::test(start_paused = true)]
async fn close_after_prompt_permit_before_registration_is_not_dispatched() {
    let (conn, _peer) = connect_prompt_peer(Connection::in_memory(STALL)).await;
    let up = conn.wait_ready().await.unwrap();
    let (mut launch, _events) = launch_in_mode(up.cx.clone(), conn, false, PermissionMode::Ask);
    let handle = Arc::new(Mutex::new(std::sync::Weak::<AcpSession>::new()));
    launch.build_check = Some(Arc::new({
        let handle = Arc::clone(&handle);
        move || {
            let session = handle.lock().upgrade().unwrap();
            assert_eq!(session.tx.capacity(), SESSION_INBOX - 1);
            session.shared.accept_close(CloseMode::Park, &session.tx);
            Ok(())
        }
    }));
    let session = try_attach(&launch).unwrap();
    session.shared.ready.store(true, Ordering::Release);
    *handle.lock() = Arc::downgrade(&session);
    let sequence = session.shared.turns.lock().next_sequence;
    let input = TurnInput::text("mail");
    let closed_unsent = |result: Result<(), HarnessError>| {
        assert!(
            matches!(result, Err(HarnessError::NotDispatched(cause)) if matches!(*cause, HarnessError::Closed))
        );
    };
    closed_unsent(session.start_turn(TurnId::new(), input.clone()).await);
    closed_unsent(session.preflight_turn(&input));
    assert_eq!(session.shared.turns.lock().next_sequence, sequence);
    assert!(
        !session
            .shared
            .conn
            .prompts
            .pending(&session.shared.acp_id.0)
    );
}

#[tokio::test(start_paused = true)]
async fn cancelled_prompt_error_is_uncertain_before_and_after_the_local_end() {
    for late in [false, true] {
        let (session, mut events, mut peer) = prompt_fixture().await;
        let echo = ItemId::new();
        let mut input = TurnInput::text("mail");
        input.meta.set_echo(echo);
        let turn = TurnId::new();
        session.start_turn(turn, input).await.unwrap();
        let prompt = peer.recv().await;
        assert_eq!(prompt["method"], "session/prompt");
        session.interrupt().await.unwrap();
        assert_eq!(peer.recv().await["method"], "session/cancel");
        let next = if late {
            loop {
                let event = tokio::time::timeout(STALL * 2, events.recv())
                    .await
                    .unwrap()
                    .unwrap();
                if matches!(event, HarnessEvent::LocalTurnEnd { turn: ended, outcome: TurnOutcome::Interrupted, .. } if ended == turn)
                {
                    break;
                }
            }
            let next_echo = ItemId::new();
            let mut next = TurnInput::text("next prompt");
            next.meta.set_echo(next_echo);
            session.start_turn(TurnId::new(), next).await.unwrap();
            Some((peer.recv().await, next_echo))
        } else {
            None
        };
        peer.send(json!({"jsonrpc":"2.0","id":prompt["id"],"error":{"code":-32603,"message":"cancelled"}})).await;
        loop {
            let event = tokio::time::timeout(STALL, events.recv())
                .await
                .unwrap()
                .unwrap();
            match event {
                HarnessEvent::InputDeliveryUnknown {
                    echo: settled,
                    cancelled: true,
                } => {
                    assert_eq!(settled, echo);
                    break;
                }
                HarnessEvent::InputSettled { .. } => panic!("cancellation does not prove refusal"),
                _ => {}
            }
        }
        if let Some((next, next_echo)) = next {
            peer.send(json!({"jsonrpc":"2.0","id":next["id"],"error":{"code":-32603,"message":"refused"}})).await;
            loop {
                let event = tokio::time::timeout(STALL, events.recv())
                    .await
                    .unwrap()
                    .unwrap();
                match event {
                    HarnessEvent::InputSettled { echo, item: None } if echo == next_echo => break,
                    HarnessEvent::InputDeliveryUnknown { .. } => {
                        panic!("the next prompt was not cancelled")
                    }
                    _ => {}
                }
            }
        } else {
            assert!(matches!(
                tokio::time::timeout(STALL, events.recv()).await.unwrap(),
                Some(HarnessEvent::Event(EventKind::TurnEnded { turn: ended, outcome: TurnOutcome::Interrupted, .. })) if ended == turn
            ));
        }
    }
}

/// The daemon sends an input again only when it was not taken.
#[tokio::test(start_paused = true)]
async fn an_error_answer_is_a_refusal_only_before_any_work() {
    let update = |update: Value| {
        Some(json!({"jsonrpc":"2.0","method":"session/update",
            "params":{"sessionId":"synthetic-session","update":update}}))
    };
    let usage = json!({"sessionUpdate":"usage_update","used":1,"size":2});
    let text = json!({"type":"text","text":"on it"});
    let text = json!({"sessionUpdate":"agent_message_chunk","content":text});
    let tool = json!({"sessionUpdate":"tool_call","toolCallId":"call","title":"run"});
    let ask = json!({"jsonrpc":"2.0","id":91,"method":"session/request_permission",
        "params":{"sessionId":"synthetic-session","toolCall":{"toolCallId":"call","title":"run"},
            "options":[{"optionId":"yes","name":"Yes","kind":"allow_once"}]}});
    let form = json!({"jsonrpc":"2.0","id":92,"method":"elicitation/create",
        "params":{"sessionId":"synthetic-session","mode":"form","message":"Question",
            "requestedSchema":{"type":"object","properties":{"text":{"type":"string"}}}}});
    let next = async |events: &mut EventStream| {
        let event = tokio::time::timeout(STALL, events.recv()).await;
        event.unwrap().unwrap()
    };
    for (work, code, taken) in [
        (None, -32603, false),
        (None, -32000, false),
        (update(usage), -32603, false),
        (update(text.clone()), -32603, true),
        (update(text), -32000, true),
        (update(tool), -32603, true),
        (Some(ask), -32603, true),
        (Some(form), -32603, true),
    ] {
        let case = format!("{work:?} {code}");
        let mut agent = AcpAgentConfig::new("synthetic-agent", "unused");
        agent.elicitation_form = true;
        let conn = Connection::in_memory_with_config(STALL, agent);
        let (session, mut events, mut peer) = prompt_fixture_on(conn).await;
        let echo = ItemId::new();
        let mut input = TurnInput::text("mail");
        input.meta.set_echo(echo);
        session.start_turn(TurnId::new(), input).await.unwrap();
        let prompt = peer.recv().await["id"].clone();
        if let Some(work) = work {
            let asks = work["id"].is_number();
            peer.send(work).await;
            if asks {
                // A form has its own worker: the session shows it before the error comes.
                let shown = |event: HarnessEvent| {
                    matches!(
                        event,
                        HarnessEvent::Event(EventKind::ApprovalRequested { .. })
                    )
                };
                while !shown(next(&mut events).await) {}
            }
        }
        let error = json!({"code":code,"message":"failed"});
        peer.send(json!({"jsonrpc":"2.0","id":prompt,"error":error}))
            .await;
        let settled = loop {
            if let HarnessEvent::InputSettled { echo, item } = next(&mut events).await {
                break (echo, item);
            }
        };
        assert_eq!(settled, (echo, taken.then_some(echo)), "{case}");
    }
}

fn hold_prompt(
    session: &AcpSession,
    admission: bool,
) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
    let bridge = session.shared.conn.publications.as_ref().unwrap();
    let (entered, wait) = oneshot::channel();
    let (release, held) = oneshot::channel();
    let gate = if admission {
        &bridge.prompt_admission_gate
    } else {
        &bridge.prompt_enqueue_gate
    };
    *gate.lock() = Some((entered, held));
    (wait, release)
}

const STEER_CAP: &str = r#"{"_meta":{"fleet":{"steer":true}}}"#;

async fn steer_fixture(
    caps: &str,
    legacy: bool,
) -> (Arc<AcpSession>, EventStream, PromptPeer, TurnId, Value) {
    steer_fixture_in(caps, legacy, false, PermissionMode::Ask).await
}

async fn steer_fixture_in(
    caps: &str,
    legacy: bool,
    close: bool,
    mode: PermissionMode,
) -> (Arc<AcpSession>, EventStream, PromptPeer, TurnId, Value) {
    let mut agent = AcpAgentConfig::new("synthetic-agent", "unused")
        .env("MOCK_CAPS", caps)
        .with_test_request_window(16, 64 * 1024);
    agent.steer_by_prompt = legacy;
    let (conn, mut peer) =
        connect_prompt_peer(Connection::in_memory_with_config(STALL, agent)).await;
    let up = conn.wait_ready().await.unwrap();
    let (mut launch, _) = launch_in_mode(up.cx.clone(), conn, close, mode);
    let (sink, events) = fleet_harness::sink::channel(8);
    launch.sink = sink;
    let session = try_attach(&launch).unwrap();
    session.shared.ready.store(true, Ordering::Release);
    let turn = TurnId::new();
    let start = session.start_turn(turn, TurnInput::text("start"));
    start.await.unwrap();
    let id = peer.recv().await["id"].clone();
    (session, events, peer, turn, id)
}

#[tokio::test(start_paused = true)]
async fn acp_steer_keeps_permission_order() {
    let (session, mut events, mut peer, ..) =
        steer_fixture_in(STEER_CAP, false, false, PermissionMode::FullAccess).await;
    for _ in 0..2 {
        events.recv().await.unwrap();
    }
    peer.send(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"synthetic-session","update":{"sessionUpdate":"tool_call","toolCallId":"test-edit","title":"Edit","kind":"edit","status":"pending"}}})).await;
    events.recv().await.unwrap();
    let (entered, observing) = oneshot::channel();
    let (release, blocked) = oneshot::channel();
    session
        .tx
        .send(Inbound::Cmd(Cmd::ApprovalTrace {
            observe: Box::new(move |_, _| entered.send(()).unwrap()),
            release: Some(blocked),
        }))
        .await
        .unwrap();
    observing.await.unwrap();
    let mut steer = session.steer(TurnInput::text("guidance"));
    let _ = futures::poll!(&mut steer);
    let steer_id = peer.recv().await["id"].clone();
    let capacity = session.tx.capacity();
    peer.send(json!({"jsonrpc":"2.0","id":91,"method":"session/request_permission","params":{"sessionId":"synthetic-session","toolCall":{"toolCallId":"test-edit","title":"Edit","kind":"edit","locations":[{"path":"/work/test.txt"}]},"options":[{"optionId":"allow","name":"Allow","kind":"allow_once"}]}})).await;
    peer.send(json!({"jsonrpc":"2.0","id":steer_id,"result":{"stopReason":"end_turn","_meta":{"fleet":{"steerAccepted":true}}}})).await;
    peer.send(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"synthetic-session","update":{"sessionUpdate":"available_commands_update","availableCommands":[]}}})).await;
    tokio::time::timeout(STALL, async {
        while session.tx.capacity() > capacity - 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    release.send(()).unwrap();
    let outcome = loop {
        tokio::select! {
            frame = peer.recv() => break frame["result"]["outcome"]["outcome"].clone(),
            event = events.recv() => { event.unwrap(); }
        }
    };
    assert_eq!(outcome, "cancelled", "unexpected approval decision");
    steer.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn acp_stop_confirms_native_close_with_pending_input() {
    close_with_steer_receipt(CloseMode::Stop, None).await;
}

#[tokio::test(start_paused = true)]
async fn acp_steer_receipt_settles_across_close() {
    use CloseMode::{Park, Stop};
    for (mode, first) in [(Stop, true), (Stop, false), (Park, false)] {
        close_with_steer_receipt(mode, Some(first)).await;
    }
}

async fn close_with_steer_receipt(mode: CloseMode, receipt_first: Option<bool>) {
    use HarnessEvent::{Event, Exited, UnconfirmedExit};
    let (session, mut events, mut peer, _, orig) =
        steer_fixture_in(STEER_CAP, false, true, PermissionMode::Ask).await;
    let mut steer = session.steer(TurnInput::text("guidance"));
    assert!(futures::poll!(&mut steer).is_pending());
    let id = peer.recv().await["id"].clone();
    let ack = json!({"jsonrpc":"2.0","id":id,"result":{"stopReason":"end_turn","_meta":{"fleet":{"steerAccepted":true}}}});
    if let Some(first) = receipt_first {
        peer.send(json!({"jsonrpc":"2.0","id":orig,"result":{"stopReason":"end_turn"}}))
            .await;
        for _ in 0..2 {
            events.recv().await.unwrap();
        }
        let end = events.recv().await.unwrap();
        assert!(matches!(end, Event(EventKind::TurnEnded { .. })));
        if first {
            peer.send(ack.clone()).await;
            (&mut steer).await.unwrap();
            let item = events.recv().await.unwrap();
            assert!(matches!(item, Event(EventKind::ItemUpserted { .. })));
        }
    }
    session.close(mode).await.unwrap();
    let mut close = Value::Null;
    if mode == CloseMode::Stop {
        while close["method"] != "session/close" {
            close = peer.recv().await;
        }
    } else {
        assert!(matches!(events.recv().await, Some(UnconfirmedExit { .. })));
    }
    if receipt_first == Some(false) {
        peer.send(ack).await;
        tokio::time::sleep(STALL / 10).await;
        let pending = session.shared.conn.prompts.pending("synthetic-session");
        assert!(!pending, "receipt left the prompt key pending");
    }
    if mode == CloseMode::Park {
        assert!(events.try_recv().is_none(), "late receipt emitted an event");
        return;
    }
    peer.send(json!({"jsonrpc":"2.0","id":close["id"],"result":{}}))
        .await;
    while let Some(event) = events.recv().await {
        if matches!(event, Exited { error: None }) {
            return;
        }
        assert_ne!(receipt_first, Some(false), "late receipt emitted {event:?}");
    }
    panic!("native close did not publish exit");
}

#[tokio::test(start_paused = true)]
async fn acp_steer_stores_input_after_link_loss() {
    use HarnessEvent::{Event, Exited, InputSettled, UnconfirmedExit};

    let (session, mut events, mut peer, ..) = steer_fixture(STEER_CAP, false).await;
    for _ in 0..2 {
        events.recv().await.unwrap();
    }
    let echo = ItemId::new();
    let mut input = TurnInput::text("guidance");
    input.meta.set_echo(echo);
    let mut steer = session.steer(input);
    assert!(futures::poll!(&mut steer).is_pending());
    let id = peer.recv().await["id"].clone();
    let sink = &session.shared.sink;
    let native = session.shared.native_ref();
    while sink.try_send(HarnessEvent::NativeRef(native.clone())) {}
    peer.send(json!({"jsonrpc":"2.0","id":id,"result":{"stopReason":"end_turn","_meta":{"fleet":{"steerAccepted":true}}}})).await;
    steer.await.unwrap();
    session.shared.conn.lose_in_memory(Lost::Shutdown);
    let proof = async {
        session.tx.closed().await;
        let mut published = false;
        let mut settled = Vec::new();
        while let Some(event) = events.recv().await {
            match event {
                Event(EventKind::ItemUpserted { item }) => published |= item.id == echo,
                InputSettled { echo, item } => settled.push((echo, item)),
                Exited { .. } | UnconfirmedExit { .. } => break,
                _ => {}
            }
        }
        (published, settled)
    };
    let received = tokio::time::timeout(STALL * 2, proof).await.ok();
    let expected = Some((true, vec![(echo, Some(echo))]));
    assert_eq!(
        received, expected,
        "accepted input was not published after link loss"
    );
}

#[tokio::test(start_paused = true)]
async fn acp_send_resumes_after_cancel_grace() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter("off,fleet_harness_acp=warn")
        .with_writer(log.reopen().unwrap())
        .finish();
    tempfile::keep_log_lines();
    let _trace = tracing::subscriber::set_default(subscriber);
    let (session, mut events, _peer, ..) = steer_fixture(STEER_CAP, false).await;
    session.interrupt().await.unwrap();
    while !matches!(
        events.recv().await.unwrap(),
        HarnessEvent::LocalTurnEnd { .. }
    ) {}
    let input = TurnInput::text("next");
    let next = session.start_turn(TurnId::new(), input).await;
    assert!(next.is_ok(), "ordinary send: {next:?}");

    // The log does not hold the agent's session id.
    let shared = &session.shared;
    let (stalled, _) = watch::channel(false);
    stall_action(shared, stalled)(shared.route_token.load(Ordering::Acquire));
    let log = std::fs::read_to_string(log.path()).unwrap();
    assert!(log.contains("session input backlog"), "{log}");
    assert!(!log.contains("synthetic-session"), "{log}");
}

#[tokio::test(start_paused = true)]
async fn acp_steer_keeps_interrupt_outcome() {
    let (session, mut events, mut peer, _, orig) = steer_fixture(STEER_CAP, false).await;
    let mut steer = session.steer(TurnInput::text("guidance"));
    let _ = futures::poll!(&mut steer);
    peer.recv().await;
    session.interrupt().await.unwrap();
    peer.send(json!({"jsonrpc":"2.0","id":orig,"result":{"stopReason":"end_turn"}}))
        .await;
    let outcome = loop {
        let event = events.recv().await.unwrap();
        if let HarnessEvent::Event(EventKind::TurnEnded { outcome, .. }) = event {
            break outcome;
        }
    };
    assert_eq!(outcome, TurnOutcome::Interrupted);
}

#[tokio::test(start_paused = true)]
async fn acp_steer_requires_live_capability_and_exact_receipt() {
    use HarnessError::{Protocol, Unavailable, Unsupported};
    for caps in [
        "{}",
        r#"{"_meta":{"fleet":{"steer":false}}}"#,
        r#"{"_meta":{"fleet":{"steer":"true"}}}"#,
    ] {
        let (session, _events, mut peer, ..) = steer_fixture(caps, false).await;
        let result = session.steer(TurnInput::text("steer")).await;
        assert!(matches!(result, Err(Unsupported(_))));
        assert_eq!(peer.drain(&session).await, [] as [Value; 0]);
    }
    for (marker, code, reason) in [
        (json!(true), 0, ""),
        (json!(null), 0, ""),
        (json!("true"), 0, ""),
        (json!(true), -32000, "late"),
        (json!(true), -32000, "cancelled"),
        (json!(true), -32000, "full"),
        (json!(true), -32000, "not_started"),
        (json!(true), -32000, "other"),
        (json!(false), -32000, "late"),
        (json!(true), -32001, "late"),
    ] {
        let (session, _events, mut peer, _, orig) = steer_fixture(STEER_CAP, false).await;
        let mut steer = session.steer(TurnInput::text("steer"));
        assert!(futures::poll!(&mut steer).is_pending());
        let frame = peer.recv().await;
        let id = &frame["id"];
        assert_eq!(frame["method"], "session/prompt");
        assert_eq!(frame["params"]["_meta"]["fleet"]["steer"], true);
        assert_ne!(id, &orig);
        peer.send(json!({"jsonrpc":"2.0","id":"wrong","result":{"stopReason":"end_turn","_meta":{"fleet":{"steerAccepted":true}}}})).await;
        let reply = if marker.is_null() {
            json!({"jsonrpc":"2.0","id":id,"result":{"stopReason":"end_turn"}})
        } else if code == 0 {
            json!({"jsonrpc":"2.0","id":id,"result":{"stopReason":"end_turn","_meta":{"fleet":{"steerAccepted":marker}}}})
        } else {
            json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":"refused","data":{"_meta":{"fleet":{"steerRefused":marker,"reason":reason}}}}})
        };
        peer.send(reply).await;
        let outcome = steer.await;
        match (code, marker.as_bool(), reason) {
            (0, Some(true), _) => outcome.unwrap(),
            (-32000, Some(true), "late" | "cancelled" | "full" | "not_started") => {
                assert!(matches!(outcome, Err(Unavailable(_))));
            }
            _ => assert!(matches!(outcome, Err(Protocol(_))), "{outcome:?}"),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn acp_steer_advertisement_enables_one_dispatch() {
    let (session, _events, mut peer, _, orig) = steer_fixture(STEER_CAP, true).await;
    // The session, not the driver, advertises live steering.
    assert!(!capabilities_for(&session.shared.agent, Some(&session.shared.caps)).steer_mid_turn);
    let mut first = session.steer(TurnInput::text("first"));
    assert!(futures::poll!(&mut first).is_pending());
    let frame = peer.recv().await;
    assert_eq!(frame["params"]["_meta"]["fleet"]["steer"], true);
    assert_ne!(frame["id"], orig);
    peer.send(json!({"jsonrpc":"2.0","id":frame["id"],"result":{"stopReason":"end_turn","_meta":{"fleet":{"steerAccepted":true}}}})).await;
    first.await.unwrap();
    let mut second = session.steer(TurnInput::text("second"));
    let outcome = futures::poll!(&mut second);
    assert!(
        peer.drain(&session).await.is_empty(),
        "second steer reached writer"
    );
    let outcome = match outcome {
        Poll::Ready(outcome) => outcome,
        Poll::Pending => second.await,
    };
    assert!(matches!(outcome, Err(HarnessError::NotDispatched(_))));
}

#[tokio::test(start_paused = true)]
async fn acp_steer_rechecks_the_turn_at_writer_commit() {
    let (session, _events, mut peer, _, orig) = steer_fixture(STEER_CAP, false).await;
    let (entered, release) = hold_prompt(&session, false);
    let mut steer = session.steer(TurnInput::text("steer"));
    let _ = futures::poll!(&mut steer);
    tokio::time::timeout(STALL, entered).await.unwrap().unwrap();
    let (resume_actor, hold_actor) = oneshot::channel();
    session
        .tx
        .try_send(Inbound::Cmd(Cmd::ApprovalTrace {
            observe: Box::new(|_, _| {}),
            release: Some(hold_actor),
        }))
        .unwrap();
    let bridge = session.shared.conn.publications.as_ref().unwrap();
    let waiting = &bridge.pause_sdk_until_response;
    waiting.store(true, Ordering::Release);
    peer.send(json!({"jsonrpc":"2.0","id":orig,"result":{"stopReason":"end_turn"}}))
        .await;
    for _ in 0..100 {
        if !waiting.load(Ordering::Acquire) {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        !waiting.load(Ordering::Acquire),
        "ingress did not claim the original reply"
    );
    assert!(session.shared.turns.lock().active.is_some());
    release.send(()).unwrap();
    let frames = peer.drain(&session).await;
    assert!(frames.is_empty(), "late steer reached writer");
    assert!(matches!(steer.await, Err(HarnessError::NotDispatched(_))));
    resume_actor.send(()).unwrap();
}

#[tokio::test(start_paused = true)]
async fn acp_steer_ends_turn_once_and_drains_pending_replies() {
    for steer_first in [true, false] {
        let (session, mut events, mut peer, turn, orig) = steer_fixture(STEER_CAP, false).await;
        for _ in 0..2 {
            tokio::time::timeout(STALL, events.recv())
                .await
                .unwrap()
                .unwrap();
        }
        let mut steer = session.steer(TurnInput::text("steer"));
        let _ = futures::poll!(&mut steer);
        let id = peer.recv().await["id"].clone();
        let ack = json!({"jsonrpc":"2.0","id":id,"result":{"stopReason":"end_turn","_meta":{"fleet":{"steerAccepted":true}},"usage":{"inputTokens":9,"outputTokens":1,"totalTokens":10}}});
        if steer_first {
            peer.send(ack.clone()).await;
            (&mut steer).await.unwrap();
            let event = tokio::time::timeout(STALL, events.recv()).await.unwrap();
            assert!(
                matches!(event, Some(HarnessEvent::Event(EventKind::ItemUpserted { item })) if item.turn == Some(turn)),
                "the steer reply ended the original turn"
            );
        }
        let done = json!({"jsonrpc":"2.0","id":orig,"result":{"stopReason":"end_turn","usage":{"inputTokens":1,"outputTokens":1,"totalTokens":2}}});
        peer.send(done).await;
        let end = tokio::time::timeout(STALL, events.recv()).await.unwrap();
        assert!(
            matches!(end, Some(HarnessEvent::Event(EventKind::TurnEnded { turn: ended, usage: Some(usage), .. })) if ended == turn && usage.input_tokens == 1)
        );
        let next = TurnId::new();
        let start = || session.start_turn(next, TurnInput::text("next"));
        if !steer_first {
            let result = start().await;
            assert!(
                matches!(result, Err(HarnessError::Busy)),
                "next prompt passed undrained steer: {result:?}"
            );
            peer.send(ack.clone()).await;
            steer.await.unwrap();
            let event = tokio::time::timeout(STALL, events.recv()).await.unwrap();
            assert!(
                matches!(event, Some(HarnessEvent::Event(EventKind::ItemUpserted { item })) if item.turn == Some(turn))
            );
        }
        start().await.unwrap();
        let next_id = peer.recv().await["id"].clone();
        peer.send(ack).await;
        let started = tokio::time::timeout(STALL, events.recv()).await.unwrap();
        assert!(
            matches!(started, Some(HarnessEvent::Event(EventKind::TurnStarted { turn, .. })) if turn == next)
        );
        peer.send(json!({"jsonrpc":"2.0","id":next_id,"result":{"stopReason":"end_turn"}}))
            .await;
        tokio::time::timeout(STALL, events.recv())
            .await
            .unwrap()
            .unwrap();
        let end = tokio::time::timeout(STALL, events.recv()).await.unwrap();
        assert!(
            matches!(end, Some(HarnessEvent::Event(EventKind::TurnEnded { turn, .. })) if turn == next)
        );
    }
}

#[cfg(not(debug_assertions))]
#[tokio::test(start_paused = true)]
async fn acp_legacy_steer_is_unsupported_in_a_release_build() {
    let (session, _events, mut peer, ..) = steer_fixture("{}", true).await;
    let mut steer = std::pin::pin!(session.steer(TurnInput::text("steer")));
    assert!(matches!(
        futures::poll!(&mut steer),
        std::task::Poll::Ready(Err(HarnessError::Unsupported("steer")))
    ));
    assert_eq!(peer.drain(&session).await, [] as [Value; 0]);
}

#[tokio::test(start_paused = true)]
async fn acp_unsupported_steer_skips_the_model_guard() {
    let mut agent = AcpAgentConfig::new("synthetic-agent", "unused");
    agent.require_model = true;
    let (conn, _peer) = connect_prompt_peer(Connection::in_memory_with_config(STALL, agent)).await;
    let up = conn.wait_ready().await.unwrap();
    let (session, _events) = attach(up.cx.clone(), conn, false);
    let result = session.steer_checked(TurnInput::text("steer"), None).await;
    assert!(
        matches!(result, Err(HarnessError::Unsupported("steer"))),
        "{result:?}"
    );
    assert!(session.shared.urgent.lock().is_empty());
}

#[tokio::test(start_paused = true)]
async fn acp_steer_unknown_delivery_does_not_retry() {
    use HarnessError::{Protocol, Timeout};
    for eof in [false, true] {
        let (session, _events, mut peer, ..) = steer_fixture(STEER_CAP, false).await;
        let mut steer = session.steer(TurnInput::text("steer"));
        assert!(futures::poll!(&mut steer).is_pending());
        assert_eq!(peer.drain(&session).await.len(), 1);
        if eof {
            drop(peer.output);
            assert!(
                matches!(steer.await, Err(Protocol(message)) if message.contains("delivery unknown"))
            );
            assert_eq!(peer.input.next_line().await.unwrap(), None);
        } else {
            assert!(matches!(steer.await, Err(Timeout(_))));
            assert_eq!(peer.drain(&session).await, [] as [Value; 0]);
        }
    }
}

async fn compact_fixture() -> (Arc<AcpSession>, EventStream, PromptPeer) {
    let mut agent = AcpAgentConfig::new("synthetic-agent", "unused");
    agent.compact_by_command = true;
    let mut conn = Connection::in_memory_with_config(STALL, agent);
    Arc::get_mut(&mut conn).unwrap().prompts = crate::guard::ProcessPrompts::new(true);
    let (conn, peer) = connect_prompt_peer(conn).await;
    let up = conn.wait_ready().await.unwrap();
    let (session, mut events) = attach(up.cx.clone(), Arc::clone(&conn), false);
    session.shared.ready.store(true, Ordering::Release);
    conn.router
        .route_update(
            "synthetic-session",
            json!({"sessionUpdate":"available_commands_update",
                "availableCommands":[{"name":"compact","description":"Compact"}]}),
        )
        .await;
    assert!(matches!(
        events.recv().await,
        Some(HarnessEvent::Commands(_))
    ));
    (session, events, peer)
}

#[tokio::test(start_paused = true)]
async fn compact_ack_follows_prompt_registration_and_enqueue() {
    let (session, _events, mut peer) = compact_fixture().await;
    let (admission, admit) = hold_prompt(&session, true);
    let (writer, enqueue) = hold_prompt(&session, false);
    let mut compact = Box::pin(session.compact(TurnId::new(), None));
    assert!(futures::poll!(&mut compact).is_pending());
    tokio::time::timeout(STALL, admission)
        .await
        .unwrap()
        .unwrap();
    assert!(futures::poll!(&mut compact).is_pending());
    admit.send(()).unwrap();
    tokio::time::timeout(STALL, writer).await.unwrap().unwrap();
    assert!(futures::poll!(&mut compact).is_pending());
    let shared = &session.shared;
    assert!(shared.conn.prompts.pending(&shared.acp_id.0));
    enqueue.send(()).unwrap();
    compact.await.unwrap();
    assert_eq!(peer.drain(&session).await.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn abandoned_compact_before_enqueue_leaves_next_compact_available() {
    let (session, _events, mut peer) = compact_fixture().await;
    let (writer, enqueue) = hold_prompt(&session, false);
    let mut compact = Box::pin(session.compact(TurnId::new(), None));
    assert!(futures::poll!(&mut compact).is_pending());
    tokio::time::timeout(STALL, writer).await.unwrap().unwrap();
    let shared = &session.shared;
    assert!(shared.conn.prompts.pending(&shared.acp_id.0));
    drop(compact);
    enqueue.send(()).unwrap();
    assert_eq!(peer.drain(&session).await.len(), 0);
    assert!(!shared.conn.prompts.pending(&shared.acp_id.0));
    session.compact(TurnId::new(), None).await.unwrap();
    assert_eq!(peer.drain(&session).await.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn compact_timeout_cancels_while_event_sink_is_full() {
    let (session, _events, mut peer) = compact_fixture().await;
    let (writer, enqueue) = hold_prompt(&session, false);
    let mut compact = Box::pin(session.compact(TurnId::new(), None));
    assert!(futures::poll!(&mut compact).is_pending());
    tokio::time::timeout(STALL, writer).await.unwrap().unwrap();
    let shared = &session.shared;
    assert!(shared.sink.try_send(HarnessEvent::Event(notice_event(
        Severity::Info,
        "test_sink_full",
        "Test occupied the sink",
    ))));
    assert!(
        session
            .tx
            .try_send(Inbound::Update(
                json!({"sessionUpdate":"available_commands_update",
                "availableCommands":[{"name":"compact","description":"Compact"}]})
            ))
            .is_ok()
    );
    enqueue.send(()).unwrap();
    compact.await.unwrap();
    let prompt = peer.recv().await;
    assert_eq!(prompt["method"], "session/prompt");
    assert_eq!(prompt["params"]["prompt"][0]["text"], "/compact");

    tokio::time::advance(STALL).await;
    let line = tokio::time::timeout(STALL / 4, peer.input.next_line())
        .await
        .expect("missing session/cancel while the event sink is full")
        .unwrap()
        .unwrap();
    let cancel: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(cancel["method"], "session/cancel");
    assert_eq!(cancel["params"]["sessionId"], "synthetic-session");
    assert!(shared.turns.lock().active.is_none());
    assert!(!shared.turn_reserved.load(Ordering::Acquire));
}

async fn prompt_events(events: &mut EventStream, turn: TurnId, echo: ItemId) {
    let mut started = false;
    let mut settled = false;
    loop {
        match tokio::time::timeout(STALL, events.recv())
            .await
            .unwrap()
            .unwrap()
        {
            HarnessEvent::Event(EventKind::TurnStarted { turn: actual, .. }) => {
                assert_eq!(actual, turn);
                assert!(!started);
                started = true;
            }
            HarnessEvent::InputSettled { echo: actual, .. } => {
                assert_eq!(actual, echo);
                assert!(!settled);
                settled = true;
            }
            HarnessEvent::Event(EventKind::TurnEnded { turn: actual, .. }) => {
                assert_eq!(actual, turn);
                assert!(started && settled);
                return;
            }
            _ => {}
        }
    }
}

#[tokio::test(start_paused = true)]
async fn checked_start_requires_current_authority() {
    let (session, mut events, mut peer) = prompt_fixture().await;
    let counter = Arc::new(AtomicU64::new(0));
    let stale = AuthorityEpoch::now(Arc::clone(&counter));
    counter.fetch_add(1, Ordering::SeqCst);
    assert!(matches!(
        session
            .start_turn_checked(TurnId::new(), TurnInput::text("unused"), Some(stale))
            .await,
        Err(HarnessError::AuthorityChanged)
    ));

    let (entered, release) = hold_prompt(&session, false);
    let mut start = Box::pin(session.start_turn_checked(
        TurnId::new(),
        TurnInput::text("unused"),
        Some(AuthorityEpoch::now(Arc::clone(&counter))),
    ));
    let submitted = futures::poll!(&mut start);
    tokio::time::timeout(STALL, entered).await.unwrap().unwrap();
    counter.fetch_add(1, Ordering::SeqCst);
    release.send(()).unwrap();
    let ids = peer.drain(&session).await;
    assert_eq!(ids.len(), 0);
    assert!(submitted.is_pending());
    assert!(matches!(start.await, Err(HarnessError::AuthorityChanged)));
    assert!(events.try_recv().is_none());

    let turn = TurnId::new();
    let echo = ItemId::new();
    let mut input = TurnInput::text("unused");
    input.meta.set_echo(echo);
    session
        .start_turn_checked(turn, input, Some(AuthorityEpoch::now(counter)))
        .await
        .unwrap();
    let ids = peer.drain(&session).await;
    assert_eq!(ids.len(), 1);
    peer.send(json!({"jsonrpc":"2.0","id":ids[0],"result":{"stopReason":"end_turn"}}))
        .await;
    prompt_events(&mut events, turn, echo).await;
}

#[tokio::test(start_paused = true)]
async fn blocked_writer_admission_reports_launch_cancellation() {
    let (session, mut events, mut peer) = prompt_fixture().await;
    let (entered, release) = hold_prompt(&session, false);
    let cancel = LaunchCancellation::new(CancellationToken::new());
    let deadline = Instant::now() + CONFIRM_BUDGET;
    let mut start = Box::pin(session.start_launch_turn(
        TurnId::new(),
        TurnInput::text("unused"),
        None,
        None,
        &cancel,
    ));
    assert!(futures::poll!(&mut start).is_pending());
    tokio::time::timeout(STALL, entered).await.unwrap().unwrap();
    cancel.cancel();
    let result = start.await;
    assert!(
        matches!(&result, Err(HarnessError::NotDispatched(cause)) if matches!(**cause, HarnessError::LaunchCancelled)),
        "{result:?}"
    );
    assert!(Instant::now() < deadline);
    tokio::time::advance(CONFIRM_BUDGET).await;
    release.send(()).unwrap();
    assert_eq!(peer.drain(&session).await, [] as [serde_json::Value; 0]);
    assert!(events.try_recv().is_none());
}

#[tokio::test(start_paused = true)]
async fn connection_loss_settles_a_staged_checked_start_before_drain() {
    const LOSS: &str = "Synthetic loss";
    for cancelled in [false, true] {
        let (session, mut events, _peer) = prompt_fixture().await;
        let (entered, release) = hold_prompt(&session, false);
        let cancel = LaunchCancellation::new(CancellationToken::new());
        let mut start = Box::pin(session.start_launch_turn(
            TurnId::new(),
            TurnInput::text("unused"),
            None,
            None,
            &cancel,
        ));
        assert!(futures::poll!(&mut start).is_pending());
        tokio::time::timeout(STALL, entered).await.unwrap().unwrap();
        if cancelled {
            cancel.cancel();
        }
        session
            .shared
            .conn
            .lose_in_memory(Lost::Crashed(LOSS.into()));
        let exit = tokio::time::timeout(STALL / 2, events.recv()).await;
        assert!(
            matches!(&exit, Ok(Some(HarnessEvent::UnconfirmedExit { error })) if error.as_deref() == Some(LOSS)),
            "{exit:?}"
        );
        assert!(matches!(
            futures::poll!(&mut start),
            Poll::Ready(Err(HarnessError::NotDispatched(error)))
                if matches!((error.as_ref(), cancelled),
                    (HarnessError::Closed, false) | (HarnessError::LaunchCancelled, true))
        ));
        let _ = release.send(());
    }
}

#[tokio::test(start_paused = true)]
async fn local_close_settles_a_staged_checked_start_before_drain() {
    for (mode, cancelled) in [(CloseMode::Stop, false), (CloseMode::Park, true)] {
        let (session, mut events, mut peer) = prompt_fixture().await;
        let (entered, release) = hold_prompt(&session, false);
        let cancel = LaunchCancellation::new(CancellationToken::new());
        let mut start = Box::pin(session.start_launch_turn(
            TurnId::new(),
            TurnInput::text("unused"),
            None,
            None,
            &cancel,
        ));
        assert!(futures::poll!(&mut start).is_pending());
        tokio::time::timeout(STALL, entered).await.unwrap().unwrap();
        if cancelled {
            cancel.cancel();
        }
        session.close(mode).await.unwrap();
        let exit = tokio::time::timeout(STALL / 2, events.recv()).await;
        assert!(
            matches!(
                exit,
                Ok(Some(
                    HarnessEvent::Exited { error: None }
                        | HarnessEvent::UnconfirmedExit { error: None }
                ))
            ),
            "{exit:?}"
        );
        let result = futures::poll!(&mut start);
        assert!(
            matches!(&result, Poll::Ready(Err(HarnessError::NotDispatched(cause))) if matches!((cause.as_ref(), cancelled), (HarnessError::Closed, false) | (HarnessError::LaunchCancelled, true))),
            "{result:?}"
        );
        release.send(()).unwrap();
        assert_eq!(peer.drain(&session).await, [] as [Value; 0]);
    }
}

#[tokio::test(start_paused = true)]
async fn checked_start_reports_cancellation_at_writer_commit_for_closed_session() {
    let (session, _, mut peer) = prompt_fixture().await;
    let (entered, release) = hold_prompt(&session, false);
    let cancel = LaunchCancellation::new(CancellationToken::new());
    let mut start = Box::pin(session.start_launch_turn(
        TurnId::new(),
        TurnInput::text("unused"),
        None,
        None,
        &cancel,
    ));
    assert!(futures::poll!(&mut start).is_pending());
    tokio::time::timeout(STALL, entered).await.unwrap().unwrap();
    cancel.cancel();
    session.shared.closing.store(true, Ordering::Release);
    release.send(()).unwrap();
    assert_eq!(peer.drain(&session).await, [] as [serde_json::Value; 0]);
    let result = start.await;
    assert!(
        matches!(&result, Err(HarnessError::NotDispatched(cause)) if matches!(**cause, HarnessError::LaunchCancelled)),
        "{result:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn saturated_prompt_admission_reports_launch_cancellation() {
    let (session, mut events, mut peer) = prompt_fixture().await;
    let (entered, release) = hold_prompt(&session, true);
    let cancel = LaunchCancellation::new(CancellationToken::new());
    let mut start = Box::pin(session.start_launch_turn(
        TurnId::new(),
        TurnInput::text("unused"),
        None,
        None,
        &cancel,
    ));
    assert!(futures::poll!(&mut start).is_pending());
    tokio::time::timeout(STALL, entered).await.unwrap().unwrap();
    session
        .shared
        .conn
        .permission_claims
        .fill_outbound_for_test();
    cancel.cancel();
    release.send(()).unwrap();
    assert_eq!(peer.drain(&session).await, [] as [Value; 0]);
    let result = start.await;
    assert!(
        matches!(&result, Err(HarnessError::NotDispatched(cause)) if matches!(**cause, HarnessError::LaunchCancelled)),
        "{result:?}"
    );
    assert!(events.try_recv().is_none());
}

thread_local! {
    static EXPIRE_PROMPT_AT_ENQUEUE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(super) fn expire_prompt_at_enqueue() {
    if EXPIRE_PROMPT_AT_ENQUEUE.with(|expire| expire.replace(false)) {
        let deadline = Instant::now() + CONFIRM_BUDGET;
        let _ = futures::FutureExt::now_or_never(tokio::time::advance(CONFIRM_BUDGET));
        assert!(Instant::now() >= deadline);
    }
}

#[tokio::test(start_paused = true)]
async fn checked_start_refuses_a_deadline_that_expires_during_commit() {
    let (session, mut events, mut peer) = prompt_fixture().await;
    let (entered, release) = hold_prompt(&session, false);
    let mut start = Box::pin(session.start_turn(TurnId::new(), TurnInput::text("unused")));
    assert!(futures::poll!(&mut start).is_pending());
    tokio::time::timeout(STALL, entered).await.unwrap().unwrap();
    EXPIRE_PROMPT_AT_ENQUEUE.with(|expire| expire.set(true));
    release.send(()).unwrap();
    assert_eq!(peer.drain(&session).await, [] as [Value; 0]);
    let result = start.await;
    assert!(
        matches!(&result, Err(HarnessError::NotDispatched(cause)) if matches!(**cause, HarnessError::Timeout(_))),
        "{result:?}"
    );
    assert!(events.try_recv().is_none());
}

#[tokio::test(start_paused = true)]
async fn abandoned_checked_start_never_reaches_the_fifo() {
    let (session, mut events, mut peer) = prompt_fixture().await;
    let (entered, release) = hold_prompt(&session, false);
    let mut start = Box::pin(session.start_turn(TurnId::new(), TurnInput::text("unused")));
    let _ = futures::poll!(&mut start);
    tokio::time::timeout(STALL, entered).await.unwrap().unwrap();
    drop(start);
    release.send(()).unwrap();
    let ids = peer.drain(&session).await;
    assert_eq!(ids.len(), 0);
    let ledger = &session.shared.conn.prompts;
    assert!(!ledger.pending(&session.shared.acp_id.0));
    assert!(events.try_recv().is_none());

    let turn = TurnId::new();
    let echo = ItemId::new();
    let mut input = TurnInput::text("unused");
    input.meta.set_echo(echo);
    session.start_turn(turn, input).await.unwrap();
    let ids = peer.drain(&session).await;
    assert_eq!(ids.len(), 1);
    assert!(ledger.pending(&session.shared.acp_id.0));
    peer.send(json!({"jsonrpc":"2.0","id":ids[0],"result":{"stopReason":"end_turn"}}))
        .await;
    prompt_events(&mut events, turn, echo).await;
    assert!(!ledger.pending(&session.shared.acp_id.0));
}

#[tokio::test(start_paused = true)]
async fn local_prompt_refusal_does_not_settle_input_or_end_the_turn() {
    let (session, mut events, mut peer) = prompt_fixture().await;
    let (entered, release) = hold_prompt(&session, true);
    let mut input = TurnInput::text("unused");
    input.meta.set_echo(ItemId::new());
    let mut start = Box::pin(session.start_turn(TurnId::new(), input));
    let submitted = futures::poll!(&mut start);
    tokio::time::timeout(STALL, entered).await.unwrap().unwrap();
    session
        .shared
        .conn
        .permission_claims
        .fill_outbound_for_test();
    release.send(()).unwrap();
    assert_eq!(peer.drain(&session).await.len(), 0);
    let result = match submitted {
        Poll::Ready(result) => result,
        Poll::Pending => start.await,
    };
    assert!(matches!(result, Err(HarnessError::NotDispatched(_))));
    assert!(
        !session
            .shared
            .conn
            .prompts
            .pending(&session.shared.acp_id.0)
    );
    assert!(events.try_recv().is_none());

    let (session, mut events, mut peer) = prompt_fixture().await;
    let turn = TurnId::new();
    let echo = ItemId::new();
    let mut input = TurnInput::text("unused");
    input.meta.set_echo(echo);
    session.start_turn(turn, input).await.unwrap();
    let ids = peer.drain(&session).await;
    assert_eq!(ids.len(), 1);
    peer.send(json!({"jsonrpc":"2.0","id":ids[0],"error":{"code":-32603,"message":"unused"}}))
        .await;
    prompt_events(&mut events, turn, echo).await;
}

#[tokio::test(start_paused = true)]
async fn sdk_drop_keeps_an_unanswered_setting_fenced() {
    let mut agent = AcpAgentConfig::new("synthetic-agent", "unused");
    agent.require_model = true;
    let conn = Connection::in_memory_with_config(STALL, agent);
    let fence = Arc::clone(&conn.settings_fence);
    let (client, mut peer) = Channel::duplex();
    let connected = Client.v1().connect_with(client, async move |cx| {
        let (session, _events) = attach(cx, conn, false);
        let choice = ModelChoice {
            config_id: "model".into(),
            value: "smart".into(),
            is_current: false,
        };
        let _ = session.request(Named::Model, &choice).await;
        Ok(())
    });
    tokio::select! {
        _ = connected => panic!("connection ended before the request"),
        request = tokio::time::timeout(STALL, peer_message(&mut peer, "session/set_config_option")) => {
            request.unwrap();
        }
    }
    tokio::time::timeout(STALL, fence.settled("synthetic-session"))
        .await
        .unwrap();
    assert!(fence.unsettled("synthetic-session"), "lost setting fence");
}

#[tokio::test(start_paused = true)]
async fn writer_refusal_clears_only_its_turn_model_registration() {
    let mut agent = AcpAgentConfig::new("synthetic-agent", "unused");
    agent.require_model = true;
    let (conn, mut peer) =
        connect_prompt_peer(Connection::in_memory_with_config(STALL, agent)).await;
    let up = conn.wait_ready().await.unwrap();
    let (session, _events) = attach(up.cx.clone(), conn, false);
    session.shared.ready.store(true, Ordering::Release);
    let choices = vec![
        SessionConfigOption::select(
            "model",
            "model",
            "unused",
            vec![acp::SessionConfigSelectOption::new("unused", "unused")],
        )
        .category(SessionConfigOptionCategory::Model),
    ];
    {
        let mut options = session.shared.options.lock();
        options.want_model = Some("unused".into());
        options.replied.clone_from(&choices);
    }
    let other_turn = TurnId::new();
    let registrations = Mutex::new(HashSet::from([other_turn]));
    let counter = Arc::new(AtomicU64::new(0));
    for refuse in [true, false] {
        let turn = TurnId::new();
        let hook = |event: TurnModelEvent<'_>| {
            match event {
                TurnModelEvent::Confirmed(model) => {
                    assert_eq!(model, Some("unused"));
                    registrations.lock().insert(turn);
                }
                TurnModelEvent::DispatchFailed => {
                    registrations.lock().remove(&turn);
                }
            }
            None
        };
        let (entered, release) = hold_prompt(&session, false);
        let start = session.start_turn_with_model(
            turn,
            TurnInput::text("unused"),
            Some(AuthorityEpoch::now(Arc::clone(&counter))),
            Some(&hook),
        );
        let confirm = async {
            let setting = peer.recv().await;
            assert_eq!(setting["method"], "session/set_config_option");
            peer.send(
                json!({"jsonrpc":"2.0","id":setting["id"],"result":{"configOptions":choices}}),
            )
            .await;
            tokio::time::timeout(STALL, entered).await.unwrap().unwrap();
            assert!(registrations.lock().contains(&turn));
            if refuse {
                counter.fetch_add(1, Ordering::SeqCst);
            }
            release.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(start, confirm);
        let mut expected = HashSet::from([other_turn]);
        if refuse {
            assert!(matches!(result, Err(HarnessError::AuthorityChanged)));
        } else {
            result.unwrap();
            expected.insert(turn);
        }
        assert_eq!(*registrations.lock(), expected);
    }
}

#[tokio::test(start_paused = true)]
async fn full_prompt_publications_preserve_launch_cancellation() {
    let mut agent = AcpAgentConfig::new("synthetic-agent", "unused");
    agent.require_model = true;
    let (conn, mut peer) =
        connect_prompt_peer(Connection::in_memory_with_config(STALL, agent)).await;
    let up = conn.wait_ready().await.unwrap();
    let (session, _events) = attach(up.cx.clone(), conn, false);
    session.shared.ready.store(true, Ordering::Release);
    let choices = vec![
        SessionConfigOption::select(
            "model",
            "model",
            "unused",
            vec![acp::SessionConfigSelectOption::new("unused", "unused")],
        )
        .category(SessionConfigOptionCategory::Model),
    ];
    {
        let mut options = session.shared.options.lock();
        options.want_model = Some("unused".into());
        options.replied.clone_from(&choices);
    }
    let _tickets = session
        .shared
        .conn
        .publications
        .as_ref()
        .unwrap()
        .fill_prompt_publications_for_test();
    let cancel = LaunchCancellation::new(CancellationToken::new());
    let hook = |event: TurnModelEvent<'_>| {
        if let TurnModelEvent::Confirmed(model) = event {
            assert_eq!(model, Some("unused"));
            cancel.cancel();
        }
        None
    };
    let start = session.start_launch_turn(
        TurnId::new(),
        TurnInput::text("unused"),
        None,
        Some(&hook),
        &cancel,
    );
    let confirm = async {
        let setting = peer.recv().await;
        assert_eq!(setting["method"], "session/set_config_option");
        peer.send(json!({"jsonrpc":"2.0","id":setting["id"],"result":{"configOptions":choices}}))
            .await;
    };
    let (result, ()) = tokio::join!(start, confirm);
    assert_eq!(peer.drain(&session).await, [] as [Value; 0]);
    assert!(
        matches!(&result, Err(HarnessError::NotDispatched(cause)) if matches!(**cause, HarnessError::LaunchCancelled)),
        "{result:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn rejected_compaction_releases_the_idle_route_before_waking_the_caller() {
    use std::task::{Context, Wake, Waker};

    struct PlacementAtWake {
        router: Arc<crate::router::Router>,
        eligible: AtomicBool,
        called: tokio::sync::Notify,
    }

    impl Wake for PlacementAtWake {
        fn wake(self: Arc<Self>) {
            self.eligible
                .store(self.router.eligible(true), Ordering::Release);
            self.called.notify_one();
        }
    }

    let (client, peer) = Channel::duplex();
    Client.v1().connect_with(client, async move |cx| {
        let mut agent = AcpAgentConfig::new("synthetic-agent", "unused");
        agent.compact_by_command = true;
        let mut conn = Connection::in_memory_with_config(STALL, agent);
        Arc::get_mut(&mut conn).unwrap().prompts = crate::guard::ProcessPrompts::new(true);
        let (session, mut events) = attach(cx, Arc::clone(&conn), false);
        session.shared.ready.store(true, Ordering::Release);
        conn.router
            .route_update(
                "synthetic-session",
                json!({
                    "sessionUpdate": "available_commands_update",
                    "availableCommands": [{"name": "compact", "description": "Compact"}]
                }),
            )
            .await;
        assert!(matches!(events.recv().await, Some(HarnessEvent::Commands(_))));
        conn.prompts.sent(
            &session.shared.acp_id.0,
            crate::guard::PromptKey {
                route: session.shared.route_token.load(Ordering::Acquire),
                turn: 1,
                sequence: 1,
            },
        );
        assert!(conn.router.eligible(true));
        let at_wake = Arc::new(PlacementAtWake {
            router: Arc::clone(&conn.router),
            eligible: AtomicBool::new(false),
            called: tokio::sync::Notify::new(),
        });
        let waker = Waker::from(Arc::clone(&at_wake));
        let mut decision = Box::pin(session.compact(TurnId::new(), None));
        assert!(decision.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending());
        tokio::time::timeout(STALL, at_wake.called.notified()).await.unwrap();
        let decision = decision.await;
        conn.prompts.exited();
        assert!(matches!(decision, Err(HarnessError::Unavailable(message)) if message.contains("cancelled prompts")));
        assert!(at_wake.eligible.load(Ordering::Acquire));
        Ok(peer)
    }).await.unwrap();
}

#[tokio::test]
async fn idle_init_bookkeeping_does_not_displace_a_shared_open() {
    use std::task::{Context, Waker};

    let (conn, _peer) = connect_prompt_peer(Connection::in_memory_pooled(STALL)).await;
    let up = conn.wait_ready().await.unwrap();
    let pool = crate::pool::Pool::with_test_connection(Arc::clone(&conn));
    let (session, _events) = attach(up.cx.clone(), Arc::clone(&conn), false);
    assert!(!conn.router.eligible(true));
    assert!(matches!(
        conn.router.begin_new(Instant::now() + STALL, None).await,
        Err(HarnessError::Busy)
    ));
    session.shared.ready.store(true, Ordering::Release);
    {
        let mut turns = session.shared.turns.lock();
        turns.opening = false;
        assert!(turns.active.is_none());

        let mut placement = std::pin::pin!(test_slot(&pool, &conn, PermissionMode::Ask, None));
        let mut context = Context::from_waker(Waker::noop());
        let Poll::Ready(Ok(slot)) = placement.as_mut().poll(&mut context) else {
            panic!("idle initialization displaced the shared open");
        };
        assert!(Arc::ptr_eq(slot.connection(), &conn));
        let mut admission = std::pin::pin!(conn.router.begin_new(Instant::now() + STALL, None));
        assert!(matches!(
            admission.as_mut().poll(&mut context),
            Poll::Ready(Ok(_))
        ));
    }
    session
        .start_turn(TurnId::new(), TurnInput::text("ping"))
        .await
        .unwrap();
    assert!(!conn.router.eligible(true));
    assert!(matches!(
        conn.router.begin_new(Instant::now() + STALL, None).await,
        Err(HarnessError::Busy)
    ));
}

#[tokio::test(start_paused = true)]
async fn restore_across_connections_waits_for_the_close_outcome() {
    let (client, mut agent) = Channel::duplex();
    let connected = Client.v1().connect_with(client, async move |cx| {
        let key = NativeKey {
            namespace: Namespace {
                agent: "mock".into(),
                store: NativeStore::Primary,
            },
            native_id: "synthetic-session".into(),
        };
        let lifecycle = Arc::new(Lifecycle::default());
        let (first, mut events) = launch_in_mode(
            cx.clone(),
            Connection::in_memory(STALL),
            true,
            PermissionMode::Ask,
        );
        let (second, _events) =
            launch_in_mode(cx, Connection::in_memory(STALL), true, PermissionMode::Plan);
        let owner = attach_claim(&first, Some(lifecycle.created(key.clone()).unwrap())).unwrap();
        owner.close(CloseMode::Stop).await.unwrap();
        let close_id = peer_message(&mut agent, "session/close").await;
        let resume = lifecycle.restore(key, Instant::now() + STALL);
        tokio::pin!(resume);
        assert!(futures::poll!(resume.as_mut()).is_pending());
        send_peer_frame(&agent, json!({"jsonrpc":"2.0","id":close_id,"result":{}}));
        assert!(matches!(
            events.recv().await,
            Some(HarnessEvent::Exited { error: None })
        ));
        let replacement = attach_claim(&second, Some(resume.await.unwrap())).unwrap();
        assert_eq!(replacement.native_ref().id, owner.native_ref().id);
        Ok(agent)
    });
    tokio::time::timeout(STALL * 4, connected)
        .await
        .unwrap()
        .unwrap();
}

struct CloseJournal {
    writes: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
    attempt: Mutex<Option<OperationId>>,
    unsent: Mutex<Vec<OperationId>>,
}

#[tokio::test(start_paused = true)]
async fn shutdown_cutoff_refuses_dispatch_of_an_accepted_close() {
    let (client, mut peer) = Channel::duplex();
    let connected = Client.v1().connect_with(client, async move |cx| {
        let journal = Arc::new(CloseJournal {
            writes: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
            attempt: Mutex::new(None),
            unsent: Mutex::new(Vec::new()),
        });
        let conn = Connection::in_memory(STALL);
        let (launch, mut events) = launch_in_mode(cx, Arc::clone(&conn), true, PermissionMode::Ask);
        let key = NativeKey {
            namespace: Namespace { agent: "mock".into(), store: NativeStore::Primary },
            native_id: "synthetic-session".into(),
        };
        let (tx, rx) = mpsc::channel(SESSION_INBOX);
        let owner = launch.attach_owned(
            &acp::SessionId::new(key.native_id.as_str()), Slot::in_memory(Arc::clone(&conn)), &tx, rx, false,
            Attachment {
                journal: Some(BoundJournal { journal: journal.clone(), key, session: SessionId::new(), generation: None }),
                ..Attachment::default()
            },
        ).unwrap();
        owner.close(CloseMode::Stop).await.unwrap();
        journal.writes.acquire().await.unwrap().forget();
        conn.set_shutdown_cutoff(Instant::now());
        journal.release.add_permits(1);
        tokio::select! {
            frame = peer.rx.next() => panic!("emitted a native request after cutoff: {frame:?}"),
            event = events.recv() => assert!(matches!(event, Some(HarnessEvent::UnconfirmedExit { error: Some(_) }))),
        }
        assert_eq!(journal.unsent.lock().as_slice(), &[*journal.attempt.lock().as_ref().unwrap()]);
        assert!(owner.take_acp_exit().is_none());
        Ok(peer)
    });
    tokio::time::timeout(STALL * 4, connected)
        .await
        .unwrap()
        .unwrap();
}

#[async_trait]
impl AcpJournal for CloseJournal {
    async fn binding(&self, _session: SessionId) -> Result<Option<NativeBinding>, HarnessError> {
        panic!("close already owns the binding")
    }

    async fn publish_new(
        &self,
        _attempt: OperationId,
        _key: &NativeKey,
        _native: NativeRef,
    ) -> Result<NativeBinding, HarnessError> {
        panic!("close does not publish new sessions")
    }

    async fn begin(
        &self,
        _key: &NativeKey,
        _session: SessionId,
        _generation: Option<[u8; 16]>,
        attempt: OperationId,
        work: AcpWork,
    ) -> Result<(), HarnessError> {
        assert!(matches!(work, AcpWork::Close(_)));
        *self.attempt.lock() = Some(attempt);
        self.writes.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        Ok(())
    }

    async fn not_dispatched(
        &self,
        _key: &NativeKey,
        attempt: OperationId,
    ) -> Result<(), HarnessError> {
        self.unsent.lock().push(attempt);
        Ok(())
    }

    async fn finish_open(
        &self,
        _key: &NativeKey,
        _attempt: OperationId,
        _result: Result<(), AcpFailure>,
    ) -> Result<(), HarnessError> {
        panic!("teardown does not complete an open")
    }
}

#[tokio::test(start_paused = true)]
async fn live_close_writer_cutoff_settles_only_the_unwritten_attempt() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let (to_agent, agent_in) = tokio::io::duplex(4096);
    let (from_agent, mut agent_out) = tokio::io::duplex(4096);
    let (conn, serve) = crate::connection::tests::serve_in_memory(STALL, to_agent, from_agent);
    let peer = async {
        let mut lines = BufReader::new(agent_in).lines();
        let init: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        let initialized = json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"close":{}}}}});
        agent_out
            .write_all(format!("{initialized}\n").as_bytes())
            .await
            .unwrap();
        let up = conn.wait_ready().await.unwrap();
        let journal = Arc::new(CloseJournal {
            writes: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(1),
            attempt: Mutex::new(None),
            unsent: Mutex::new(Vec::new()),
        });
        let (launch, mut events) =
            launch_in_mode(up.cx.clone(), Arc::clone(&conn), true, PermissionMode::Ask);
        let key = NativeKey {
            namespace: Namespace {
                agent: conn.agent.id.to_string(),
                store: NativeStore::Primary,
            },
            native_id: "synthetic-session".into(),
        };
        let (tx, rx) = mpsc::channel(SESSION_INBOX);
        let owner = launch
            .attach_owned(
                &acp::SessionId::new(key.native_id.as_str()),
                Slot::in_memory(Arc::clone(&conn)),
                &tx,
                rx,
                false,
                Attachment {
                    journal: Some(BoundJournal {
                        journal: journal.clone(),
                        key,
                        session: SessionId::new(),
                        generation: None,
                    }),
                    ..Attachment::default()
                },
            )
            .unwrap();
        let (entered, at_writer) = oneshot::channel();
        let (allow, blocked) = oneshot::channel();
        *conn
            .publications
            .as_ref()
            .unwrap()
            .control_writer_gate
            .lock() = Some((entered, blocked));
        owner.close(CloseMode::Stop).await.unwrap();
        at_writer.await.unwrap();
        conn.set_shutdown_cutoff(Instant::now());
        allow.send(()).unwrap();
        tokio::select! {
            biased;
            frame = lines.next_line() => panic!("unwritten close reached the peer: {frame:?}"),
            event = events.recv() => assert!(matches!(event, Some(HarnessEvent::UnconfirmedExit { error: Some(_) }))),
        }
        assert_eq!(
            journal.unsent.lock().as_slice(),
            &[*journal.attempt.lock().as_ref().unwrap()]
        );
        assert!(owner.take_acp_exit().is_none());
        agent_out.shutdown().await.unwrap();
    };
    let (result, ()) = tokio::time::timeout(STALL * 5, async { tokio::join!(serve, peer) })
        .await
        .unwrap();
    result.unwrap();
}

#[tokio::test(start_paused = true)]
async fn accepted_stop_waits_for_a_durable_intent_and_retires_after_publication() {
    let (client, mut peer) = Channel::duplex();
    let connected = Client.v1().connect_with(client, async move |cx| {
        let journal = Arc::new(CloseJournal {
            writes: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
            attempt: Mutex::new(None),
            unsent: Mutex::new(Vec::new()),
        });
        let lifecycle = Arc::new(Lifecycle::default());
        let key = NativeKey {
            namespace: Namespace {
                agent: "mock".into(),
                store: NativeStore::Primary,
            },
            native_id: "synthetic-session".into(),
        };
        let (launch, mut events) =
            launch_in_mode(cx, Connection::in_memory(STALL), true, PermissionMode::Ask);
        let (tx, rx) = mpsc::channel(SESSION_INBOX);
        let owner = launch
            .attach_owned(
                &acp::SessionId::new(key.native_id.as_str()),
                Slot::in_memory(Arc::clone(&launch.conn)),
                &tx,
                rx,
                false,
                Attachment {
                    claim: Some(lifecycle.created(key.clone()).unwrap()),
                    journal: Some(BoundJournal {
                        journal: journal.clone(),
                        key: key.clone(),
                        session: SessionId::new(),
                        generation: Some([42; 16]),
                    }),
                    ..Attachment::default()
                },
            )
            .unwrap();
        assert!(matches!(
            futures::poll!(Box::pin(owner.close(CloseMode::Stop))),
            std::task::Poll::Ready(Ok(_))
        ));
        owner.close(CloseMode::Stop).await.unwrap();
        journal.writes.acquire().await.unwrap().forget();
        assert!(
            tokio::time::timeout(STALL / 2, peer.rx.next())
                .await
                .is_err()
        );
        journal.release.add_permits(1);
        let reply = peer_message(&mut peer, "session/close").await;
        send_peer_frame(&peer, json!({"jsonrpc":"2.0","id":reply,"result":{}}));
        assert!(matches!(
            events.recv().await,
            Some(HarnessEvent::Exited { error: None })
        ));
        let exit = owner.take_acp_exit().unwrap();
        assert!(exit.outcome.is_ok());
        let reopen = lifecycle.restore(key, Instant::now() + STALL);
        tokio::pin!(reopen);
        assert!(futures::poll!(reopen.as_mut()).is_pending());
        exit.committed.send(true).unwrap();
        assert!(reopen.await.is_ok());
        assert_eq!(journal.writes.available_permits(), 0);
        assert!(journal.unsent.lock().is_empty());
        Ok(peer)
    });
    tokio::time::timeout(STALL * 4, connected)
        .await
        .unwrap()
        .unwrap();
}

async fn watchdog_fixture(
    stall: Duration,
    hold_setting: bool,
) -> (crate::pool::Pool, Arc<AcpSession>, EventStream, PromptPeer) {
    watchdog_setup(stall, hold_setting, None).await
}

async fn watchdog_setup(
    stall: Duration,
    hold_setting: bool,
    journal: Option<BoundJournal>,
) -> (crate::pool::Pool, Arc<AcpSession>, EventStream, PromptPeer) {
    use crate::pool::Pool;
    use fleet_harness::HarnessEvent::LocalTurnEnd;

    let config = AcpAgentConfig::new(ANTIGRAVITY_ID, "unused");
    let conn = Connection::in_memory_with_config(stall, config);
    let (conn, mut peer) = connect_prompt_peer(conn).await;
    let up = conn.wait_ready().await.unwrap();
    let pool = Pool::with_test_connection(Arc::clone(&conn));
    let mode = PermissionMode::Ask;
    let cx = up.cx.clone();
    let (launch, mut events) = launch_in_mode(cx, conn, false, mode);
    let conn = &launch.conn;
    let session = attach_on_pool(&launch, &pool, journal).await;
    session.shared.ready.store(true, Ordering::Release);
    let turn = TurnId::new();
    let input = TurnInput::text("ping");
    session.start_turn(turn, input).await.unwrap();
    assert_eq!(peer.recv().await["method"], "session/prompt");
    let native = "synthetic-session";
    if hold_setting {
        conn.settings_fence.enter(native);
    }
    let update = json!({
        "sessionUpdate": "tool_call", "toolCallId": "call",
        "title": "shell", "name": "run_command",
        "status": "in_progress", "rawOutput": "started"
    });
    conn.router.route_update(native, update).await;
    let started = Instant::now();
    let local = async {
        loop {
            let event = events.recv().await.unwrap();
            if let LocalTurnEnd { turn, .. } = event {
                break turn;
            }
        }
    };
    let limit = Duration::from_hours(1);
    let ended = tokio::time::timeout(limit + STALL, local).await;
    assert_eq!(ended.unwrap(), turn);
    assert!(started.elapsed() >= limit);
    assert_eq!(peer.recv().await["method"], "session/cancel");
    (pool, session, events, peer)
}

#[tokio::test(start_paused = true)]
async fn watchdog_waits_for_reap_before_exit() {
    let (_pool, session, mut events, _peer) = watchdog_fixture(STALL, false).await;
    let conn = &session.shared.conn;
    let started = session.shared.close_started.get().unwrap();
    let held = STALL * 4;
    let early = tokio::time::timeout(held, events.recv()).await;
    assert!(early.is_err(), "watchdog published exit before reap");
    assert!(conn.is_empty() && conn.is_dead());
    assert!(conn.prompts.pending("synthetic-session"));
    conn.prompts.exited();
    let exit = events.recv().await.unwrap();
    assert!(matches!(exit, HarnessEvent::Exited { error: None }));
    assert!(started.elapsed() < held + STALL);
}

#[tokio::test(start_paused = true)]
async fn watchdog_delivers_reap_after_sink_pressure() {
    for hold in [STALL, STORE_TIMEOUT + STALL] {
        let (_pool, session, mut events, _peer) = watchdog_fixture(STALL, false).await;
        tokio::time::sleep(STALL * 4).await;
        let notice = notice_event(Severity::Info, "test_sink_full", "Test occupied the sink");
        assert!(session.shared.sink.try_send(HarnessEvent::Event(notice)));
        session.shared.conn.prompts.exited();
        tokio::time::sleep(hold).await;
        assert!(matches!(events.recv().await, Some(HarnessEvent::Event(_))));
        if hold >= STORE_TIMEOUT {
            assert_eq!(session.shared.sink.queued(), 0, "expired send held a slot");
        }
        let exit = tokio::time::timeout(STALL, events.recv()).await;
        if hold < STORE_TIMEOUT {
            assert!(
                matches!(exit, Ok(Some(HarnessEvent::Exited { error: None }))),
                "confirmed watchdog exit lost under pressure"
            );
        } else {
            assert!(exit.is_err(), "watchdog send outlived the commit window");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn watchdog_rechecks_exit_deadline_after_reserving_space() {
    for tighten_shutdown in [false, true] {
        let (_pool, session, mut events, peer) = watchdog_fixture(STALL, false).await;
        let sink = &session.shared.sink;
        let conn = &session.shared.conn;
        let notice = notice_event(Severity::Info, "test_sink_full", "Test occupied the sink");
        assert!(sink.try_send(HarnessEvent::Event(notice)));
        conn.prompts.exited();
        assert!(peer.wire.await.unwrap().is_err());

        let wait = if tighten_shutdown {
            conn.set_shutdown_cutoff(Instant::now() + STALL);
            STALL
        } else {
            STORE_TIMEOUT
        };
        let deadline = Instant::now() + wait;
        let _ = futures::FutureExt::now_or_never(tokio::time::advance(wait + STALL / 2));
        assert!(Instant::now() > deadline);
        assert!(matches!(events.try_recv(), Some(HarnessEvent::Event(_))));
        assert_eq!(sink.queued(), 1, "exit sender must own the freed slot");
        assert!(
            tokio::time::timeout(STALL, events.recv()).await.is_err(),
            "watchdog published exit after cutoff"
        );
        assert_eq!(sink.queued(), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn watchdog_observes_pool_shutdown_after_reap() {
    let (pool, session, mut events, peer) = watchdog_fixture(STALL, false).await;
    let sink = &session.shared.sink;
    let conn = &session.shared.conn;
    let notice = notice_event(Severity::Info, "test_sink_full", "Test occupied the sink");
    assert!(sink.try_send(HarnessEvent::Event(notice)));
    conn.prompts.exited();
    assert!(peer.wire.await.unwrap().is_err());
    pool.remove_test_connection(conn);

    let cutoff = Instant::now() + STALL;
    pool.begin_shutdown(cutoff);
    pool.begin_shutdown(cutoff + STORE_TIMEOUT);
    let _ = futures::FutureExt::now_or_never(tokio::time::advance(STALL * 2));
    assert!(Instant::now() > cutoff);
    assert!(matches!(events.try_recv(), Some(HarnessEvent::Event(_))));
    assert_eq!(sink.queued(), 1, "exit sender must own the freed slot");
    assert!(
        tokio::time::timeout(STALL, events.recv()).await.is_err(),
        "watchdog published exit after pool shutdown cutoff"
    );
    assert_eq!(sink.queued(), 0);
}

#[tokio::test(start_paused = true)]
async fn watchdog_ack_uses_the_remaining_commit_window() {
    let journal = BoundJournal {
        journal: Arc::new(RestoreJournal {
            detach: true,
            ..Default::default()
        }),
        key: NativeKey {
            namespace: Namespace {
                agent: ANTIGRAVITY_ID.into(),
                store: NativeStore::Primary,
            },
            native_id: "synthetic-session".into(),
        },
        session: SessionId::new(),
        generation: None,
    };
    let (_pool, session, mut events, peer) = watchdog_setup(STALL, false, Some(journal)).await;
    let notice = notice_event(Severity::Info, "test_sink_full", "Test occupied the sink");
    assert!(session.shared.sink.try_send(HarnessEvent::Event(notice)));
    session.shared.conn.prompts.exited();
    assert!(peer.wire.await.unwrap().is_err());
    let mut exit = session.take_acp_exit().unwrap();
    let deadline = Instant::from_std(exit.commit_before);
    tokio::time::advance(STALL).await;
    assert!(matches!(events.try_recv(), Some(HarnessEvent::Event(_))));
    let sent = tokio::time::timeout(STALL, events.recv()).await;
    assert!(matches!(sent, Ok(Some(HarnessEvent::Exited { .. }))));
    assert!(!exit.committed.is_closed());
    tokio::time::timeout_at(deadline + STALL / 2, exit.committed.closed())
        .await
        .expect("watchdog restarted the commit window after publication");
    assert!(Instant::now() >= deadline);
}

#[tokio::test(start_paused = true)]
async fn watchdog_caps_silent_wire_before_reap() {
    let (_pool, session, _events, mut peer) = watchdog_fixture(STALL * 30, false).await;
    let started = session.shared.close_started.get().unwrap();
    let wire = tokio::time::timeout(STALL * 11, &mut peer.wire).await;
    let result = wire.expect("silent wire consumed the reap budget").unwrap();
    assert!(result.is_err());
    assert!(started.elapsed() >= STALL * 10);
    assert!(session.shared.conn.prompts.pending("synthetic-session"));
}

#[tokio::test(start_paused = true)]
async fn watchdog_bounds_unanswered_settings_before_stop() {
    let (_pool, session, _events, _peer) = watchdog_fixture(STALL, true).await;
    let conn = &session.shared.conn;
    tokio::time::sleep(STALL / 2).await;
    assert!(conn.is_empty() && !conn.is_dead());
    tokio::time::sleep(STALL).await;
    assert!(conn.is_dead(), "unanswered settings delayed watchdog stop");
    assert!(conn.settings_fence.unsettled("synthetic-session"));
    assert!(conn.prompts.pending("synthetic-session"));
}

#[tokio::test(start_paused = true)]
async fn silent_agy_run_command_fails_turn_and_retires_route() {
    use fleet_core::event::ToolStatus;

    let limit = Duration::from_hours(1);
    let budget = STORE_TIMEOUT + STALL * 3;
    for (name, progress) in [
        ("other_tool", false),
        ("run_command", true),
        ("run_command", false),
    ] {
        let exercise = async {
            let config = AcpAgentConfig::new(ANTIGRAVITY_ID, "unused");
            let (conn, mut peer) =
                connect_prompt_peer(Connection::in_memory_with_config(STALL, config)).await;
            let up = conn.wait_ready().await.unwrap();
            let (session, mut events) = attach(up.cx.clone(), Arc::clone(&conn), false);
            session.shared.ready.store(true, Ordering::Release);
            session
                .start_turn(TurnId::new(), TurnInput::text("ping"))
                .await
                .unwrap();
            let prompt = peer.recv().await;
            assert_eq!(prompt["method"], "session/prompt");
            assert_eq!(prompt["params"]["sessionId"], "synthetic-session");
            let tool = |output| {
                conn.router.route_update(
                    "synthetic-session",
                    json!({
                        "sessionUpdate":"tool_call", "toolCallId":"call", "title":"shell",
                        "name":name, "status":"in_progress", "rawOutput":output
                    }),
                )
            };
            tool("started").await;
            while !matches!(events.recv().await.unwrap(), HarnessEvent::Event(EventKind::ItemUpserted { item })
                if matches!(&item.body, ItemBody::ToolCall(call) if call.status == ToolStatus::Running))
            {
            }
            if progress {
                tokio::time::advance(limit / 2).await;
                tool("working").await;
                assert!(matches!(
                    events.recv().await,
                    Some(HarnessEvent::Event(EventKind::ItemUpserted { .. }))
                ));
            } else if name == "run_command" {
                tokio::time::advance(Duration::from_mins(59)).await;
                conn.router
                    .route_update(
                        "synthetic-session",
                        json!({"sessionUpdate":"available_commands_update","availableCommands":[]}),
                    )
                    .await;
                assert!(matches!(
                    events.recv().await,
                    Some(HarnessEvent::Commands(_))
                ));
                tokio::time::advance(Duration::from_secs(60)).await;
            }
            if progress || name != "run_command" {
                tokio::time::advance(if progress { limit / 2 } else { limit }).await;
                assert!(tokio::time::timeout(STALL, events.recv()).await.is_err());
                assert!(!conn.is_draining());
                return;
            }
            let cancel = tokio::time::timeout(STALL / 2, peer.recv())
                .await
                .expect("silent run_command must be cancelled");
            assert_eq!(cancel["method"], "session/cancel");
            assert_eq!(cancel["params"]["sessionId"], "synthetic-session");
            assert!(
                matches!(events.recv().await, Some(HarnessEvent::Event(EventKind::ItemUpserted { item }))
                if matches!(&item.body, ItemBody::ToolCall(call) if call.status == ToolStatus::Failed))
            );
            assert!(
                matches!(events.recv().await, Some(HarnessEvent::LocalTurnEnd {
                outcome: TurnOutcome::Failed { message, retryable: false }, ..
            }) if message == "Fleet detected 60 minutes without turn progress while run_command was active. Fleet ended the turn and requested cancellation.")
            );
            let started = session.shared.close_started.get().unwrap();
            assert!(matches!(
                events.recv().await,
                Some(HarnessEvent::UnconfirmedExit { .. })
            ));
            assert!(started.elapsed() >= budget);
            assert!(conn.is_draining());
            assert!(tokio::time::timeout(STALL / 2, peer.recv()).await.is_err());
        };
        let bound = limit + budget + STALL;
        tokio::time::timeout(bound, exercise).await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn stop_waits_for_the_native_close_reply_before_exit() {
    let (client, mut agent) = Channel::duplex();
    let connected = Client.v1().connect_with(client, async move |cx| {
        let conn = Connection::in_memory(STALL);
        for token in 1..1024 {
            let id: Arc<str> = format!("prior-session-{token}").into();
            conn.permission_claims
                .register_route(Arc::clone(&id), token)
                .unwrap();
            conn.permission_claims.release_route(&id, token);
        }
        let (session, mut events) = attach(cx, Arc::clone(&conn), true);
        assert!(conn.is_draining());
        session.close(CloseMode::Stop).await.unwrap();
        let close_id = peer_message(&mut agent, "session/close").await;
        assert!(!conn.is_empty());
        assert!(conn.permission_claims.attached("synthetic-session"));
        assert!(
            tokio::time::timeout(STALL / 2, events.recv())
                .await
                .is_err(),
            "Exited must not overtake native close within the drain deadline"
        );
        send_peer_frame(&agent, json!({"jsonrpc":"2.0","id":close_id,"result":{}}));
        assert!(matches!(
            events.recv().await,
            Some(HarnessEvent::Exited { error: None })
        ));
        Ok(agent)
    });
    tokio::time::timeout(STALL * 3, connected)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn fork_records_the_child_before_returning_the_open_reply() {
    let (client, mut agent) = Channel::duplex();
    let connected = Client.v1().connect_with(client, async move |cx| {
        let (mut launch, _events) =
            launch_in_mode(cx, Connection::in_memory(STALL), true, PermissionMode::Ask);
        let (recorded, mut record) = mpsc::channel(1);
        let allow = Arc::new(tokio::sync::Semaphore::new(0));
        let ack = Arc::clone(&allow);
        launch.sink.set_fork_native_recorder(move |native| {
            let recorded = recorded.clone();
            let ack = Arc::clone(&ack);
            async move {
                recorded.send(native).await.unwrap();
                ack.acquire().await.unwrap().forget();
                Ok(())
            }
        });
        let cwd = PathBuf::from("/");
        let slot = Slot::in_memory(Arc::clone(&launch.conn));
        let end = Instant::now() + STALL * 10;
        let guard = launch.conn.router.begin_fork(end, None).await.unwrap();
        let opening = fork_session(
            &launch,
            &cwd,
            Vec::new(),
            None,
            &[],
            slot,
            ForkDispatch {
                source: "synthetic-session",
                guard: &guard,
                late: None,
                proof: Arc::default(),
            },
        );
        tokio::pin!(opening);
        assert!(futures::poll!(opening.as_mut()).is_pending());
        let fork_id = peer_message(&mut agent, "session/fork").await;
        send_peer_frame(
            &agent,
            json!({"jsonrpc":"2.0","id":fork_id,"result":{"sessionId":"synthetic-child"}}),
        );
        let native = tokio::select! {
            child = record.recv() => child.unwrap(),
            _ = &mut opening => panic!("fork advanced without recording its child"),
        };
        assert_eq!(native.id.as_deref(), Some("synthetic-child"));
        assert!(futures::poll!(opening.as_mut()).is_pending());
        allow.add_permits(1);
        assert_eq!(opening.await.unwrap().0.id.0.as_ref(), "synthetic-child");
        Ok(agent)
    });
    tokio::time::timeout(STALL * 4, connected)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn r4_overflow_uses_the_route_token_before_the_actor_observes_registration() {
    let (client, mut agent) = Channel::duplex();
    let connected = Client.v1().connect_with(client, async move |cx| {
        let conn = Connection::in_memory(STALL);
        let (session, _events) = attach(cx, Arc::clone(&conn), true);
        let token = session.shared.route_token.swap(0, Ordering::AcqRel);
        conn.router.overflowed_updates("synthetic-session", token);
        session.shared.route_token.store(token, Ordering::Release);
        let close = peer_message(&mut agent, "session/close").await;
        send_peer_frame(&agent, json!({"jsonrpc":"2.0","id":close,"result":{}}));
        Ok(agent)
    });
    tokio::time::timeout(STALL * 3, connected)
        .await
        .expect("overflow must start the native close using the registered route")
        .unwrap();
}

struct LateForkJournal {
    store: Store,
    child: SessionId,
}

#[async_trait]
impl AcpJournal for LateForkJournal {
    async fn begin_fork_discard(
        &self,
        target: &NativeKey,
        attempt: OperationId,
        dispatch: OperationId,
    ) -> Result<(), HarnessError> {
        self.store
            .write(WriteCmd::ChangeAcpForkDiscard {
                child: self.child,
                attempt,
                target: target.clone(),
                change: fleet_store::forks::AcpDiscardChange::Begin(dispatch),
            })
            .await
            .map_err(|error| HarnessError::Unavailable(error.to_string()))?;
        Ok(())
    }

    async fn binding(&self, _session: SessionId) -> Result<Option<NativeBinding>, HarnessError> {
        unreachable!("the fixture supplies the original binding")
    }

    async fn publish_new(
        &self,
        _attempt: OperationId,
        _key: &NativeKey,
        _native: NativeRef,
    ) -> Result<NativeBinding, HarnessError> {
        unreachable!("late cleanup cannot publish a session")
    }

    async fn claim_late_fork(
        &self,
        source: &NativeKey,
        attempt: OperationId,
        target: &NativeKey,
    ) -> Result<(), HarnessError> {
        self.store
            .write(WriteCmd::ClaimLateAcpFork {
                child: self.child,
                source: source.clone(),
                attempt,
                target: target.clone(),
            })
            .await
            .map_err(|error| HarnessError::Unavailable(error.to_string()))?;
        Ok(())
    }

    async fn begin(
        &self,
        key: &NativeKey,
        session: SessionId,
        generation: Option<[u8; 16]>,
        attempt: OperationId,
        work: AcpWork,
    ) -> Result<(), HarnessError> {
        assert!(matches!(work, AcpWork::Fork));
        self.store
            .write(WriteCmd::Batch(vec![
                WriteCmd::ChangeAcpOperation {
                    key: key.clone(),
                    change: OperationChange::Begin {
                        session,
                        generation,
                        attempt,
                        kind: OperationKind::Fork,
                        reply_deadline: None,
                    },
                },
                WriteCmd::ReserveAcpForkOpen {
                    child: self.child,
                    source: key.clone(),
                    attempt,
                },
            ]))
            .await
            .map_err(|error| HarnessError::Unavailable(error.to_string()))?;
        Ok(())
    }

    async fn not_dispatched(
        &self,
        _key: &NativeKey,
        _attempt: OperationId,
    ) -> Result<(), HarnessError> {
        unreachable!("the fixture dispatches the fork")
    }

    async fn finish_open(
        &self,
        key: &NativeKey,
        attempt: OperationId,
        result: Result<(), AcpFailure>,
    ) -> Result<(), HarnessError> {
        let failure = result.unwrap_err();
        self.store
            .write(WriteCmd::ChangeAcpOperation {
                key: key.clone(),
                change: OperationChange::FailOpen {
                    attempt,
                    failure: OperationFailure {
                        reason: failure.reason,
                        settled: failure.settled,
                    },
                },
            })
            .await
            .map_err(|error| HarnessError::Unavailable(error.to_string()))?;
        Ok(())
    }
}

#[tokio::test]
async fn lost_fork_reply_attempts_cleanup_when_the_child_id_arrives() {
    late_fork_reply(true).await;
}

#[tokio::test]
async fn lost_fork_reply_without_matching_reservation_is_only_evidence() {
    late_fork_reply(false).await;
}

#[tokio::test]
async fn fault_after_fork_reply_discards_the_child_before_releasing_the_source() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("fleet.db"), StoreConfig::default()).unwrap();
    let (to_agent, agent_in) = tokio::io::duplex(4096);
    let (from_agent, mut agent_out) = tokio::io::duplex(4096);
    let (conn, serve) = crate::connection::tests::serve_in_memory(STALL, to_agent, from_agent);
    let owner = SessionId::new();
    let child = SessionId::new();
    let namespace = Namespace {
        agent: conn.agent.id.to_string(),
        store: NativeStore::Primary,
    };
    let source = NativeKey {
        namespace: namespace.clone(),
        native_id: "synthetic-source".into(),
    };
    let now = fleet_core::Timestamp::now();
    let row: fleet_core::model::Session = serde_json::from_value(json!({
        "id": owner, "root": owner, "depth": 0, "cwd": dir.path(),
        "harness": {"kind": "acp", "agent": namespace.agent},
        "permission_mode": "ask", "state": {"state": "parked"}, "title": "synthetic",
        "native": {"id": source.native_id}, "created_at": now, "last_active_at": now
    }))
    .unwrap();
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(row.clone()),
            WriteCmd::ReserveFork {
                child,
                source: owner,
                endpoint: None,
            },
        ]))
        .await
        .unwrap();

    let peer = async {
        let mut lines = BufReader::new(agent_in).lines();
        let mut read = async || -> Value {
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap()
        };
        let mut send = async |frame: Value| {
            agent_out
                .write_all(format!("{frame}\n").as_bytes())
                .await
                .unwrap();
        };
        let init = read().await;
        assert_eq!(init["method"], "initialize");
        send(json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"fork":{},"close":{},"resume":{}}}}})).await;
        let up = conn.wait_ready().await.unwrap();
        let tuning = launch_in_mode(up.cx.clone(), Arc::clone(&conn), true, PermissionMode::Ask)
            .0
            .tuning;
        let deadline = Instant::now() + STORE_TIMEOUT;
        let lifecycle = Arc::new(Lifecycle::default());
        let ingress = conn.router.begin_new(deadline, None).await.unwrap();
        let mut spec = SessionSpec::new(child, HarnessKind::Acp, dir.path().to_owned());
        spec.permission_mode = PermissionMode::Ask;
        spec.resume = Some(row.native.clone());
        spec.resume_mode = ResumeMode::Fork { at: None };
        let (mut sink, _events) = fleet_harness::sink::channel(8);
        let writer = store.clone();
        sink.set_fork_native_recorder(move |native| {
            let writer = writer.clone();
            async move {
                assert_eq!(
                    writer
                        .write(WriteCmd::RecordForkNative(child, native))
                        .await
                        .unwrap()
                        .rows,
                    1
                );
                Ok(())
            }
        });
        let writer = store.clone();
        sink.set_fork_discard_recorder(move |native| {
            let writer = writer.clone();
            async move {
                writer
                    .write(WriteCmd::FinishDiscardedFork(child, native.id.unwrap()))
                    .await
                    .unwrap();
                Ok(())
            }
        });
        let ownership = Ownership {
            lifecycle: Arc::clone(&lifecycle),
            namespace,
            claim: None,
            generation: None,
            fork: Some(ForkOpen {
                claim: Arc::new(lifecycle.fork(source.clone(), deadline).await.unwrap()),
                journal: Some(BoundJournal {
                    journal: Arc::new(LateForkJournal {
                        store: store.clone(),
                        child,
                    }),
                    session: owner,
                    key: source.clone(),
                    generation: None,
                }),
            }),
            ingress: Some(ingress),
            open_deadline: deadline,
        };
        let fork = open(
            Slot::in_memory(Arc::clone(&conn)),
            spec,
            sink,
            tuning,
            None,
            ownership,
        );
        tokio::pin!(fork);
        let request = tokio::select! {
            result = &mut fork => panic!("fork exited before dispatch: {:?}", result.err()),
            request = read() => request,
        };
        assert_eq!(request["method"], "session/fork");
        for _ in 0..=crate::router::STAGE_MAX_UPDATES {
            conn.router
                .route_update(
                    "synthetic-child",
                    json!({"sessionUpdate":"available_commands_update","availableCommands":[]}),
                )
                .await;
        }
        send(json!({"jsonrpc":"2.0","id":request["id"],"result":{"sessionId":"synthetic-child"}}))
            .await;
        let close = tokio::select! {
            result = &mut fork => panic!("known fork child was not discarded: {:?}", result.err()),
            request = read() => request,
        };
        assert_eq!(close["method"], "session/close");
        assert_eq!(close["params"]["sessionId"], "synthetic-child");
        let read_key = source.clone();
        let pending = store
            .read(move |db| fleet_store::acp_lifecycle::operation(db, &read_key))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            pending.state,
            fleet_store::acp_lifecycle::OperationState::Pending
        );
        send(json!({"jsonrpc":"2.0","id":close["id"],"result":{}})).await;
        assert!(matches!(fork.await, Err(HarnessError::Protocol(_))));
        let (saved, pending, receipt) = store
            .read(move |db| {
                Ok((
                    fleet_store::sessions::get(db, owner)?,
                    fleet_store::acp_lifecycle::operation(db, &source)?,
                    forks::reservation(db, child)?,
                ))
            })
            .await
            .unwrap();
        assert_eq!(saved.as_ref(), Some(&row));
        assert!(pending.is_none() && receipt.is_none());

        let mut spec = SessionSpec::new(owner, HarnessKind::Acp, dir.path().to_owned());
        spec.permission_mode = PermissionMode::Ask;
        spec.resume = Some(saved.unwrap().native);
        let (sink, _events) = fleet_harness::sink::channel(8);
        let pool = crate::pool::Pool::with_test_connection(Arc::clone(&conn));
        let slot = test_slot(&pool, &conn, PermissionMode::Ask, Some("synthetic-source"))
            .await
            .unwrap();
        let resumed = open_test_session(slot, spec, sink, tuning, None);
        tokio::pin!(resumed);
        let request = tokio::select! {
            result = &mut resumed => panic!("source was not resumed: {:?}", result.err()),
            request = read() => request,
        };
        assert_eq!(request["method"], "session/resume");
        assert_eq!(request["params"]["sessionId"], "synthetic-source");
        send(json!({"jsonrpc":"2.0","id":request["id"],"result":{}})).await;
        assert_eq!(
            resumed.await.unwrap().native_ref().id.as_deref(),
            Some("synthetic-source")
        );
        agent_out.shutdown().await.unwrap();
    };
    let (result, ()) =
        tokio::time::timeout(STALL * 10, Box::pin(async { tokio::join!(serve, peer) }))
            .await
            .unwrap();
    result.unwrap();
}

async fn late_fork_reply(matched: bool) {
    assert_late_fork_reply(matched, true).await;
}

#[tokio::test]
async fn late_fork_without_close_support_does_not_claim_cleanup() {
    assert_late_fork_reply(true, false).await;
}

async fn assert_late_fork_reply(matched: bool, supports_close: bool) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("fleet.db"), StoreConfig::default()).unwrap();
    let (to_agent, agent_in) = tokio::io::duplex(4096);
    let (from_agent, mut agent_out) = tokio::io::duplex(4096);
    let (conn, serve) = crate::connection::tests::serve_in_memory(STALL, to_agent, from_agent);
    let owner = SessionId::new();
    let child = SessionId::new();
    let attempt = OperationId::new();
    let source = NativeKey {
        namespace: Namespace {
            agent: conn.agent.id.to_string(),
            store: NativeStore::Primary,
        },
        native_id: "synthetic-session".into(),
    };
    let now = fleet_core::Timestamp::now();
    let row = serde_json::from_value(json!({
        "id": owner, "root": owner, "depth": 0, "cwd": dir.path(),
        "harness": {"kind": "acp", "agent": source.namespace.agent},
        "permission_mode": "ask", "state": {"state": "idle"}, "title": "synthetic",
        "native": {"id": source.native_id}, "created_at": now, "last_active_at": now
    }))
    .unwrap();
    let mut reserve = vec![
        WriteCmd::UpsertSession(row),
        WriteCmd::ReserveFork {
            child,
            source: owner,
            endpoint: None,
        },
        WriteCmd::ChangeAcpOperation {
            key: source.clone(),
            change: OperationChange::Begin {
                session: owner,
                generation: None,
                attempt,
                kind: OperationKind::Fork,
                reply_deadline: None,
            },
        },
    ];
    if matched {
        reserve.push(WriteCmd::ReserveAcpForkOpen {
            child,
            source: source.clone(),
            attempt,
        });
    }
    store.write(WriteCmd::Batch(reserve)).await.unwrap();
    let mut lines = BufReader::new(agent_in).lines();
    let peer = async {
        let mut read = async || -> Value {
            serde_json::from_str(&lines.next_line().await.unwrap().expect("expected request"))
                .unwrap()
        };
        let mut send = async |frame: Value| {
            agent_out
                .write_all(format!("{frame}\n").as_bytes())
                .await
                .unwrap();
        };
        let init = read().await;
        assert_eq!(init["method"], "initialize");
        send(json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1}})).await;
        let up = conn.wait_ready().await.unwrap();
        let (mut launch, _events) = launch_in_mode(
            up.cx.clone(),
            Arc::clone(&conn),
            supports_close,
            PermissionMode::Ask,
        );
        let (discarded, mut discard) = mpsc::channel(1);
        launch.sink.set_fork_discard_recorder(move |native| {
            let discarded = discarded.clone();
            async move {
                discarded.send(native).await.unwrap();
                Ok(())
            }
        });
        let record_store = store.clone();
        launch.sink.set_fork_native_recorder(move |native| {
            let record_store = record_store.clone();
            async move {
                assert_eq!(
                    record_store
                        .write(WriteCmd::RecordForkNative(child, native))
                        .await
                        .unwrap()
                        .rows,
                    1
                );
                Ok(())
            }
        });
        let cwd = PathBuf::from("/");
        let slot = Slot::in_memory(Arc::clone(&conn));
        let end = Instant::now() + STALL * 10;
        let guard = conn.router.begin_fork(end, None).await.unwrap();
        let completed = CancellationToken::new();
        let opening = fork_session(
            &launch,
            &cwd,
            Vec::new(),
            None,
            &[],
            slot,
            ForkDispatch {
                source: &source.native_id,
                guard: &guard,
                proof: Arc::default(),
                late: Some(Arc::new(LateFork {
                    source: BoundJournal {
                        journal: Arc::new(LateForkJournal {
                            store: store.clone(),
                            child,
                        }),
                        session: owner,
                        key: source.clone(),
                        generation: None,
                    },
                    attempt,
                    lifecycle: Arc::new(Lifecycle::default()),
                    _finish: completed.clone().drop_guard(),
                    _pin: None,
                })),
            },
        );
        tokio::pin!(opening);
        assert!(futures::poll!(opening.as_mut()).is_pending());
        let fork = read().await;
        assert_eq!(fork["method"], "session/fork");
        assert!(matches!(
            opening.await,
            Err(HarnessError::Timeout("session/fork"))
        ));
        store
            .write(WriteCmd::ChangeAcpOperation {
                key: source.clone(),
                change: OperationChange::FailOpen {
                    attempt,
                    failure: OperationFailure {
                        reason: "synthetic timeout".into(),
                        settled: false,
                    },
                },
            })
            .await
            .unwrap();
        send(json!({"jsonrpc":"2.0","id":fork["id"],"result":{"sessionId":"synthetic-child"}}))
            .await;
        if matched && supports_close {
            let request = tokio::select! {
                request = read() => request,
                () = completed.cancelled() => panic!("owned late Fork did not close its child"),
            };
            assert_eq!(request["method"], "session/close");
            assert_eq!(request["params"]["sessionId"], "synthetic-child");
            send(json!({"jsonrpc":"2.0","id":request["id"],"error":{"code":-32000,"message":"already closed"}})).await;
            assert_eq!(
                discard.recv().await.unwrap().id.as_deref(),
                Some("synthetic-child")
            );
        }
        tokio::select! {
            biased;
            request = read() => panic!("unexpected native request: {request}"),
            () = completed.cancelled() => {},
        }
        let evidence = store
            .read(move |db| forks::reservation(db, child))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            evidence.native.unwrap().id.as_deref(),
            Some("synthetic-child")
        );
        assert_eq!(evidence.acp_cleanup_owned, matched && supports_close);
        assert!(
            !store
                .read(move |db| forks::committed(db, child))
                .await
                .unwrap()
        );
        agent_out.shutdown().await.unwrap();
    };
    let (result, ()) = tokio::time::timeout(STALL * 4, async { tokio::join!(serve, peer) })
        .await
        .unwrap();
    result.unwrap();
}

#[tokio::test(start_paused = true)]
async fn park_releases_the_route_before_publishing_exit() {
    let (client, agent) = Channel::duplex();
    let connected = Client.v1().connect_with(client, async move |cx| {
        let conn = Connection::in_memory(STALL);
        let (session, mut events) = attach(cx, Arc::clone(&conn), false);
        assert!(
            session
                .shared
                .sink
                .try_send(HarnessEvent::Event(notice_event(
                    Severity::Info,
                    "test_sink_full",
                    "Test occupied the sink",
                )))
        );
        session.close(CloseMode::Park).await.unwrap();
        session.tx.closed().await;
        tokio::time::timeout(STALL / 2, async {
            while conn.permission_claims.attached("synthetic-session") {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Park must release the drained route before the terminal event can be consumed");
        assert!(matches!(events.recv().await, Some(HarnessEvent::Event(_))));
        assert!(matches!(
            events.recv().await,
            Some(HarnessEvent::Exited { .. } | HarnessEvent::UnconfirmedExit { .. })
        ));
        Ok(agent)
    });
    tokio::time::timeout(STALL * 2, connected)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn another_routes_retirement_cannot_revoke_an_accepted_stop() {
    let (client, mut agent) = Channel::duplex();
    let connected = Client.v1().connect_with(client, async move |cx| {
        let conn = Connection::in_memory(STALL);
        let (session, mut events) = attach(cx, Arc::clone(&conn), true);
        let gate = session.tx.try_reserve().unwrap();
        session.close(CloseMode::Stop).await.unwrap();
        session.tx.closed().await;
        conn.permission_claims
            .register_route("live-peer".into(), 2)
            .unwrap();
        let id: Arc<str> = "v"
            .repeat(1024 * 1024 - "live-peer".len() - "synthetic-session".len())
            .into();
        conn.permission_claims.register_route(id, 3).unwrap();
        assert!(conn.is_draining());
        assert!(!conn.is_dead());
        drop(gate);
        let close_id = peer_message(&mut agent, "session/close").await;
        assert!(!conn.is_empty());
        send_peer_frame(&agent, json!({"jsonrpc":"2.0","id":close_id,"result":{}}));
        assert!(matches!(
            events.recv().await,
            Some(HarnessEvent::Exited { error: None })
        ));
        assert!(conn.permission_claims.attached("live-peer"));
        assert!(!conn.is_dead());
        Ok(agent)
    });
    tokio::time::timeout(STALL * 3, connected)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn late_stop_cannot_submit_native_close_past_the_shutdown_cutoff() {
    stop_before_close_submission(false).await;
}

#[tokio::test(start_paused = true)]
async fn stop_cancel_publication_deadline_releases_the_native_id() {
    stop_before_close_submission(true).await;
}

async fn stop_before_close_submission(wait_for_cancel: bool) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let (to_agent, agent_in) = tokio::io::duplex(4096);
    let (from_agent, mut agent_out) = tokio::io::duplex(4096);
    let (conn, serve) = crate::connection::tests::serve_in_memory(STALL, to_agent, from_agent);
    let pool = crate::pool::Pool::with_test_connection(Arc::clone(&conn));
    let (other, other_serve, done) = other_stream(&pool, &conn);
    let mut lines = BufReader::new(agent_in).lines();
    let peer = async {
        let init: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        agent_out
            .write_all(
                format!(
                    "{}\n",
                    json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1}})
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let up = conn.wait_ready().await.unwrap();
        let (launch, mut events) =
            launch_in_mode(up.cx.clone(), Arc::clone(&conn), true, PermissionMode::Ask);
        let session = attach_on_pool(&launch, &pool, None).await;
        let sibling = Slot::in_memory(Arc::clone(&conn));
        let bridge = conn.publications.as_ref().unwrap();
        let (started, entered) = oneshot::channel();
        *bridge.close_started.lock() = Some(started);
        let (cancel_release, command_gate) = if wait_for_cancel {
            let (started, entered) = oneshot::channel();
            let (release, wait) = oneshot::channel();
            *bridge.cancel_gate.lock() = Some((started, wait));
            session
                .shared
                .send_cancel(&mut session.shared.turns.lock())
                .unwrap();
            entered.await.unwrap();
            (Some(release), None)
        } else {
            conn.set_shutdown_cutoff(Instant::now() + STALL / 2);
            (None, Some(session.tx.try_reserve().unwrap()))
        };
        session.close(CloseMode::Stop).await.unwrap();
        if let Some(gate) = command_gate {
            session.tx.closed().await;
            tokio::time::advance(STALL / 2).await;
            conn.set_shutdown_cutoff(Instant::now() + STALL * 3);
            drop(gate);
        }
        entered.await.unwrap();
        assert!(matches!(
            events.recv().await,
            Some(HarnessEvent::UnconfirmedExit { error: None })
        ));
        assert!(!bridge.close_submitted.load(Ordering::Acquire));
        assert!(!conn.permission_claims.attached("synthetic-session"));
        assert!(!conn.is_empty() && !conn.is_dead());
        let slot = test_slot(
            &pool,
            &conn,
            PermissionMode::Plan,
            Some("synthetic-session"),
        )
        .await
        .unwrap();
        assert_eq!(slot.connection().id, other.id);
        continue_on_other_key(slot, launch.tuning, other_serve, done).await;
        drop(cancel_release);
        drop(sibling);
        agent_out.shutdown().await.unwrap();
    };
    let (result, ()) =
        tokio::time::timeout(STALL * 5, Box::pin(async { tokio::join!(serve, peer) }))
            .await
            .unwrap();
    result.unwrap();
}

#[tokio::test(start_paused = true)]
async fn restore_locally_refused_after_placement_does_not_keep_a_native_hold() {
    restore_dispatch_outcome(RestoreDispatch::AtCapacity).await;
}

#[tokio::test(start_paused = true)]
async fn restore_that_reaches_the_peer_keeps_its_native_hold_on_timeout() {
    restore_dispatch_outcome(RestoreDispatch::NoReply).await;
}

#[tokio::test(start_paused = true)]
async fn queued_restore_checks_the_effective_shutdown_cutoff() {
    for resume in [false, true] {
        restore_dispatch_outcome(RestoreDispatch::ExpiredCutoff { resume }).await;
    }
}

#[tokio::test(start_paused = true)]
async fn refused_bridge_restore_settles_its_exact_attempt_without_dispatch() {
    for dispatch in [
        RestoreDispatch::JournaledAtCapacity,
        RestoreDispatch::JournaledExpiredCutoff,
    ] {
        restore_dispatch_outcome(dispatch).await;
    }
}

#[tokio::test(start_paused = true)]
async fn fork_begin_ack_after_ingress_cutoff_settles_without_sending() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::sync::Semaphore;

    let (to_agent, agent_in) = tokio::io::duplex(4096);
    let (from_agent, mut agent_out) = tokio::io::duplex(4096);
    let (conn, serve) = crate::connection::tests::serve_in_memory(STALL, to_agent, from_agent);
    let peer = async {
        let mut lines = BufReader::new(agent_in).lines();
        let init: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        let initialized = json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"fork":{},"resume":{}}}}});
        agent_out
            .write_all(format!("{initialized}\n").as_bytes())
            .await
            .unwrap();
        let up = conn.wait_ready().await.unwrap();
        let tuning = launch_in_mode(up.cx.clone(), Arc::clone(&conn), false, PermissionMode::Ask)
            .0
            .tuning;
        let deadline = Instant::now() + STORE_TIMEOUT;
        let lifecycle = Arc::new(Lifecycle::default());
        let namespace = Namespace {
            agent: conn.agent.id.to_string(),
            store: NativeStore::Primary,
        };
        let key = NativeKey {
            namespace: namespace.clone(),
            native_id: "synthetic-fork-source".into(),
        };
        let journal = Arc::new(RestoreJournal {
            fork_begin: Some((Semaphore::new(0), Semaphore::new(0))),
            ..Default::default()
        });
        let source = SessionId::new();
        let mut child = SessionSpec::new(SessionId::new(), HarnessKind::Acp, std::env::temp_dir());
        child.resume = Some(NativeRef {
            id: Some(key.native_id.clone()),
            ..Default::default()
        });
        child.resume_mode = ResumeMode::Fork { at: None };
        let (sink, _events) = fleet_harness::sink::channel(8);
        let ingress = conn.router.begin_fork(deadline, None).await.unwrap();
        let ingress_deadline = ingress.deadline();
        let ownership = Ownership {
            lifecycle: Arc::clone(&lifecycle),
            namespace,
            claim: None,
            generation: None,
            fork: Some(ForkOpen {
                claim: Arc::new(lifecycle.fork(key.clone(), deadline).await.unwrap()),
                journal: Some(BoundJournal {
                    journal: journal.clone(),
                    session: source,
                    key: key.clone(),
                    generation: None,
                }),
            }),
            ingress: Some(ingress),
            open_deadline: deadline,
        };
        let (opened, ()) = tokio::join!(
            open(
                Slot::in_memory(Arc::clone(&conn)),
                child,
                sink,
                tuning,
                None,
                ownership
            ),
            async {
                let (entered, ack) = journal.fork_begin.as_ref().unwrap();
                entered.acquire().await.unwrap().forget();
                tokio::time::advance(ingress_deadline - Instant::now()).await;
                ack.add_permits(1);
            }
        );
        assert!(matches!(opened, Err(HarnessError::Timeout(_))));
        assert_eq!(journal.unsent.load(Ordering::Acquire), 1);
        assert!(journal.pending.lock().is_none());
        assert!(futures::poll!(std::pin::pin!(lines.next_line())).is_pending());
        assert!(lifecycle.fork(key, deadline).await.is_ok());
        agent_out.shutdown().await.unwrap();
    };
    let (result, ()) = tokio::join!(serve, peer);
    result.unwrap();
}

#[derive(Clone, Copy)]
enum RestoreDispatch {
    AtCapacity,
    NoReply,
    ExpiredCutoff { resume: bool },
    JournaledAtCapacity,
    JournaledExpiredCutoff,
}

async fn restore_dispatch_outcome(dispatch: RestoreDispatch) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let (to_agent, agent_in) = tokio::io::duplex(4096);
    let (from_agent, mut agent_out) = tokio::io::duplex(4096);
    let (conn, serve) = crate::connection::tests::serve_in_memory(STALL, to_agent, from_agent);
    let pool = crate::pool::Pool::with_test_connection(Arc::clone(&conn));
    let (other, other_serve, done) = other_stream(&pool, &conn);
    let mut lines = BufReader::new(agent_in).lines();
    let peer = async {
        let init: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        let mut caps = json!({"loadSession":true});
        let journaled = matches!(
            dispatch,
            RestoreDispatch::JournaledAtCapacity | RestoreDispatch::JournaledExpiredCutoff
        );
        let at_capacity = matches!(
            dispatch,
            RestoreDispatch::AtCapacity | RestoreDispatch::JournaledAtCapacity
        );
        let method =
            if journaled || matches!(dispatch, RestoreDispatch::ExpiredCutoff { resume: true }) {
                caps["sessionCapabilities"] = json!({"resume":{}});
                "session/resume"
            } else {
                "session/load"
            };
        let initialized = json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1,"agentCapabilities":caps}});
        agent_out
            .write_all(format!("{initialized}\n").as_bytes())
            .await
            .unwrap();
        let up = conn.wait_ready().await.unwrap();
        let tuning = launch_in_mode(up.cx.clone(), Arc::clone(&conn), false, PermissionMode::Ask)
            .0
            .tuning;
        let native = "synthetic-session";
        let slot = test_slot(&pool, &conn, PermissionMode::Ask, Some(native))
            .await
            .unwrap();
        let sibling = Slot::in_memory(Arc::clone(&conn));
        if at_capacity {
            conn.permission_claims.fill_outbound_for_test();
        }
        let mut spec = SessionSpec::new(
            fleet_core::SessionId::new(),
            fleet_core::model::HarnessKind::Acp,
            std::env::temp_dir(),
        );
        spec.permission_mode = PermissionMode::Ask;
        spec.resume = Some(NativeRef {
            id: Some(native.into()),
            extra: Value::Null,
        });
        let journal = journaled.then(|| Arc::new(RestoreJournal::default()));
        spec.acp_journal = journal
            .as_ref()
            .map(|journal| Arc::clone(journal) as Arc<dyn AcpJournal>);
        let (sink, _events) = fleet_harness::sink::channel(8);
        let opened = open_test_session(slot, spec, sink, tuning, None);
        let result = match dispatch {
            RestoreDispatch::AtCapacity | RestoreDispatch::JournaledAtCapacity => tokio::select! {
                biased;
                _ = lines.next_line() => panic!("restore reached the peer at the cap"),
                result = tokio::time::timeout(STALL / 2, opened) => {
                    result.expect("the local refusal must not wait for a peer reply")
                }
            },
            RestoreDispatch::ExpiredCutoff { .. } | RestoreDispatch::JournaledExpiredCutoff => {
                let (entered, at_writer) = oneshot::channel();
                let (unblock, blocked) = oneshot::channel();
                *conn
                    .publications
                    .as_ref()
                    .unwrap()
                    .control_writer_gate
                    .lock() = Some((entered, blocked));
                conn.set_shutdown_cutoff(Instant::now() + STALL * 2);
                let expire = async {
                    at_writer.await.unwrap();
                    conn.set_shutdown_cutoff(Instant::now());
                    unblock.send(()).unwrap();
                    let line = tokio::time::timeout(STALL / 2, lines.next_line()).await;
                    assert!(line.is_err(), "{method} reached the peer after cutoff");
                };
                tokio::join!(opened, expire).0
            }
            RestoreDispatch::NoReply => {
                let observe = async {
                    let load: Value =
                        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                    assert_eq!(load["method"], "session/load");
                };
                tokio::join!(opened, observe).0
            }
        };
        if let Some(journal) = journal {
            assert_eq!(*journal.pending.lock(), None);
            assert_eq!(journal.unsent.load(Ordering::Acquire), 1);
        }
        if matches!(dispatch, RestoreDispatch::NoReply) {
            assert!(matches!(result, Err(HarnessError::Timeout("session/load"))));
            assert!(!conn.is_empty() && !conn.is_dead());
            assert!(
                matches!(test_slot(&pool, &conn, PermissionMode::Plan, Some(native)).await, Err(HarnessError::Unavailable(reason)) if reason.contains("reap is pending"))
            );
        } else {
            let Err(refusal) = result else {
                panic!("restore must be refused");
            };
            let refusal = match &refusal {
                HarnessError::RestoreRefused(inner) => inner.as_ref(),
                error => error,
            };
            match dispatch {
                RestoreDispatch::ExpiredCutoff { .. } | RestoreDispatch::JournaledExpiredCutoff => {
                    assert!(
                        matches!(refusal, HarnessError::Protocol(message) if message.starts_with(method) && message.contains("-32800")),
                        "expected correlated SDK cancellation, got {refusal:?}"
                    );
                }
                RestoreDispatch::AtCapacity | RestoreDispatch::JournaledAtCapacity => assert!(
                    refusal.to_string().contains("outstanding request limit"),
                    "expected correlated SDK cap refusal, got {refusal:?}"
                ),
                RestoreDispatch::NoReply => unreachable!(),
            }
            assert!(futures::poll!(std::pin::pin!(lines.next_line())).is_pending());
            assert!(!conn.is_empty() && !conn.is_dead());
            let next = test_slot(&pool, &conn, PermissionMode::Plan, Some(native))
                .await
                .unwrap();
            assert_eq!(next.connection().id, other.id);
            continue_on_other_key(next, tuning, other_serve, done).await;
        }
        drop(sibling);
        agent_out.shutdown().await.unwrap();
    };
    let (result, ()) =
        tokio::time::timeout(STALL * 5, Box::pin(async { tokio::join!(serve, peer) }))
            .await
            .unwrap();
    result.unwrap();
}

#[tokio::test(start_paused = true)]
async fn pooled_restore_discards_history_before_charging_ingress() {
    restore_with_paused_sdk(
        pooled_restore_fixture(),
        RestoreTraffic::Replay { emit: false },
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn pooled_restore_with_replay_output_keeps_the_resumed_route_live() {
    restore_with_paused_sdk(
        pooled_restore_fixture(),
        RestoreTraffic::Replay { emit: true },
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn isolated_restore_with_replay_output_does_not_retire_the_stream() {
    restore_with_paused_sdk(
        Connection::in_memory(STALL),
        RestoreTraffic::Replay { emit: true },
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn pooled_restore_fails_open_if_live_ingress_closes_its_route() {
    restore_with_paused_sdk(pooled_restore_fixture(), RestoreTraffic::Live).await;
}

#[tokio::test(start_paused = true)]
async fn confirmed_restore_settles_if_the_connection_closes_before_init() {
    restore_with_paused_sdk(Connection::in_memory(STALL), RestoreTraffic::Disconnect).await;
}

enum RestoreTraffic {
    Replay { emit: bool },
    Live,
    Disconnect,
}

#[derive(Default)]
struct RestoreJournal {
    detach: bool,
    pending: Mutex<Option<OperationId>>,
    completed: AtomicBool,
    unsent: AtomicUsize,
    /// The store gives no answer.
    hang: bool,
    fork_begin: Option<(tokio::sync::Semaphore, tokio::sync::Semaphore)>,
}

#[async_trait]
impl AcpJournal for RestoreJournal {
    async fn binding(&self, _session: SessionId) -> Result<Option<NativeBinding>, HarnessError> {
        unreachable!("the fixture supplies the claim")
    }

    async fn publish_new(
        &self,
        _attempt: OperationId,
        _key: &NativeKey,
        _native: NativeRef,
    ) -> Result<NativeBinding, HarnessError> {
        unreachable!("the fixture restores a saved session")
    }

    async fn begin(
        &self,
        _key: &NativeKey,
        _session: SessionId,
        _generation: Option<[u8; 16]>,
        attempt: OperationId,
        work: AcpWork,
    ) -> Result<(), HarnessError> {
        assert!(self.pending.lock().replace(attempt).is_none());
        if self.hang {
            std::future::pending::<()>().await;
        }
        if let Some((entered, ack)) = &self.fork_begin {
            assert!(matches!(work, AcpWork::Fork));
            entered.add_permits(1);
            ack.acquire().await.unwrap().forget();
        } else if self.detach {
            assert!(matches!(work, AcpWork::Detach));
        } else {
            assert!(matches!(work, AcpWork::Restore));
        }
        Ok(())
    }

    async fn not_dispatched(
        &self,
        _key: &NativeKey,
        attempt: OperationId,
    ) -> Result<(), HarnessError> {
        assert_eq!(self.pending.lock().take(), Some(attempt));
        self.unsent.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    async fn finish_open(
        &self,
        _key: &NativeKey,
        attempt: OperationId,
        result: Result<(), AcpFailure>,
    ) -> Result<(), HarnessError> {
        assert_eq!(self.pending.lock().take(), Some(attempt));
        self.completed.store(result.is_ok(), Ordering::Release);
        Ok(())
    }
}

fn pooled_restore_fixture() -> Arc<Connection> {
    let agent =
        AcpAgentConfig::new("synthetic-agent", "unused").with_test_request_window(16, 64 * 1024);
    Connection::in_memory_with_config(STALL, agent)
}

async fn restore_with_paused_sdk(fixture: Arc<Connection>, traffic: RestoreTraffic) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let pooled = fixture.agent.effective_sessions_per_process() > 1;
    let history = matches!(traffic, RestoreTraffic::Replay { .. });
    let emit_replay = matches!(traffic, RestoreTraffic::Replay { emit: true });
    let disconnect = matches!(traffic, RestoreTraffic::Disconnect);
    let expect_replay = !pooled && emit_replay;
    let (to_agent, agent_in) = tokio::io::duplex(4096);
    let (from_agent, mut agent_out) = tokio::io::duplex(4096);
    let (conn, serve) =
        crate::connection::tests::serve_in_memory_on(fixture, STALL, to_agent, from_agent);
    let pool = crate::pool::Pool::with_test_connection(Arc::clone(&conn));
    let peer = async {
        let mut lines = BufReader::new(agent_in).lines();
        let mut read = async || -> Value {
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap()
        };
        let mut send = async |frame: Value| {
            agent_out
                .write_all(format!("{frame}\n").as_bytes())
                .await
                .unwrap();
        };
        let init = read().await;
        let caps = if disconnect {
            json!({"sessionCapabilities":{"resume":{}}})
        } else {
            json!({"loadSession":true})
        };
        send(json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1,"agentCapabilities":caps}})).await;
        let up = conn.wait_ready().await.unwrap();
        let (launch, _launch_events) =
            launch_in_mode(up.cx.clone(), Arc::clone(&conn), false, PermissionMode::Ask);
        let sibling = if pooled {
            let sibling_slot = test_slot(&pool, &conn, PermissionMode::Ask, None)
                .await
                .unwrap();
            let (sibling_tx, sibling_rx) = mpsc::channel(SESSION_INBOX);
            let sibling = launch
                .attach(
                    &acp::SessionId::new("sibling"),
                    sibling_slot,
                    &sibling_tx,
                    sibling_rx,
                    false,
                    None,
                )
                .unwrap();
            assert!(Arc::ptr_eq(&sibling.shared.conn, &conn));
            Some(sibling)
        } else {
            None
        };
        let native = "synthetic-session";
        let slot = test_slot(&pool, &conn, PermissionMode::Ask, Some(native))
            .await
            .unwrap();
        assert!(Arc::ptr_eq(slot.connection(), &conn));
        let mut spec = SessionSpec::new(
            fleet_core::SessionId::new(),
            fleet_core::model::HarnessKind::Acp,
            std::env::temp_dir(),
        );
        spec.permission_mode = PermissionMode::Ask;
        spec.resume = Some(NativeRef {
            id: Some(native.into()),
            extra: Value::Null,
        });
        let journal = disconnect.then(|| Arc::new(RestoreJournal::default()));
        if let Some(journal) = &journal {
            spec.acp_journal = Some(journal.clone());
            conn.publications
                .as_ref()
                .unwrap()
                .disconnect_before_restore_init
                .store(true, Ordering::Release);
        }
        let (sink, mut events) = fleet_harness::sink::channel(if pooled { 32 } else { 8192 });
        let exchange = async {
            let load = read().await;
            if disconnect {
                assert_eq!(load["method"], "session/resume");
                send(json!({"jsonrpc":"2.0","id":load["id"],"result":{}})).await;
                return;
            }
            assert_eq!(load["method"], "session/load");
            conn.publications
                .as_ref()
                .unwrap()
                .pause_sdk_until_response
                .store(true, Ordering::Release);
            let update = if history {
                json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"old"}})
            } else {
                json!({"sessionUpdate":"available_commands_update","availableCommands":[]})
            };
            let burst = if pooled { 1200 } else { 4096 };
            for _ in 0..burst {
                send(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":native,"update":update}})).await;
            }
            if expect_replay {
                send(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":native,"update":{
                    "sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"excess replay"}
                }}})).await;
            }
            send(json!({"jsonrpc":"2.0","id":load["id"],"result":{}})).await;
        };
        let mut tuning = launch.tuning;
        tuning.emit_replay = emit_replay;
        let (opened, ()) =
            tokio::join!(open_test_session(slot, spec, sink, tuning, None), exchange);
        if let Some(journal) = journal {
            assert!(opened.is_err());
            assert_eq!(*journal.pending.lock(), None);
            assert!(journal.completed.load(Ordering::Acquire));
        } else if history {
            let resumed = opened.expect("open");
            let run = async {
                resumed
                    .start_turn(TurnId::new(), TurnInput::text("pong"))
                    .await
                    .expect("start_turn");
                let mut saw_replay = false;
                let mut saw_replay_item = false;
                let mut truncation_notices = 0;
                while let Some(event) = events.recv().await {
                    match event {
                        HarnessEvent::Event(EventKind::ItemDelta {
                            delta: fleet_core::event::Delta::Text { text },
                            ..
                        }) => {
                            assert!(!text.contains("excess replay"));
                            if text.contains("old") {
                                assert_eq!(
                                    truncation_notices, 0,
                                    "replay delta followed the notice"
                                );
                            }
                            saw_replay |= text.contains("old");
                        }
                        HarnessEvent::Event(EventKind::ItemUpserted { item }) => match item.body {
                            ItemBody::Message {
                                role: Role::Assistant,
                                content,
                            } => {
                                assert_eq!(
                                    truncation_notices, 0,
                                    "replay item followed the notice"
                                );
                                assert!(!content.iter().any(|block| matches!(block,
                                    ContentBlock::Text { text } if text.contains("excess replay")
                                )));
                                saw_replay_item |= content.iter().any(|block| {
                                    matches!(block,
                                        ContentBlock::Text { text } if text.contains("old")
                                    )
                                });
                            }
                            ItemBody::Notice(notice) if notice.code == "acp_replay_truncated" => {
                                assert!(saw_replay_item, "notice preceded the final replay item");
                                assert_eq!(
                                    notice.message,
                                    "Earlier history was not replayed: 1025 items over the replay limit."
                                );
                                truncation_notices += 1;
                            }
                            _ => {}
                        },
                        HarnessEvent::Event(EventKind::TurnEnded { outcome, .. }) => {
                            assert_eq!(outcome, TurnOutcome::Completed);
                            assert_eq!(saw_replay || saw_replay_item, expect_replay);
                            assert_eq!(
                                truncation_notices,
                                usize::from(expect_replay),
                                "expected one truncation notice for the isolated replay burst"
                            );
                            return;
                        }
                        _ => {}
                    }
                }
                panic!("the resumed turn did not end");
            };
            let prompt_peer = async {
                let prompt = read().await;
                assert_eq!(prompt["method"], "session/prompt");
                assert_eq!(prompt["params"]["sessionId"], native);
                send(json!({"jsonrpc":"2.0","id":prompt["id"],"result":{"stopReason":"end_turn"}}))
                    .await;
            };
            tokio::join!(run, prompt_peer);
            assert!(!conn.is_draining());
            assert!(!conn.is_dead());
        } else {
            assert!(
                matches!(opened, Err(HarnessError::Protocol(message)) if message.contains("route closed during restore")),
                "restore returned without the route error"
            );
        }
        if let Some(sibling) = sibling {
            assert!(!sibling.shared.closing.load(Ordering::Acquire));
        }
        agent_out.shutdown().await.unwrap();
    };
    let (result, ()) =
        tokio::time::timeout(STALL * 5, Box::pin(async { tokio::join!(serve, peer) }))
            .await
            .unwrap();
    result.unwrap();
}

#[tokio::test(start_paused = true)]
async fn stalled_route_keeps_its_seal_through_detached_native_close() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let (to_agent, agent_in) = tokio::io::duplex(4096);
    let (from_agent, mut agent_out) = tokio::io::duplex(4096);
    let (conn, serve) = crate::connection::tests::serve_in_memory(STALL, to_agent, from_agent);
    let mut lines = BufReader::new(agent_in).lines();
    let peer = async {
        let mut read = async || -> Value {
            serde_json::from_str(
                &lines
                    .next_line()
                    .await
                    .unwrap()
                    .expect("expected a wire reply"),
            )
            .unwrap()
        };
        let mut send = async |frame: Value| {
            agent_out
                .write_all(format!("{frame}\n").as_bytes())
                .await
                .unwrap();
        };
        let init = read().await;
        send(json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1}})).await;
        let up = conn.wait_ready().await.unwrap();
        let (launch, mut events) =
            launch_in_mode(up.cx.clone(), Arc::clone(&conn), true, PermissionMode::Ask);
        let session = try_attach(&launch).unwrap();
        let (healthy, mut healthy_inbox) = mpsc::channel(1);
        let _healthy = conn
            .router
            .register("synthetic-peer", healthy, Arc::new(|| {}), Arc::new(|| {}))
            .unwrap();
        let reservations: Vec<_> = (0..SESSION_INBOX)
            .map(|_| session.tx.try_reserve().unwrap())
            .collect();
        conn.router
            .route_update("synthetic-session", json!({}))
            .await;
        drop(reservations);
        let close = read().await;
        assert_eq!(close["method"], "session/close");
        assert!(matches!(
            events.recv().await,
            Some(HarnessEvent::UnconfirmedExit { error: Some(_) })
        ));
        assert!(session.shared.closed.load(Ordering::Acquire));

        let id = "synthetic-form-".repeat(32);
        send(
            json!({"jsonrpc":"2.0","id":id,"method":"elicitation/create","params":{
                "sessionId":"synthetic-session", "mode":"form", "message":"Synthetic question",
                "requestedSchema":{"type":"object","properties":{}}
            }}),
        )
        .await;
        let reply = read().await;
        assert_eq!(reply["id"], id);
        assert_eq!(reply["error"]["code"], json!(ErrorCode::REQUEST_CANCELLED));
        send(json!({"jsonrpc":"2.0","method":"session/update","params":{
            "sessionId":"synthetic-peer", "update":{"healthy":true}
        }}))
        .await;
        assert!(
            matches!(healthy_inbox.recv().await, Some(Inbound::Update(update)) if update["healthy"] == true)
        );

        let (replacement, _events) =
            launch_in_mode(up.cx.clone(), Arc::clone(&conn), true, PermissionMode::Ask);
        assert!(matches!(try_attach(&replacement), Err(HarnessError::Busy)));
        send(json!({"jsonrpc":"2.0","id":close["id"],"result":{}})).await;
        agent_out.shutdown().await.unwrap();
    };
    let (result, ()) = tokio::time::timeout(STALL * 5, async { tokio::join!(serve, peer) })
        .await
        .unwrap();
    result.unwrap();
}

#[tokio::test(start_paused = true)]
async fn explicit_stop_keeps_its_seal_after_the_stalled_close_replies() {
    overlapping_close_reservations_settle(CloseOrder::StallReply).await;
}

#[tokio::test(start_paused = true)]
async fn explicit_stop_keeps_its_seal_after_the_stalled_close_times_out() {
    overlapping_close_reservations_settle(CloseOrder::StallTimeout).await;
}

#[tokio::test(start_paused = true)]
async fn stalled_close_keeps_its_seal_after_the_explicit_close_replies() {
    overlapping_close_reservations_settle(CloseOrder::ExplicitReply).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CloseOrder {
    StallReply,
    StallTimeout,
    ExplicitReply,
}

async fn overlapping_close_reservations_settle(order: CloseOrder) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let (to_agent, agent_in) = tokio::io::duplex(4096);
    let (from_agent, mut agent_out) = tokio::io::duplex(4096);
    let (conn, serve) = crate::connection::tests::serve_in_memory(STALL, to_agent, from_agent);
    let mut lines = BufReader::new(agent_in).lines();
    let peer = async {
        let mut read = async || -> Value {
            serde_json::from_str(
                &lines
                    .next_line()
                    .await
                    .unwrap()
                    .expect("expected a wire reply"),
            )
            .unwrap()
        };
        let mut send = async |frame: Value| {
            agent_out
                .write_all(format!("{frame}\n").as_bytes())
                .await
                .unwrap();
        };
        let init = read().await;
        send(json!({"jsonrpc":"2.0","id":init["id"],"result":{"protocolVersion":1}})).await;
        let up = conn.wait_ready().await.unwrap();
        let (session, mut events) = attach(up.cx.clone(), Arc::clone(&conn), true);
        let (healthy, mut healthy_inbox) = mpsc::channel(1);
        let _healthy = conn
            .router
            .register("synthetic-peer", healthy, Arc::new(|| {}), Arc::new(|| {}))
            .unwrap();

        let drain = session.tx.try_reserve().unwrap();
        session.close(CloseMode::Stop).await.unwrap();
        session.tx.closed().await;
        let token = session.shared.route_token.load(Ordering::Acquire);
        let detached = session.shared.start_stalled_close(token).unwrap();
        let stall_close = read().await;
        assert_eq!(stall_close["method"], "session/close");
        if order == CloseOrder::StallTimeout {
            tokio::time::advance(STALL / 2).await;
        }
        drop(drain);
        let explicit_close = read().await;
        assert_eq!(explicit_close["method"], "session/close");
        assert_ne!(explicit_close["id"], stall_close["id"]);
        let mut detached = Some(detached);
        if order == CloseOrder::ExplicitReply {
            send(json!({"jsonrpc":"2.0","id":explicit_close["id"],"result":{}})).await;
            assert!(matches!(
                events.recv().await,
                Some(HarnessEvent::Exited { error: None })
            ));
        } else {
            if order == CloseOrder::StallReply {
                send(json!({"jsonrpc":"2.0","id":stall_close["id"],"result":{}})).await;
            }
            detached.take().unwrap().await.unwrap();
            assert!(!session.shared.closed.load(Ordering::Acquire));
            if order == CloseOrder::StallTimeout {
                let cancel = read().await;
                assert_eq!(cancel["method"], "$/cancel_request");
                assert_eq!(cancel["params"]["requestId"], stall_close["id"]);
                send(json!({"jsonrpc":"2.0","id":stall_close["id"],"result":{}})).await;
            }
        }
        assert!(conn.permission_claims.attached("synthetic-session"));

        let id = "synthetic-form-".repeat(32);
        send(
            json!({"jsonrpc":"2.0","id":id,"method":"elicitation/create","params":{
                "sessionId":"synthetic-session", "mode":"form", "message":"Synthetic question",
                "requestedSchema":{"type":"object","properties":{}}
            }}),
        )
        .await;
        let reply = read().await;
        assert_eq!(reply["id"], id);
        assert_eq!(reply["error"]["code"], json!(ErrorCode::REQUEST_CANCELLED));
        send(json!({"jsonrpc":"2.0","method":"session/update","params":{
            "sessionId":"synthetic-peer", "update":{"healthy":true}
        }}))
        .await;
        assert!(
            matches!(healthy_inbox.recv().await, Some(Inbound::Update(update)) if update["healthy"] == true)
        );
        assert!(conn.permission_claims.attached("synthetic-session"));

        if let Some(detached) = detached {
            send(json!({"jsonrpc":"2.0","id":stall_close["id"],"result":{}})).await;
            detached.await.unwrap();
        } else {
            send(json!({"jsonrpc":"2.0","id":explicit_close["id"],"result":{}})).await;
            assert!(matches!(
                events.recv().await,
                Some(HarnessEvent::Exited { error: None })
            ));
        }
        assert!(!conn.permission_claims.attached("synthetic-session"));
        agent_out.shutdown().await.unwrap();
    };
    let (result, ()) = tokio::time::timeout(STALL * 5, async { tokio::join!(serve, peer) })
        .await
        .unwrap();
    result.unwrap();
}

#[tokio::test(start_paused = true)]
async fn native_close_rejection_is_visible_at_exit() {
    let (client, mut agent) = Channel::duplex();
    let connected = Client.v1().connect_with(client, async move |cx| {
        let (session, mut events) = attach(cx, Connection::in_memory(STALL), true);
        session.close(CloseMode::Stop).await.unwrap();
        let close_id = peer_message(&mut agent, "session/close").await;
        send_peer_frame(
            &agent,
            json!({
                "jsonrpc": "2.0", "id": close_id,
                "error": {"code": -32603, "message": "synthetic refusal"}
            }),
        );
        assert!(matches!(
            events.recv().await,
            Some(HarnessEvent::UnconfirmedExit { error: Some(_) })
        ));
        assert_eq!(
            session.native_ref().id.as_deref(),
            Some("synthetic-session")
        );
        Ok(agent)
    });
    tokio::time::timeout(STALL * 3, connected)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn close_accepts_and_retires_with_a_full_inbox() {
    let (client, mut agent) = Channel::duplex();
    let connected = Client.v1().connect_with(client, async move |cx| {
        let (session, mut events) = attach(cx, Connection::in_memory(STALL), true);
        session.shared.turns.lock().begin(false);
        let reservations: Vec<_> = (0..SESSION_INBOX)
            .map(|_| session.tx.try_reserve().unwrap())
            .collect();
        let close = session.close(CloseMode::Park);
        tokio::pin!(close);
        assert!(matches!(
            futures::poll!(close.as_mut()),
            std::task::Poll::Ready(Ok(_))
        ));
        assert!(
            session
                .shared
                .turns
                .lock()
                .active
                .as_ref()
                .unwrap()
                .cancelled,
            "close commits cancellation on acceptance"
        );
        assert!(peer_message(&mut agent, "session/cancel").await.is_null());
        assert!(session.shared.closing.load(Ordering::Acquire));
        session.close(CloseMode::Park).await.unwrap();
        tokio::task::yield_now().await;
        assert!(!session.shared.closed.load(Ordering::Acquire));
        drop(reservations);
        while let Some(event) = events.recv().await {
            if matches!(event, HarnessEvent::UnconfirmedExit { error: None }) {
                return Ok(agent);
            }
        }
        panic!("accepted park did not publish local retirement");
    });
    tokio::time::timeout(ENQUEUE_BUDGET + STALL, connected)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn native_close_timeout_does_not_prove_process_exit() {
    let (client, mut agent) = Channel::duplex();
    let connected = Client.v1().connect_with(client, async move |cx| {
        let (session, mut events) = attach(cx, Connection::in_memory(STALL), true);
        session.close(CloseMode::Stop).await.unwrap();
        peer_message(&mut agent, "session/close").await;
        assert!(matches!(
            events.recv().await,
            Some(HarnessEvent::UnconfirmedExit { .. })
        ));
        assert!(!session.wait_history_process_exit().await);
        Ok(agent)
    });
    tokio::time::timeout(STALL * 3, connected)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn native_close_has_its_own_budget_after_draining() {
    let (client, mut agent) = Channel::duplex();
    let connected = Client.v1().connect_with(client, async move |cx| {
        let conn = Connection::in_memory(STALL);
        let (session, mut events) = attach(cx, conn, true);
        let permit = session.tx.reserve().await.unwrap();
        session.close(CloseMode::Stop).await.unwrap();
        session.tx.closed().await;
        tokio::time::advance(STALL * 3 / 4).await;
        drop(permit);
        let close_id = peer_message(&mut agent, "session/close").await;
        tokio::time::advance(STALL / 2).await;
        send_peer_frame(&agent, json!({"jsonrpc":"2.0","id":close_id,"result":{}}));
        assert_eq!(
            events.recv().await,
            Some(HarnessEvent::Exited { error: None })
        );
        Ok(agent)
    });
    tokio::time::timeout(STALL * 4, connected)
        .await
        .unwrap()
        .unwrap();
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum LateEnd {
    Stall,
    /// The person presses Stop after the stall began.
    StopInStall,
    /// The Stop comes with the log line of the router: after the stall is found, before
    /// it has an effect. The agent refuses the Stop.
    StopBeforeStall,
    Crash,
}

/// The reader comes long after each limit of the teardown: it gets what was
/// queued, then the one end. The end of a refused Stop still says what to do.
#[tokio::test(start_paused = true)]
async fn a_late_reader_gets_the_one_end_after_what_was_queued() {
    for late in [
        LateEnd::Stall,
        LateEnd::StopInStall,
        LateEnd::StopBeforeStall,
        LateEnd::Crash,
    ] {
        let stop_first = late == LateEnd::StopBeforeStall;
        let (client, mut agent) = Channel::duplex();
        let connected = Client.v1().connect_with(client, async move |cx| {
            let refuse = async {
                if stop_first {
                    loop {
                        let id = peer_message(&mut agent, "session/close").await;
                        send_peer_frame(
                            &agent,
                            json!({
                                "jsonrpc": "2.0", "id": id,
                                "error": {"code": -32603, "message": "synthetic refusal"}
                            }),
                        );
                    }
                }
                std::future::pending::<()>().await;
            };
            let check = async {
                let conn = Connection::in_memory(STALL);
                let (session, mut events) = attach(cx, Arc::clone(&conn), stop_first);
                let shared = &session.shared;
                let notice =
                    notice_event(Severity::Info, "test_sink_full", "Test occupied the sink");
                assert!(shared.sink.try_send(HarnessEvent::Event(notice)));
                if late == LateEnd::Crash {
                    conn.prompts.exited();
                    conn.lose_in_memory(Lost::Crashed("synthetic loss".into()));
                } else {
                    let token = shared.route_token.load(Ordering::Acquire);
                    let stop = Arc::clone(&session);
                    let log = tracing_subscriber::fmt().with_writer(move || {
                        if stop_first {
                            let _ = futures::FutureExt::now_or_never(stop.close(CloseMode::Stop));
                        }
                        std::io::sink()
                    });
                    tempfile::keep_log_lines();
                    tracing::subscriber::with_default(log.finish(), || {
                        conn.router.overflowed_updates("synthetic-session", token);
                    });
                }
                if late == LateEnd::StopInStall {
                    session.close(CloseMode::Stop).await.unwrap();
                }
                tokio::time::sleep(STALL * 60).await;
                assert!(matches!(events.recv().await, Some(HarnessEvent::Event(_))));
                let end = tokio::time::timeout(STALL, events.recv()).await;
                match &end {
                    Ok(Some(HarnessEvent::Exited { error: Some(_) })) => {
                        assert_eq!(late, LateEnd::Crash);
                    }
                    Ok(Some(HarnessEvent::UnconfirmedExit { error: Some(error) })) => {
                        assert_ne!(late, LateEnd::Crash);
                        assert!(error.contains("stalled"), "{late:?}: {error}");
                        assert_eq!(error.contains("; retry Stop"), stop_first, "{error}");
                    }
                    other => panic!("{late:?}: {other:?}"),
                }
                assert_eq!(
                    tokio::time::timeout(STALL, events.recv()).await,
                    Ok(None),
                    "{late:?}"
                );
            };
            tokio::select! {
                () = refuse => unreachable!(),
                () = check => {}
            }
            Ok(agent)
        });
        tokio::time::timeout(STALL * 90, connected)
            .await
            .unwrap()
            .unwrap();
    }
}

/// The reader keeps up during a stall in a running turn: it gets one turn end,
/// then one session end, and nothing more.
#[tokio::test(start_paused = true)]
async fn nothing_comes_after_an_end_in_time() {
    let (client, agent) = Channel::duplex();
    let connected = Client.v1().connect_with(client, async move |cx| {
        let conn = Connection::in_memory(STALL);
        let (session, mut events) = attach(cx, Arc::clone(&conn), false);
        session.shared.turns.lock().begin(false);
        session
            .tx
            .send(Inbound::Cmd(Cmd::StartTurn {
                turn: TurnId::new(),
                content: (None, Vec::new()),
                echo: String::new(),
                attribution: (None, None),
                model_notice: None,
            }))
            .await
            .unwrap();
        assert!(matches!(
            events.recv().await,
            Some(HarnessEvent::Event(EventKind::TurnStarted { .. }))
        ));
        let token = session.shared.route_token.load(Ordering::Acquire);
        conn.router.overflowed_updates("synthetic-session", token);
        let mut ends = Vec::new();
        while let Some(event) = tokio::time::timeout(STALL * 9, events.recv())
            .await
            .expect("the stream ends")
        {
            match event {
                HarnessEvent::Event(EventKind::TurnEnded { outcome, .. })
                | HarnessEvent::LocalTurnEnd { outcome, .. } => {
                    assert!(matches!(outcome, TurnOutcome::Failed { .. }), "{outcome:?}");
                    ends.push("turn");
                }
                HarnessEvent::Exited { .. } | HarnessEvent::UnconfirmedExit { .. } => {
                    ends.push("session");
                }
                _ => {}
            }
        }
        assert_eq!(ends, ["turn", "session"]);
        Ok(agent)
    });
    tokio::time::timeout(STALL * 20, connected)
        .await
        .unwrap()
        .unwrap();
}

/// The caller of a failed open gets the error of the open, so the stream gets no end.
#[tokio::test(start_paused = true)]
async fn an_aborted_open_reports_no_end() {
    let (client, agent) = Channel::duplex();
    let connected = Client.v1().connect_with(client, async move |cx| {
        let (session, mut events) = attach(cx, Connection::in_memory(STALL), false);
        session.abort(false).await;
        assert!(session.shared.closed.load(Ordering::Acquire));
        let more = tokio::time::timeout(STALL, events.recv()).await;
        assert!(!matches!(more, Ok(Some(_))), "{more:?}");
        Ok(agent)
    });
    tokio::time::timeout(STALL * 9, connected)
        .await
        .unwrap()
        .unwrap();
}

/// The connection is lost and the store gives no answer, so the teardown is
/// cut: the reader still gets the end.
#[tokio::test(start_paused = true)]
async fn a_cut_teardown_still_gives_the_end() {
    let (client, _agent) = Channel::duplex();
    let connected = Client.v1().connect_with(client, async move |cx| {
        let conn = Connection::in_memory(STALL);
        let (launch, mut events) =
            launch_in_mode(cx, Arc::clone(&conn), false, PermissionMode::Ask);
        let journal = BoundJournal {
            journal: Arc::new(RestoreJournal {
                detach: true,
                hang: true,
                ..Default::default()
            }),
            key: NativeKey {
                namespace: Namespace {
                    agent: "mock".into(),
                    store: NativeStore::Primary,
                },
                native_id: "synthetic-session".into(),
            },
            session: SessionId::new(),
            generation: None,
        };
        let (inbox, rx) = mpsc::channel(SESSION_INBOX);
        let _session = launch
            .attach_owned(
                &acp::SessionId::new("synthetic-session"),
                Slot::in_memory(Arc::clone(&conn)),
                &inbox,
                rx,
                false,
                Attachment {
                    journal: Some(journal),
                    ..Attachment::default()
                },
            )
            .unwrap();
        conn.lose_in_memory(Lost::Crashed("synthetic loss".into()));
        let end = tokio::time::timeout(STALL * 4, events.recv()).await;
        assert!(
            matches!(
                &end,
                Ok(Some(HarnessEvent::UnconfirmedExit { error: Some(_) }))
            ),
            "{end:?}"
        );
        assert_eq!(tokio::time::timeout(STALL, events.recv()).await, Ok(None));
        Ok(())
    });
    tokio::time::timeout(STALL * 8, connected)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn native_close_timeout_does_not_wait_for_a_full_sink() {
    let (client, mut agent) = Channel::duplex();
    let connected = Client.v1().connect_with(client, async move |cx| {
        let conn = Connection::in_memory(STALL);
        let (session, _events) = attach(cx, Arc::clone(&conn), true);
        assert!(
            session
                .shared
                .sink
                .try_send(HarnessEvent::Event(notice_event(
                    Severity::Info,
                    "test_sink_full",
                    "Test occupied the sink",
                )))
        );
        session.close(CloseMode::Stop).await.unwrap();
        peer_message(&mut agent, "session/close").await;
        while !session.shared.closed.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(!conn.is_draining());
        Ok(agent)
    });
    tokio::time::timeout(STALL * 3, connected)
        .await
        .unwrap()
        .unwrap();
}

fn send_peer_frame(agent: &Channel, message: Value) {
    agent
        .tx
        .unbounded_send(TransportFrame::Single(
            serde_json::from_value(message).unwrap(),
        ))
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn notice_accuracy_peer_cancel_before_loss() {
    assert_form_resolution_on_loss(true).await;
}

#[tokio::test(start_paused = true)]
async fn notice_accuracy_close_cancels_form_despite_loss() {
    assert_form_resolution_on_loss(false).await;
}

async fn assert_form_resolution_on_loss(peer_cancel: bool) {
    const LOSS: &str = "Synthetic loss";
    let (client, mut agent) = Channel::duplex();
    let conn = Connection::in_memory(STALL);
    let (forms, mut work) = FormIngress::channel(Arc::clone(&conn.router), None);
    let exercise = async move |cx| {
        let (session, mut events) = attach(cx, Arc::clone(&conn), false);
        let sequence = session.shared.turns.lock().begin(false);
        session
            .tx
            .send(Inbound::Cmd(Cmd::StartTurn {
                turn: TurnId::new(),
                content: (None, Vec::new()),
                echo: String::new(),
                attribution: (None, None),
                model_notice: None,
            }))
            .await
            .unwrap();
        assert!(matches!(
            events.recv().await,
            Some(HarnessEvent::Event(EventKind::TurnStarted { .. }))
        ));
        assert!(matches!(
            events.recv().await,
            Some(HarnessEvent::Event(EventKind::ItemUpserted { .. }))
        ));

        send_peer_frame(
            &agent,
            json!({
                "jsonrpc":"2.0", "id":42, "method":"elicitation/create", "params": {
                    "sessionId":"synthetic-session", "mode":"form", "message":"Question",
                    "requestedSchema":{"type":"object","properties":{"text":{"type":"string"}}}
                }
            }),
        );
        let request = tokio::select! {
            _ = crate::router::Router::run_forms(&mut work, true) => panic!("form worker stopped"),
            event = events.recv() => match event {
                Some(HarnessEvent::Event(EventKind::ApprovalRequested { request })) => request.id,
                event => panic!("expected a shown form: {event:?}"),
            },
        };
        if peer_cancel {
            mark_peer_cancel_before_watcher(&session, &agent, request).await;
        }
        conn.lose_in_memory(Lost::Crashed(LOSS.into()));
        if !peer_cancel {
            gate_close_drain(&session, &mut events, sequence).await;
        }

        let Some(TransportFrame::Single(frame)) = agent.rx.next().await else {
            panic!("expected a form reply");
        };
        let reply = serde_json::to_value(frame).unwrap();
        assert_eq!(reply["id"], 42);
        assert_eq!(reply["result"]["action"], "cancel");

        let mut resolutions = 0;
        let mut peer_notices = 0;
        loop {
            match events.recv().await.expect("expected session exit") {
                HarnessEvent::Event(EventKind::ApprovalResolved {
                    request: resolved,
                    decision,
                }) => {
                    assert_eq!(resolved, request);
                    assert_eq!(decision, Decision::Cancelled);
                    resolutions += 1;
                }
                HarnessEvent::Event(EventKind::Notice { notice })
                    if notice.code == "acp_form_cancelled_by_agent" =>
                {
                    peer_notices += 1;
                }
                HarnessEvent::Event(EventKind::TurnEnded { .. })
                | HarnessEvent::LocalTurnEnd { .. } => {
                    assert_eq!(resolutions, 1, "the resolution must precede the turn end");
                }
                HarnessEvent::UnconfirmedExit { error } => {
                    assert_eq!(error.as_deref(), Some(LOSS));
                    break;
                }
                _ => {}
            }
        }
        assert_eq!(resolutions, 1);
        assert_eq!(
            peer_notices,
            usize::from(peer_cancel),
            "the peer reason must survive loss settlement"
        );
        Ok(agent)
    };
    let connected = Client
        .v1()
        .with_handler(forms)
        .connect_with(client, exercise);
    tokio::time::timeout(STALL * 3, connected)
        .await
        .unwrap()
        .unwrap();
}

async fn mark_peer_cancel_before_watcher(
    session: &AcpSession,
    agent: &Channel,
    request: RequestId,
) {
    let marker = {
        let mut pending = session.shared.pending.lock();
        let PendingForm {
            _stop_watcher: stop_watcher,
            responder,
            ..
        } = pending.forms.get_mut(&request).unwrap();
        *stop_watcher = CancellationToken::new().drop_guard();
        responder.cancellation.clone()
    };
    send_peer_frame(
        agent,
        json!({
            "jsonrpc":"2.0", "method":"$/cancel_request", "params":{"requestId":42}
        }),
    );
    marker.cancelled().await;
    assert!(marker.is_cancelled());
    assert!(session.shared.pending.lock().forms.contains_key(&request));
}

async fn gate_close_drain(session: &AcpSession, events: &mut EventStream, sequence: u64) {
    let close = session.close(CloseMode::Park);
    tokio::pin!(close);
    assert!(matches!(futures::poll!(close.as_mut()), Poll::Ready(Ok(_))));
    session
        .tx
        .try_send(Inbound::PromptDone {
            origin_route: session.shared.route_token.load(Ordering::Acquire),
            first_sequence: sequence,
            sequence,
            result: Ok(acp::PromptResponse::new(acp::StopReason::EndTurn)),
            settlement: None,
        })
        .unwrap();
    let drain_gate = session.tx.try_reserve().unwrap();
    session.tx.closed().await;
    assert!(session.shared.turns.lock().active.is_none());
    assert!(
        futures::poll!(std::pin::pin!(events.recv())).is_pending(),
        "the queued reply must not flush buffered form events while the drain is gated"
    );
    drop(drain_gate);
}

#[tokio::test(start_paused = true)]
async fn a_preempted_urgent_drain_keeps_the_model_fault_for_teardown() {
    let (sink, mut events) = fleet_harness::sink::channel(1);
    assert!(sink.try_send(HarnessEvent::Event(notice_event(
        Severity::Info,
        "sink_full",
        "Synthetic notice",
    ))));
    let urgent = Mutex::new(
        [HarnessEvent::ModelFault {
            origin: ModelReportOrigin::Open,
            revision: 0,
            standing: true,
            running: None,
            running_effort: None,
            reason: Some("Synthetic fault".into()),
        }]
        .into(),
    );
    {
        let drain = Actor::drain_urgent(&sink, &urgent);
        tokio::pin!(drain);
        assert!(futures::poll!(drain.as_mut()).is_pending());
    }
    assert!(events.recv().await.is_some());
    assert!(matches!(
        Actor::drain_urgent(&sink, &urgent).await,
        Flow::Continue
    ));
    assert!(matches!(
        tokio::time::timeout(STALL, events.recv()).await,
        Ok(Some(HarnessEvent::ModelFault { standing: true, .. }))
    ));
}

#[tokio::test(start_paused = true)]
async fn queued_form_is_cancelled_before_interrupt() {
    assert_form_reply_precedes_cancel(false).await;
}

#[tokio::test(start_paused = true)]
async fn queued_form_is_cancelled_before_close() {
    assert_form_reply_precedes_cancel(true).await;
}

#[tokio::test]
async fn regression_dropped_close_leaves_forms_running() {
    let (client, mut agent) = Channel::duplex();
    let conn = Connection::in_memory(STALL);
    let (forms, mut work) = FormIngress::channel(Arc::clone(&conn.router), None);
    tokio::time::timeout(STALL, Client.v1().with_handler(forms).connect_with(client, async move |cx| {
        let (session, mut events) = attach(cx, conn, false);
        session.shared.turns.lock().begin(false);
        session.tx.send(Inbound::Cmd(Cmd::StartTurn {
            turn: TurnId::new(), content: (None, Vec::new()), echo: String::new(), attribution: (None, None),
            model_notice: None,
        })).await.unwrap();
        assert!(matches!(events.recv().await, Some(HarnessEvent::Event(EventKind::TurnStarted { .. }))));
        assert!(events.recv().await.is_some());
        agent.tx.unbounded_send(TransportFrame::Single(serde_json::from_value(json!({
            "jsonrpc":"2.0", "id":42, "method":"elicitation/create", "params":{
                "sessionId":"synthetic-session", "mode":"form", "message":"Question",
                "requestedSchema":{"type":"object","properties":{"text":{"type":"string"}}}
            }
        })).unwrap())).unwrap();
        let request = tokio::select! {
            _ = crate::router::Router::run_forms(&mut work, true) => panic!("form worker stopped"),
            reply = agent.rx.next() => panic!("the uncommitted close answered the form: {reply:?}"),
            event = events.recv() => match event {
                Some(HarnessEvent::Event(EventKind::ApprovalRequested { request })) => request,
                event => panic!("expected the form to reach the person: {event:?}"),
            },
        };
        let reservations: Vec<_> = (0..SESSION_INBOX).map(|_| session.tx.try_reserve().unwrap()).collect();
        drop(session.close(CloseMode::Park));
        assert!(!session.shared.turns.lock().active.as_ref().unwrap().cancelled);
        assert!(!session.shared.closing.load(Ordering::Acquire));
        assert!(!session.shared.pending.lock().forms[&request.id].responder.answered());
        drop(reservations);
        session.respond(request.id, Decision::Cancelled).await.unwrap();
        let Some(TransportFrame::Single(reply)) = agent.rx.next().await else {
            panic!("expected the person's form reply");
        };
        let reply = serde_json::to_value(reply).unwrap();
        assert_eq!(reply["id"], 42);
        assert_eq!(reply["result"]["action"], "cancel");
        Ok(agent)
    })).await.unwrap().unwrap();
}

async fn assert_form_reply_precedes_cancel(close: bool) {
    let (client, mut agent) = Channel::duplex();
    let conn = Connection::in_memory(STALL);
    let (forms, work) = FormIngress::channel(Arc::clone(&conn.router), None);
    let dispatched = Arc::new(tokio::sync::Notify::new());
    let barrier = Arc::clone(&dispatched);
    Client
        .v1()
        .with_handler(forms)
        .on_receive_notification(
            async move |_: RawSessionUpdate, _cx| {
                barrier.notify_one();
                Ok(())
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .connect_with(client, async move |cx| {
            let _queued = work;
            let (session, mut events) = attach(cx, conn, false);
            session.shared.turns.lock().begin(false);
            session
                .tx
                .send(Inbound::Cmd(Cmd::StartTurn {
                    turn: TurnId::new(),
                    content: (None, Vec::new()),
                    echo: String::new(),
                    attribution: (None, None),
                    model_notice: None,
                }))
                .await
                .unwrap();
            assert!(matches!(
                events.recv().await,
                Some(HarnessEvent::Event(EventKind::TurnStarted { .. }))
            ));
            assert!(events.recv().await.is_some());
            for message in [
                json!({"jsonrpc":"2.0", "id":42, "method":"elicitation/create", "params":{
                    "sessionId":"synthetic-session", "mode":"form", "message":"Question",
                    "requestedSchema":{"type":"object","properties":{"text":{"type":"string"}}}
                }}),
                json!({"jsonrpc":"2.0", "method":"session/update", "params":{
                    "sessionId":"synthetic-barrier", "update":{}
                }}),
            ] {
                agent
                    .tx
                    .unbounded_send(TransportFrame::Single(
                        serde_json::from_value(message).unwrap(),
                    ))
                    .unwrap();
            }
            tokio::time::timeout(STALL, dispatched.notified())
                .await
                .unwrap();
            if close {
                session.close(CloseMode::Park).await.unwrap();
            } else {
                session.interrupt().await.unwrap();
            }
            let mut messages = Vec::new();
            for _ in 0..2 {
                let frame = tokio::time::timeout(STALL, agent.rx.next())
                    .await
                    .unwrap()
                    .unwrap();
                let TransportFrame::Single(message) = frame else {
                    panic!("expected one message");
                };
                let message = serde_json::to_value(message).unwrap();
                messages.push(message);
                if messages.len() == 1 {
                    assert_eq!(messages[0]["id"], 42, "{messages:?}");
                    assert_eq!(messages[0]["result"]["action"], "cancel");
                }
            }
            assert_eq!(messages[1]["method"], "session/cancel");
            Ok(())
        })
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn ingress_loss_during_dir_check_sends_no_new_or_fork_request() {
    use tokio::sync::Notify;
    let cwd = std::env::temp_dir();
    let cases = [
        "new", "fork", "auth", "deny", "early", "late", "held", "lost",
    ];
    for case in cases {
        let sign_in = matches!(case, "auth" | "deny");
        let is_fork = !sign_in && case != "new";
        let (conn, mut peer) = connect_prompt_peer(Connection::in_memory(STALL)).await;
        let up = conn.wait_ready().await.unwrap();
        let (mut ln, _ev) =
            launch_in_mode(up.cx.clone(), Arc::clone(&conn), false, PermissionMode::Ask);
        Arc::make_mut(&mut ln.agent).auth_method = Some("mock".into());
        let refuse = Arc::new(AtomicBool::new(false));
        let denied = Arc::clone(&refuse);
        ln.open_check = Some(Arc::new(move || {
            if denied.load(Ordering::Acquire) {
                return Err(HarnessError::Busy);
            }
            Ok(())
        }));
        let floor = Arc::new(AtomicU64::new(0));
        ln.authority = Some(AuthorityEpoch::now(Arc::clone(&floor)));
        let (entered, mut writer) = oneshot::channel();
        let (release, blocked) = oneshot::channel();
        let bridge = Arc::clone(conn.publications.as_ref().unwrap());
        *bridge.control_writer_gate.lock() = Some((entered, blocked));
        let end = Instant::now() + STALL / 2;
        let gd = if is_fork {
            conn.router.begin_fork(end, None).await.unwrap()
        } else {
            conn.router.begin_new(end, None).await.unwrap()
        };
        let (hit, go) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let gate = async {
            hit.notified().await;
            refuse.store(case == "early", Ordering::Release);
            if matches!(case, "new" | "fork") {
                tokio::time::advance(STALL).await;
            }
            go.notify_one();
            if sign_in {
                let request = peer.recv().await;
                assert_eq!(request["method"], "session/new");
                refuse.store(true, Ordering::Release);
                if case == "auth" {
                    tokio::time::advance(STALL / 2).await;
                }
                let code = i32::from(agent_client_protocol::ErrorCode::AUTH_REQUIRED);
                peer.send(json!({"jsonrpc":"2.0","id":request["id"],"error":{"code":code,"message":"login"}})).await;
            } else if matches!(case, "late" | "held" | "lost") {
                tokio::time::timeout(STALL, &mut writer)
                    .await
                    .unwrap()
                    .unwrap();
                floor.fetch_add(1, Ordering::SeqCst);
                // The RPC result of the refused request never arrives.
                let held = case == "held";
                bridge
                    .pause_sdk_until_response
                    .store(held, Ordering::Release);
                if case == "lost" {
                    tokio::time::advance(STALL / 2).await;
                }
                release.send(()).unwrap();
            }
        };
        let call = SENT_DIRS_GATE.scope((Arc::clone(&hit), Arc::clone(&go)), async {
            if is_fork {
                let (pr, sl) = (Arc::new(DispatchProof::default()), Slot::in_memory(conn));
                let dp = ForkDispatch {
                    source: "s",
                    guard: &gd,
                    late: None,
                    proof: Arc::clone(&pr),
                };
                let rs = fork_session(&ln, &cwd, vec![], None, &[], sl, dp).await;
                assert!(pr.suppress());
                rs.map(|_| ())
            } else {
                new_session(&ln, &cwd, vec![], None, &[], &gd)
                    .await
                    .map(|_| ())
            }
        });
        let (res, ()) = tokio::join!(call, gate);
        let refused = match case {
            "early" | "deny" => matches!(res, Err(HarnessError::Busy)),
            "late" | "held" => matches!(res, Err(HarnessError::AuthorityChanged)),
            _ => matches!(res, Err(HarnessError::Timeout("ACP provisional ingress"))),
        };
        assert!(refused, "{case}: {res:?}");
        if case == "held" {
            assert!(Instant::now() < end, "the refusal waited for the RPC");
        }
        if case == "early" {
            assert!(writer.try_recv().is_err());
        }
        let ms = Duration::from_millis(50);
        assert!(tokio::time::timeout(ms, peer.recv()).await.is_err());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_fork_check_does_not_stop_another_reply() {
    let budget = STALL * 30;
    let (conn, mut peer) = connect_prompt_peer(Connection::in_memory(budget)).await;
    let up = conn.wait_ready().await.unwrap();
    let (mut ln, _events) =
        launch_in_mode(up.cx.clone(), Arc::clone(&conn), false, PermissionMode::Ask);
    ln.tuning.new_session_timeout = budget;
    let entered = Arc::new(tokio::sync::Notify::new());
    let (release, gate) = std::sync::mpsc::channel::<()>();
    let (checking, gate) = (Arc::clone(&entered), Mutex::new(gate));
    ln.open_check = Some(Arc::new(move || {
        checking.notify_one();
        let _ = gate.lock().recv_timeout(STALL * 10);
        Ok(())
    }));
    let end = Instant::now() + budget;
    let guard = conn.router.begin_fork(end, None).await.unwrap();
    let cwd = std::env::temp_dir();
    let slot = Slot::in_memory(Arc::clone(&conn));
    let dispatch = ForkDispatch {
        source: "s",
        guard: &guard,
        late: None,
        proof: Arc::default(),
    };
    let fork = fork_session(&ln, &cwd, vec![], None, &[], slot, dispatch);
    let other = async {
        entered.notified().await;
        let request = acp::AuthenticateRequest::new("mock");
        let reply = up.cx.send_request(request).block_task();
        let sent = peer.recv().await;
        assert_eq!(sent["method"], "authenticate");
        peer.send(json!({"jsonrpc":"2.0","id":sent["id"],"result":{}}))
            .await;
        tokio::time::timeout(STALL * 5, reply)
            .await
            .expect("the slow check must not hold the connection")
            .unwrap();
        release.send(()).unwrap();
        let sent = peer.recv().await;
        assert_eq!(sent["method"], "session/fork");
        peer.send(json!({"jsonrpc":"2.0","id":sent["id"],"result":{"sessionId":"child"}}))
            .await;
    };
    let (result, ()) = Box::pin(async { tokio::join!(fork, other) }).await;
    assert_eq!(result.unwrap().0.id.0.as_ref(), "child");
}

#[tokio::test(start_paused = true)]
async fn long_limit_error_keeps_the_limit_and_shows_a_short_text() {
    let mut agent = AcpAgentConfig::new("synthetic-agent", "unused");
    agent.limit_stops = true;
    let conn = Connection::in_memory_with_config(STALL, agent);
    let (conn, mut peer) = connect_prompt_peer(conn).await;
    let up = conn.wait_ready().await.unwrap();
    let (session, mut events) = attach(up.cx.clone(), Arc::clone(&conn), false);
    session.shared.ready.store(true, Ordering::Release);
    let input = TurnInput::text("mail");
    session.start_turn(TurnId::new(), input).await.unwrap();
    let prompt = peer.recv().await;
    // The kind and the reset stand after the first 4 KiB.
    let message = format!(
        "Error 429, Details: [{} quotaResetDelay:3600s reason:QUOTA_EXHAUSTED]",
        "long ".repeat(1000)
    );
    peer.send(json!({"jsonrpc":"2.0","id":prompt["id"],"error":{"code":-32603,"message":message}}))
        .await;
    let mut limit = None;
    let shown = loop {
        let event = tokio::time::timeout(STALL, events.recv())
            .await
            .unwrap()
            .unwrap();
        match event {
            HarnessEvent::Event(EventKind::Notice { notice }) if notice.code == "rate_limited" => {
                limit = notice.limit;
            }
            HarnessEvent::Event(EventKind::TurnEnded {
                outcome: TurnOutcome::Failed { message, .. },
                ..
            }) => break message,
            _ => {}
        }
    };
    let limit = limit.expect("a long 429 message is still a limit");
    assert_eq!(limit.kind, Some(fleet_core::model::UsageLimitKind::Account));
    assert!(limit.resets_at.is_some());
    assert_eq!(shown, "session/prompt failed: [agent message too long]");
}
