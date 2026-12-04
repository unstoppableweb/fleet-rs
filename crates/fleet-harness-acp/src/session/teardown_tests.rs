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

thread_local! { static AT_PUBLICATION: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) }; }

pub(super) fn at_publication() {
    if let Some(probe) = AT_PUBLICATION.take() {
        probe();
    }
}

fn form_frame(id: u64) -> TransportFrame {
    TransportFrame::parse_json(&json!({"jsonrpc":"2.0","id":id,"method":"elicitation/create","params":{"sessionId":"synthetic-session","mode":"form","message":"Question","requestedSchema":{"type":"object","properties":{"text":{"type":"string"}}}}}).to_string())
}

#[tokio::test]
async fn the_first_form_after_publication_uses_the_new_turn() {
    for operation in ["start", "hook", "launch", "compact"] {
        let (client, mut peer) = Channel::duplex();
        let mut config = AcpAgentConfig::new("forms", "unused");
        config.compact_by_command = true;
        let conn = Connection::in_memory_with_config(STALL, config);
        let claims = Arc::clone(&conn.permission_claims);
        let (forms, mut work) =
            FormIngress::channel(Arc::clone(&conn.router), Some(Arc::clone(&claims)));
        let exercise = async move |cx| {
            let (launch, _) = launch_in_mode(cx, Arc::clone(&conn), false, PermissionMode::Ask);
            let (sink, mut events) = fleet_harness::sink::channel(64);
            let session = try_attach(&Launch { sink, ..launch }).unwrap();
            session.shared.ready.store(true, Ordering::Release);
            if operation == "compact" {
                conn.router.route_update("synthetic-session", json!({"sessionUpdate":"available_commands_update","availableCommands":[{"name":"compact","description":"Compact"}]})).await;
                assert!(matches!(
                    events.recv().await,
                    Some(HarnessEvent::Commands(_))
                ));
            }
            let old = TurnId::new();
            session
                .start_turn(old, TurnInput::text("first"))
                .await
                .unwrap();
            let first = peer_message(&mut peer, "session/prompt").await;
            let Some(TransportFrame::Single(agent_client_protocol::RawJsonRpcMessage::Request(
                held,
            ))) = claims.ingress_for_test(form_frame(41))
            else {
                panic!("expected form claim");
            };
            session.interrupt().await.unwrap();
            peer_message(&mut peer, "session/cancel").await;
            send_peer_frame(
                &peer,
                json!({"jsonrpc":"2.0","id":first,"result":{"stopReason":"cancelled"}}),
            );
            while !matches!(
                events.recv().await.unwrap(),
                HarnessEvent::Event(EventKind::TurnEnded { .. })
                    | HarnessEvent::LocalTurnEnd { .. }
            ) {}
            let (ready, start) = std::sync::mpsc::sync_channel(0);
            let (admitted, result) = std::sync::mpsc::channel();
            let ingress = Arc::clone(&claims);
            let peer_thread = std::thread::spawn(move || {
                start.recv_timeout(Duration::from_secs(5)).unwrap();
                let frame = ingress.ingress_for_test(form_frame(42));
                let _ = admitted.send(());
                frame
            });
            AT_PUBLICATION.set(Some(Box::new(move || {
                ready.send(()).unwrap();
                let _ = result.recv_timeout(Duration::from_millis(100));
            })));
            let turn = TurnId::new();
            let input = TurnInput::text("next");
            match operation {
                "compact" => session.compact(turn, None).await,
                "launch" => {
                    session
                        .start_launch_turn(
                            turn,
                            input,
                            None,
                            Some(&|_| None),
                            &LaunchCancellation::new(CancellationToken::new()),
                        )
                        .await
                }
                "hook" => {
                    session
                        .start_turn_with_model(turn, input, None, Some(&|_| None))
                        .await
                }
                _ => session.start_turn(turn, input).await,
            }
            .unwrap();
            let frame = peer_thread
                .join()
                .unwrap()
                .expect("the new turn admits the form at publication");
            assert!(claims.sdk_claim(&held.id).is_none());
            peer.tx.unbounded_send(frame).unwrap();
            peer_message(&mut peer, "session/prompt").await;
            let delivery = async {
                if operation == "compact" {
                    let Some(TransportFrame::Single(response)) = peer.rx.next().await else {
                        panic!("expected form reply");
                    };
                    assert_eq!(
                        serde_json::to_value(response).unwrap()["result"]["action"],
                        "cancel"
                    );
                } else {
                    while let Some(event) = events.recv().await {
                        if let HarnessEvent::Event(EventKind::ApprovalRequested { request }) = event
                        {
                            assert_eq!(request.turn, turn);
                            return;
                        }
                    }
                    panic!("expected form on the new turn");
                }
            };
            tokio::select! {
                _ = crate::router::Router::run_forms(&mut work, true) => panic!("form worker stopped"),
                result = tokio::time::timeout(Duration::from_secs(5), delivery) => result.unwrap(),
            }
            Ok(peer)
        };
        tokio::time::timeout(
            Duration::from_secs(10),
            Client
                .v1()
                .with_handler(forms)
                .connect_with(client, exercise),
        )
        .await
        .unwrap()
        .unwrap();
    }
}

async fn test_slot(
    pool: &crate::pool::Pool,
    conn: &Connection,
    mode: PermissionMode,
    native: Option<&str>,
) -> Result<Slot, HarnessError> {
    pool.acquire(crate::pool::Placement {
        agent: &conn.agent,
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
    let session = attach_on_pool(launch, pool).await;
    staging.finish(end).await.unwrap();
    session
}

async fn attach_on_pool(launch: &Launch, pool: &crate::pool::Pool) -> Arc<AcpSession> {
    let slot = test_slot(pool, &launch.conn, PermissionMode::Ask, None)
        .await
        .unwrap();
    let (inbox, rx) = mpsc::channel(SESSION_INBOX);
    launch
        .attach(
            &acp::SessionId::new("synthetic-session"),
            slot,
            &inbox,
            rx,
            false,
            None,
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
    let native = conn.agent.antigravity_preset.is_some();
    let launch = Launch {
        build_check: None,
        cx,
        agent: Arc::clone(&conn.agent),
        conn,
        caps: AgentCaps {
            close,
            agent_name: native.then(|| "Antigravity ACP Server".into()),
            agent_version: native.then(|| "1.5.0".into()),
            ..AgentCaps::default()
        },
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

#[tokio::test(start_paused = true)]
async fn trailing_prompt_refusal_precedes_inbox_admission() {
    check_trailing_prompt(true).await;
}

#[tokio::test(start_paused = true)]
async fn trailing_prompt_can_settle_before_send() {
    check_trailing_prompt(false).await;
}

async fn check_trailing_prompt(hold_inbox: bool) {
    with_trailing_prompt(async |session, peer, key| {
        let send = session.start_turn(TurnId::new(), TurnInput::text("next"));
        tokio::pin!(send);
        if hold_inbox {
            let _permits = session.tx.try_reserve_many(session.tx.capacity()).unwrap();
            let start = Instant::now();
            let error = send.await.unwrap_err();
            assert!(error.to_string().contains("superseded"), "{error}");
            assert!(start.elapsed() >= CONFIRM_BUDGET);
        } else {
            assert!(futures::poll!(&mut send).is_pending());
            tokio::time::advance(CONFIRM_BUDGET / 2).await;
            assert!(futures::poll!(&mut send).is_pending());
            session
                .shared
                .conn
                .prompts
                .settled("synthetic-session", key);
            send.await.unwrap();
            peer_message(peer, "session/prompt").await;
        }
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn prompt_admission_shares_the_entry_deadline() {
    for operation in ["start", "compact", "steer"] {
        with_trailing_prompt(async |session, peer, key| {
            let shared = &session.shared;
            let permits = session.tx.try_reserve_many(session.tx.capacity()).unwrap();
            let connection = if operation == "steer" {
                shared.conn.prompts.settled("synthetic-session", key);
                shared.ready.store(true, Ordering::Release);
                let connection = shared
                    .conn
                    .router
                    .begin_new(Instant::now() + CONFIRM_BUDGET, None)
                    .await
                    .unwrap();
                shared.turns.lock().begin(false);
                Some(connection)
            } else {
                None
            };
            let config = shared.config.lock().await;
            let send = async {
                match operation {
                    "start" => {
                        session
                            .start_turn(TurnId::new(), TurnInput::text("next"))
                            .await
                    }
                    "compact" => session.compact(TurnId::new(), None).await,
                    _ => session.steer(TurnInput::text("next")).await,
                }
            };
            tokio::pin!(send);
            assert!(futures::poll!(&mut send).is_pending(), "{operation}");
            tokio::time::advance(ENQUEUE_BUDGET / 2).await;
            if connection.is_none() {
                shared.conn.prompts.settled("synthetic-session", key);
            }
            drop(connection);
            assert!(futures::poll!(&mut send).is_pending(), "{operation}");
            tokio::time::advance(ENQUEUE_BUDGET / 2).await;
            let Poll::Ready(Err(error)) = futures::poll!(&mut send) else {
                panic!("{operation} received a second budget");
            };
            assert!(
                matches!(error, HarnessError::NotDispatched(_)),
                "{operation}: {error:?}"
            );
            drop((config, permits));
            tokio::task::yield_now().await;
            assert!(futures::poll!(peer.rx.next()).is_pending());
        })
        .await;
    }
}

#[tokio::test(start_paused = true)]
async fn trailing_prompt_bounds_the_named_choice_wait() {
    with_trailing_prompt(async |session, _, _| {
        session
            .shared
            .set_surface(None, Some(tests::agent_options()));
        let change = session.apply_named(Named::Model, "smart");
        tokio::pin!(change);
        assert!(futures::poll!(&mut change).is_pending());
        tokio::time::advance(CONFIRM_BUDGET).await;
        let Poll::Ready(Err(fault)) = futures::poll!(change) else {
            panic!("model choice did not fail within the confirmation budget");
        };
        assert_eq!(fault.code, "model_select_failed");
        assert!(fault.message.contains("still pending"), "{}", fault.message);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn trailing_prompt_bounds_the_initial_mode_wait() {
    with_trailing_prompt(async |session, _, _| {
        *session.shared.modes.lock() = tests::surface("default", &["default", "plan"]);
        let mut spec = SessionSpec::new(SessionId::new(), HarnessKind::Acp, std::env::temp_dir());
        spec.permission_mode = PermissionMode::Plan;
        let mut events = Vec::new();
        let change = session.enforce_initial_mode(&spec, &mut events);
        tokio::pin!(change);
        assert!(futures::poll!(&mut change).is_pending());
        tokio::time::advance(CONFIRM_BUDGET).await;
        let Poll::Ready(Err(HarnessError::Unavailable(reason))) = futures::poll!(change) else {
            panic!("mode change did not fail within the confirmation budget");
        };
        assert!(reason.contains("still pending"), "{reason}");
    })
    .await;
}

async fn with_trailing_prompt(check: impl AsyncFnOnce(&AcpSession, &mut Channel, PromptKey)) {
    let (client, mut peer) = Channel::duplex();
    Client
        .v1()
        .connect_with(client, async move |cx| {
            let mut agent = AcpAgentConfig::new(ANTIGRAVITY_ID, "unused");
            agent.antigravity_preset = Some(fleet_core::endpoint::AntigravityPreset::Explicit);
            agent.steer_by_prompt = true;
            agent.compact_by_command = true;
            let mut conn = Connection::in_memory_with_config(STALL, agent);
            Arc::get_mut(&mut conn).unwrap().prompts = crate::guard::ProcessPrompts::new(true);
            let (session, _events) = attach(cx, Arc::clone(&conn), false);
            let key = PromptKey {
                route: 0,
                turn: 0,
                sequence: 0,
            };
            conn.prompts.sent(&session.shared.acp_id.0, key);
            check(&session, &mut peer, key).await;
            conn.prompts.exited();
            Ok(peer)
        })
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn mode_write_waits_for_peer_evidence_after_a_timeout() {
    for config in [false, true] {
        for result in ["success", "error", "loss"] {
            with_mode_peer(async |session, peer, _| {
                let shared = &session.shared;
                if config { shared.modes.lock().kind = ModeKind::ConfigOption("mode".into()); }
                let write = session.set_permission_mode(PermissionMode::Plan);
                tokio::pin!(write);
                assert!(futures::poll!(&mut write).is_pending());
                let request = peer_message(peer, if config { "session/set_config_option" } else { "session/set_mode" }).await;
                tokio::time::advance(STALL * 2).await;
                assert!(write.await.is_err());
                let fence = &shared.conn.settings_fence;
                assert!(fence.unsettled("synthetic-session"));
                assert!(restore_exchange(Some(fence), "synthetic-session", async { Ok(()) }).await.is_err());
                assert!(session.set_permission_mode(PermissionMode::Plan).await.is_err());
                assert!(session.start_turn(TurnId::new(), TurnInput::text("next")).await.is_err());
                assert!(session.compact(TurnId::new(), None).await.is_err());
                assert!(session.steer(TurnInput::text("extra")).await.is_err());
                assert!(session.choose_settings(Some("smart".into()), None).await.is_err());
                assert!(futures::poll!(peer.rx.next()).is_pending());
                if result == "loss" {
                    peer.tx.close_channel();
                    tokio::time::timeout(STALL, fence.settled("synthetic-session")).await.unwrap();
                    assert!(fence.unsettled("synthetic-session"));
                    assert!(restore_exchange(Some(fence), "synthetic-session", async { Ok(()) }).await.is_err());
                    fence.confirm_exit();
                    assert!(!fence.unsettled("synthetic-session"));
                    return;
                }
                let success = result == "success";
                let mut response = json!({"jsonrpc":"2.0", "id":request});
                if success {
                    response["result"] = if config { json!({"configOptions":[{"id":"mode", "name":"Mode", "type":"select", "category":"mode", "currentValue":"plan", "options":[]}]}) } else { json!({}) };
                } else { response["error"] = json!({"code":-32603, "message":"refused"}); }
                send_peer_frame(peer, response);
                tokio::time::timeout(STALL, fence.wait_for_proof("synthetic-session")).await.unwrap();
                assert!(!shared.turns.lock().automatic);
                assert_eq!(shared.modes.lock().confirmed.as_deref(), Some(if success { "plan" } else { "bypassPermissions" }));
            }).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn mode_write_uses_the_reported_mode_and_withdraws_on_refusal() {
    with_mode_peer(async |session, _, _| {
        let shared = &session.shared;
        let first = shared.turns.lock().begin(false);
        for sequence in [first, first + 1] {
            shared.conn.prompts.sent(
                &shared.acp_id.0,
                PromptKey {
                    route: shared.route_token.load(Ordering::Acquire),
                    turn: first,
                    sequence,
                },
            );
        }
        assert!(
            session
                .try_begin_mode_edit(PermissionMode::FullAccess)
                .is_err()
        );
        assert!(!shared.turns.lock().automatic);
    })
    .await;
    with_mode_peer(async |session, _, _| {
        let edit = session
            .try_begin_mode_edit(PermissionMode::FullAccess)
            .unwrap();
        let router = &session.shared.conn.router;
        let _opening = router
            .begin_new(Instant::now() + STALL, None)
            .await
            .unwrap();
        assert!(
            session
                .set_permission_mode_for(PermissionMode::FullAccess, edit)
                .await
                .is_err()
        );
        assert!(!session.shared.turns.lock().automatic);
    })
    .await;
    for current in [Some("default"), None] {
        with_mode_peer(async |session, peer, _| {
            session.shared.modes.lock().kind = ModeKind::ConfigOption("mode".into());
            let write = session.set_permission_mode(PermissionMode::Plan);
            tokio::pin!(write);
            assert!(futures::poll!(&mut write).is_pending());
            let id = peer_message(peer, "session/set_config_option").await;
            let options: Vec<_> = current.into_iter().map(|mode| json!({"id":"mode", "name":"Mode", "type":"select", "category":"mode", "currentValue":mode, "options":[]})).collect();
            send_peer_frame(peer, json!({"jsonrpc":"2.0", "id":id, "result":{"configOptions":options}}));
            assert!(write.await.is_err());
            assert_eq!(session.shared.modes.lock().confirmed.as_deref(), current);
            assert!(!session.shared.turns.lock().automatic);
        }).await;
    }
}

#[tokio::test(start_paused = true)]
async fn mode_write_rechecks_the_reserved_edit_and_the_running_prompt() {
    for operation in ["start", "compact", "choice", "held choice"] {
        with_option_peer(true, async |session, peer, _| {
            let shared = &session.shared;
            let turn = TurnId::new();
            let hold = (operation == "held choice").then(|| "choose a model".to_owned());
            shared.options.lock().hold.clone_from(&hold);
            shared.options.lock().startup_effort_turn = Some(turn);
            let edit = session
                .try_begin_mode_edit(PermissionMode::Plan)
                .unwrap()
                .unwrap();
            let submit = || async {
                match operation {
                    "start" => session.start_turn(turn, TurnInput::text("next")).await,
                    "compact" => session.compact(turn, None).await,
                    _ => session
                        .choose_settings(Some("fast".into()), None)
                        .await
                        .map(|_| ()),
                }
            };
            assert!(submit().await.is_err());
            assert_eq!(shared.options.lock().hold, hold, "{operation}");
            assert_eq!(shared.options.lock().startup_effort_turn, Some(turn));
            assert!(!shared.turn_reserved.load(Ordering::Acquire));
            assert!(!shared.conn.settings_fence.unsettled("synthetic-session"));
            assert!(futures::poll!(peer.rx.next()).is_pending());
            session.end_mode_edit(edit);
            let retry = submit();
            tokio::pin!(retry);
            assert!(futures::poll!(&mut retry).is_pending());
            let request = peer_message(peer, "session/set_config_option").await;
            confirm_fast(session, peer, request).await;
            retry.await.unwrap();
        })
        .await;
    }
    for ended in [true, false] {
        with_mode_peer(async |session, peer, _| {
            let shared = &session.shared;
            session.compact(TurnId::new(), None).await.unwrap();
            peer_message(peer, "session/prompt").await;
            let edit = session
                .try_begin_mode_edit(PermissionMode::Plan)
                .unwrap()
                .unwrap();
            let config = shared.config.lock().await;
            let write = session.set_permission_mode_for(PermissionMode::Plan, Some(edit));
            tokio::pin!(write);
            assert!(futures::poll!(&mut write).is_pending());
            if ended {
                tokio::time::advance(STALL * 2).await;
                tokio::task::yield_now().await;
                assert!(!shared.turns.lock().busy());
            }
            drop(config);
            if ended {
                assert!(write.await.is_err());
                while let Poll::Ready(Some(TransportFrame::Single(message))) =
                    futures::poll!(peer.rx.next())
                {
                    assert_ne!(
                        serde_json::to_value(message).unwrap()["method"],
                        "session/set_mode"
                    );
                }
            } else {
                assert!(futures::poll!(&mut write).is_pending());
                let id = peer_message(peer, "session/set_mode").await;
                send_peer_frame(peer, json!({"jsonrpc":"2.0","id":id,"result":{}}));
                write.await.unwrap();
                assert!(
                    session
                        .set_permission_mode_for(PermissionMode::Plan, Some(edit))
                        .await
                        .is_err()
                );
            }
            assert!(!shared.turns.lock().automatic);
        })
        .await;
    }
}

async fn with_mode_peer(check: impl AsyncFnOnce(&AcpSession, &mut Channel, &mut EventStream)) {
    with_option_peer(false, check).await;
}

async fn with_option_peer(
    guarded: bool,
    check: impl AsyncFnOnce(&AcpSession, &mut Channel, &mut EventStream),
) {
    let (client, mut peer) = Channel::duplex();
    Client.v1().connect_with(client, async move |cx| {
        let mut agent = AcpAgentConfig::new(ANTIGRAVITY_ID, "unused");
        agent.require_model = guarded;
        agent.antigravity_preset = Some(fleet_core::endpoint::AntigravityPreset::Explicit);
        agent.steer_by_prompt = true;
        agent.compact_by_command = true;
        let mut conn = Connection::in_memory_with_config(STALL, agent);
        Arc::get_mut(&mut conn).unwrap().prompts = crate::guard::ProcessPrompts::new(true);
        let (mut launch, _) = launch_in_mode(cx, Arc::clone(&conn), false, PermissionMode::FullAccess);
        let (sink, mut events) = fleet_harness::sink::channel(64);
        launch.sink = sink;
        let session = try_attach(&launch).unwrap();
        session.shared.ready.store(true, Ordering::Release);
        session.shared.set_surface(None, Some(tests::agent_options()));
        if guarded { session.shared.options.lock().want_model = Some("fast".into()); }
        *session.shared.modes.lock() = tests::surface("bypassPermissions", &["default", "plan", "bypassPermissions"]);
        conn.router.route_update("synthetic-session", json!({"sessionUpdate":"available_commands_update","availableCommands":[{"name":"compact","description":"Compact"}]})).await;
        assert!(matches!(events.recv().await, Some(HarnessEvent::Commands(_))));
        check(&session, &mut peer, &mut events).await;
        conn.prompts.exited();
        Ok(peer)
    }).await.unwrap();
}

async fn confirm_fast(session: &AcpSession, peer: &mut Channel, request: Value) {
    send_peer_frame(
        peer,
        json!({"jsonrpc":"2.0", "id":request, "result":{"configOptions":tests::agent_options()}}),
    );
    session
        .shared
        .conn
        .settings_fence
        .wait_for_proof("synthetic-session")
        .await;
}

#[tokio::test(start_paused = true)]
async fn prompt_publication_uses_the_entry_deadline() {
    with_option_peer(false, async |session, peer, _| {
        let compact = session.compact(TurnId::new(), None);
        tokio::pin!(compact);
        assert!(futures::poll!(&mut compact).is_pending());
        peer_message(peer, "session/prompt").await;
        tokio::time::advance(ENQUEUE_BUDGET).await;
        compact.await.unwrap();
    })
    .await;
    for compact in [false, true] {
        with_option_peer(false, async |session, peer, _| {
            let router = &session.shared.conn.router;
            let admission = router.begin_new(Instant::now() + ENQUEUE_BUDGET, None).await.unwrap();
            let submit = || async {
                if compact { session.compact(TurnId::new(), None).await }
                else { session.start_turn(TurnId::new(), TurnInput::text("next")).await }
            };
            let error = submit().await.unwrap_err();
            assert!(matches!(error, HarnessError::NotDispatched(ref cause) if matches!(**cause, HarnessError::Timeout("ACP connection admission"))), "{error:?}");
            drop(admission);
            assert!(!session.shared.turn_reserved.load(Ordering::Acquire));
            assert!(futures::poll!(peer.rx.next()).is_pending());
            submit().await.unwrap();
            peer_message(peer, "session/prompt").await;
        }).await;
    }
    for operation in [
        "inbox",
        "effort",
        "commit",
        "compact acceptance",
        "queued compact",
        "reserved mode",
    ] {
        with_option_peer(true, async |session, peer, events| {
            let shared = &session.shared;
            if operation == "reserved mode" {
                let edit = session.try_begin_mode_edit(PermissionMode::Plan).unwrap();
                tokio::time::advance(ENQUEUE_BUDGET).await;
                assert!(
                    session
                        .set_permission_mode_for(PermissionMode::Plan, edit)
                        .await
                        .is_err()
                );
            } else {
                let compact = operation.contains("compact");
                let room = (operation == "inbox")
                    .then(|| session.tx.try_reserve_many(session.tx.capacity()).unwrap());
                if operation == "effort" {
                    shared.options.lock().want_effort = Some("low".into());
                }
                let (hook_ready, confirmed) = std::sync::mpsc::channel();
                let hook = |event: TurnModelEvent<'_>| {
                    if operation == "commit" && matches!(event, TurnModelEvent::Confirmed(_)) {
                        hook_ready.send(()).unwrap();
                    }
                    None
                };
                let send = async {
                    if compact {
                        session.compact(TurnId::new(), None).await
                    } else {
                        session
                            .dispatch_prompt(
                                TurnId::new(),
                                TurnInput::text("next"),
                                None,
                                Some(&hook),
                                None,
                            )
                            .await
                    }
                };
                tokio::pin!(send);
                assert!(futures::poll!(&mut send).is_pending());
                tokio::time::advance(ENQUEUE_BUDGET / 2).await;
                drop(room);
                assert!(futures::poll!(&mut send).is_pending());
                let request = peer_message(peer, "session/set_config_option").await;
                if operation != "inbox" {
                    confirm_fast(session, peer, request.clone()).await;
                }
                let room = (operation == "compact acceptance")
                    .then(|| session.tx.try_reserve_many(session.tx.capacity()).unwrap());
                if compact {
                    assert!(futures::poll!(&mut send).is_pending());
                }
                let fence_thread = if operation == "commit" {
                    events.fence_turn_enqueues();
                    let fence = shared.sink.turn_enqueue_fence();
                    let runtime = tokio::runtime::Handle::current();
                    let (locked, ready) = std::sync::mpsc::sync_channel(0);
                    let thread = std::thread::spawn(move || {
                        let _runtime = runtime.enter();
                        fence.commit(TurnId::new(), || {
                            locked.send(()).unwrap();
                            confirmed.recv_timeout(Duration::from_secs(5)).unwrap();
                            let _ = futures::FutureExt::now_or_never(tokio::time::advance(ENQUEUE_BUDGET));
                            Ok(())
                        }).unwrap();
                    });
                    ready.recv_timeout(Duration::from_secs(5)).unwrap();
                    Some(thread)
                } else {
                    tokio::time::advance(ENQUEUE_BUDGET / 2).await;
                    None
                };
                if operation == "queued compact" {
                    shared.conn.router.route_update("synthetic-session", json!({"sessionUpdate":"available_commands_update","availableCommands":[]})).await;
                    assert!(matches!(events.recv().await, Some(HarnessEvent::Commands(_))));
                }
                let Poll::Ready(Err(error)) = futures::poll!(&mut send) else {
                    panic!("{operation} accepted or waited beyond the deadline");
                };
                if operation == "inbox" {
                    assert!(matches!(error, HarnessError::Unavailable(ref why) if why.contains("unanswered")), "{error:?}");
                } else {
                    assert!(matches!(error, HarnessError::NotDispatched(_)), "{operation}: {error:?}");
                }
                if let Some(thread) = fence_thread { thread.join().unwrap(); }
                if operation == "inbox" {
                    assert!(shared.conn.settings_fence.unsettled("synthetic-session"));
                    confirm_fast(session, peer, request).await;
                }
                drop(room);
            }
            tokio::task::yield_now().await;
            assert!(
                futures::poll!(peer.rx.next()).is_pending(),
                "late request: {operation}"
            );
            assert!(!shared.turn_reserved.load(Ordering::Acquire));
            assert!(shared.turns.lock().active.is_none());
            assert_eq!(shared.turns.lock().next_sequence, 0);
            assert!(!shared.conn.prompts.pending("synthetic-session"));
            while let Some(event) = events.try_recv() {
                assert!(!matches!(event, HarnessEvent::Event(EventKind::TurnStarted { .. } | EventKind::TurnEnded { .. }) | HarnessEvent::LocalTurnEnd { .. }));
            }
        })
        .await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_guarded_prompt_uses_the_observed_pair_at_publication() {
    for compact in [false, true] {
        for (model, effort) in [("smart", "low"), ("fast", "high"), ("fast", "low")] {
            with_option_peer(true, async |session, peer, events| {
                let send = async {
                    if compact { session.compact(TurnId::new(), None).await }
                    else { session.start_turn(TurnId::new(), TurnInput::text("next")).await }
                };
                tokio::pin!(send);
                assert!(futures::poll!(&mut send).is_pending());
                let request = peer_message(peer, "session/set_config_option").await;
                confirm_fast(session, peer, request).await;
                let mut values = serde_json::to_value(tests::agent_options()).unwrap();
                values[0]["currentValue"] = model.into();
                values[1]["currentValue"] = effort.into();
                let router = &session.shared.conn.router;
                router.route_update("synthetic-session", json!({"sessionUpdate":"config_option_update","configOptions":values})).await;
                if compact { assert!(futures::poll!(&mut send).is_pending()); }
                router.route_update("synthetic-session", json!({"sessionUpdate":"available_commands_update","availableCommands":[{"name":"compact","description":"Compact now"}]})).await;
                while !matches!(events.recv().await.unwrap(), HarnessEvent::Commands(_)) {}
                assert_eq!(current_of(&session.shared.options.lock().values, Named::Model), Some(model));
                let matches = model == "fast" && effort == "low";
                assert_eq!(send.await.is_ok(), matches);
                if matches { peer_message(peer, "session/prompt").await; }
                else {
                    assert!(futures::poll!(peer.rx.next()).is_pending());
                    assert!(!session.shared.turn_reserved.load(Ordering::Acquire));
                    assert!(session.shared.turns.lock().active.is_none());
                }
            }).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_prompt_without_a_reply_handler_does_not_start_or_end_a_turn() {
    for operation in ["start", "plain start", "steer", "compact"] {
        let (client, mut peer) = Channel::duplex();
        let mut agent = AcpAgentConfig::new(ANTIGRAVITY_ID, "unused");
        agent.antigravity_preset = Some(fleet_core::endpoint::AntigravityPreset::Explicit);
        agent.steer_by_prompt = true;
        agent.compact_by_command = true;
        let mut conn = Connection::in_memory_with_config(STALL, agent);
        Arc::get_mut(&mut conn).unwrap().prompts =
            crate::guard::ProcessPrompts::new(operation != "plain start");
        let (session, mut events, mut peer) = Client.v1().connect_with(client, async move |cx| {
            let (session, mut events) = attach(cx, conn, false);
            session.shared.ready.store(true, Ordering::Release);
            if operation == "steer" {
                session.start_turn(TurnId::new(), TurnInput::text("first")).await.unwrap();
                peer_message(&mut peer, "session/prompt").await;
                while !matches!(events.recv().await, Some(HarnessEvent::Event(EventKind::ItemUpserted { .. }))) {}
            } else {
                if operation == "compact" {
                    session.shared.conn.router.route_update("synthetic-session", json!({"sessionUpdate":"available_commands_update","availableCommands":[{"name":"compact","description":"Compact"}]})).await;
                    assert!(matches!(events.recv().await, Some(HarnessEvent::Commands(_))));
                }
                session.start_turn(TurnId::new(), TurnInput::text("first")).await.unwrap();
                let first = peer_message(&mut peer, "session/prompt").await;
                while !matches!(events.recv().await, Some(HarnessEvent::Event(EventKind::ItemUpserted { .. }))) {}
                session.interrupt().await.unwrap();
                peer_message(&mut peer, "session/cancel").await;
                send_peer_frame(&peer, json!({"jsonrpc":"2.0","id":first,"result":{"stopReason":"cancelled"}}));
                while !matches!(events.recv().await.unwrap(), HarnessEvent::Event(EventKind::TurnEnded { .. }) | HarnessEvent::LocalTurnEnd { .. }) {}
            }
            Ok((session, events, peer))
        }).await.unwrap();
        let result = match operation {
            "steer" => session.steer(TurnInput::text("second")).await,
            "compact" => session.compact(TurnId::new(), None).await,
            _ => {
                session
                    .start_turn(TurnId::new(), TurnInput::text("first"))
                    .await
            }
        };
        assert!(
            matches!(result, Err(HarnessError::NotDispatched(_))),
            "{operation}: {result:?}"
        );
        assert_eq!(session.shared.turns.lock().busy(), operation == "steer");
        if operation != "steer" {
            let refused = session
                .shared
                .conn
                .permission_claims
                .refusal_for_test(form_frame(43));
            assert_eq!(refused["id"], 43);
            assert_eq!(
                refused["error"]["code"],
                json!(agent_client_protocol::ErrorCode::REQUEST_CANCELLED)
            );
            assert!(!session.shared.turn_reserved.load(Ordering::Acquire));
            assert_eq!(session.shared.turns.lock().next_sequence, 1);
        }
        assert_eq!(
            session.shared.conn.prompts.pending("synthetic-session"),
            operation == "steer"
        );
        assert!(futures::poll!(std::pin::pin!(events.recv())).is_pending());
        assert!(peer.rx.next().await.is_none());
        session.shared.conn.prompts.exited();
    }
}

#[tokio::test(start_paused = true)]
async fn rejected_compaction_releases_the_idle_route_before_waking_the_caller() {
    use std::task::{Context, Wake, Waker};

    struct PlacementAtWake {
        router: Arc<crate::router::Router>,
        prompts: Arc<crate::guard::ProcessPrompts>,
        fenced: AtomicBool,
        eligible: AtomicBool,
        called: tokio::sync::Notify,
    }

    impl Wake for PlacementAtWake {
        fn wake(self: Arc<Self>) {
            self.fenced
                .store(self.prompts.pending("synthetic-session"), Ordering::Release);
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
            prompts: Arc::clone(&conn.prompts),
            fenced: AtomicBool::new(false),
            eligible: AtomicBool::new(false),
            called: tokio::sync::Notify::new(),
        });
        let waker = Waker::from(Arc::clone(&at_wake));
        let (reply, mut decision) = oneshot::channel();
        assert!(std::pin::Pin::new(&mut decision)
            .poll(&mut Context::from_waker(&waker))
            .is_pending());
        session.tx.try_send(Inbound::Cmd(Cmd::Compact {
            turn: TurnId::new(),
            deadline: Instant::now() + STALL,
            epoch: None,
            reply,
        })).unwrap();
        tokio::time::timeout(STALL, at_wake.called.notified()).await.unwrap();
        let decision = decision.try_recv().unwrap();
        assert!(matches!(decision, Err(HarnessError::Unavailable(message)) if message.contains("cancelled prompts")));
        assert!(at_wake.eligible.load(Ordering::Acquire));
        conn.prompts.settled("synthetic-session", crate::guard::PromptKey {
            route: session.shared.route_token.load(Ordering::Acquire), turn: 1, sequence: 1,
        });
        let (reply, mut decision) = oneshot::channel();
        assert!(std::pin::Pin::new(&mut decision).poll(&mut Context::from_waker(&waker)).is_pending());
        session.tx.try_send(Inbound::Cmd(Cmd::Compact { turn: TurnId::new(), deadline: Instant::now() + STALL, epoch: None, reply })).unwrap();
        tokio::time::timeout(STALL, at_wake.called.notified()).await.unwrap();
        decision.try_recv().unwrap().unwrap();
        assert!(at_wake.fenced.load(Ordering::Acquire), "settings were not fenced at acceptance");
        conn.prompts.exited();
        Ok(peer)
    }).await.unwrap();
}

#[tokio::test]
async fn idle_init_bookkeeping_does_not_displace_a_shared_open() {
    use std::task::{Context, Waker};

    let (client, peer) = Channel::duplex();
    Client
        .v1()
        .connect_with(client, async move |cx| {
            let conn = Connection::in_memory_pooled(STALL);
            let pool = crate::pool::Pool::with_test_connection(Arc::clone(&conn));
            let (session, _events) = attach(cx, Arc::clone(&conn), false);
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

                let mut placement =
                    std::pin::pin!(test_slot(&pool, &conn, PermissionMode::Ask, None));
                let mut context = Context::from_waker(Waker::noop());
                let Poll::Ready(Ok(slot)) = placement.as_mut().poll(&mut context) else {
                    panic!("idle initialization displaced the shared open");
                };
                assert!(Arc::ptr_eq(slot.connection(), &conn));
                let mut admission =
                    std::pin::pin!(conn.router.begin_new(Instant::now() + STALL, None));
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
            Ok(peer)
        })
        .await
        .unwrap();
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
        let opening = fork_session(
            &launch,
            &cwd,
            Vec::new(),
            None,
            &[],
            slot,
            ForkDispatch {
                source: "synthetic-session",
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
        let session = attach_on_pool(&launch, &pool).await;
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
        let ingress = conn.router.begin_new(deadline, None).await.unwrap();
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
    pending: Mutex<Option<OperationId>>,
    completed: AtomicBool,
    unsent: AtomicUsize,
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
        if let Some((entered, ack)) = &self.fork_begin {
            assert!(matches!(work, AcpWork::Fork));
            entered.add_permits(1);
            ack.acquire().await.unwrap().forget();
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
