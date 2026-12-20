use super::teardown_tests::attach_in_mode;
use super::*;
use crate::router::{RawPermissionRequest, RawSessionUpdate};
use agent_client_protocol::{Channel, Client, ConnectTo, Lines, TransportFrame};
type SdkPermissionResponder = agent_client_protocol::v1::Responder<RequestPermissionResponse>;
use fleet_core::event::ToolStatus;
use fleet_harness::EventStream;
use futures::{FutureExt, SinkExt, StreamExt};
use serde_json::{Value, json};

mod approval_projection_preserves_main_raw_trace;

use crate::translate::ApprovalTraceOutput;

pub(super) type TraceObservation = dyn FnOnce(&mut Normalizer, &mut ApprovalTraceOutput) + Send;

const TRACE_BASELINE: bool = false;

fn trace_routing(event: &HarnessEvent) -> Option<(ItemId, bool)> {
    let (HarnessEvent::Event(EventKind::ItemUpserted { item })
    | HarnessEvent::ToolWithApprovalDisplay { item, .. }) = event
    else {
        return None;
    };
    match &item.body {
        ItemBody::ToolCall(call) if call.name == fleet_core::event::NATIVE_WAIT_TOOL => {
            Some((item.id, !call.status.is_terminal()))
        }
        _ => None,
    }
}

fn trace_item(event: HarnessEvent) -> Option<Item> {
    match event {
        HarnessEvent::Event(EventKind::ItemUpserted { item })
        | HarnessEvent::ToolWithApprovalDisplay { item, .. } => Some(item),
        _ => None,
    }
}

fn trace_pending_key(pending: &PendingApproval) -> &str {
    &pending.tool.key
}

fn trace_display(event: &HarnessEvent) -> Option<ToolStatus> {
    match event {
        HarnessEvent::ToolWithApprovalDisplay { display, .. } => Some(*display),
        _ => None,
    }
}

const WAIT: Duration = Duration::from_secs(1);
const TOOL: &str = "synthetic-tool";
const PATH: &str = "/work/request.txt";

struct Peer {
    session: Arc<AcpSession>,
    events: EventStream,
    agent: Channel,
    sequence: u64,
    cap_notices: usize,
}

async fn run(test: impl AsyncFnOnce(&mut Peer)) {
    run_in_mode(PermissionMode::FullAccess, test).await;
}

async fn run_agy_full_access(test: impl AsyncFnOnce(&mut Peer)) {
    run_on(
        Connection::in_memory_with_config(WAIT, AcpAgentConfig::new(ANTIGRAVITY_ID, "unused")),
        PermissionMode::FullAccess,
        test,
    )
    .await;
}

async fn run_in_mode(mode: PermissionMode, test: impl AsyncFnOnce(&mut Peer)) {
    run_on(Connection::in_memory(WAIT), mode, test).await;
}

async fn run_pooled(test: impl AsyncFnOnce(&mut Peer)) {
    run_on(
        Connection::in_memory_pooled(WAIT),
        PermissionMode::FullAccess,
        test,
    )
    .await;
}

async fn run_on(
    mut conn: Arc<Connection>,
    mode: PermissionMode,
    test: impl AsyncFnOnce(&mut Peer),
) {
    Arc::get_mut(&mut Arc::get_mut(&mut conn).unwrap().agent)
        .unwrap()
        .compact_by_command = true;
    let (client, agent) = Channel::duplex();
    run_with_transport(conn, mode, client, agent, test).await;
}

async fn run_with_transport(
    conn: Arc<Connection>,
    mode: PermissionMode,
    client: impl ConnectTo<Client> + 'static,
    agent: Channel,
    test: impl AsyncFnOnce(&mut Peer),
) {
    run_with_permission_responder(conn, mode, client, agent, |_, responder| responder, test).await;
}

async fn run_with_permission_responder(
    conn: Arc<Connection>,
    mode: PermissionMode,
    client: impl ConnectTo<Client> + 'static,
    agent: Channel,
    wrap: impl Fn(&RawPermissionRequest, SdkPermissionResponder) -> SdkPermissionResponder
    + Send
    + Sync
    + 'static,
    test: impl AsyncFnOnce(&mut Peer),
) {
    let updates = Arc::clone(&conn.router);
    let permissions = Arc::clone(&conn.router);
    Client
        .v1()
        .on_receive_notification(
            async move |update: RawSessionUpdate, _cx| {
                updates
                    .route_update(&update.session_id, update.update)
                    .await;
                Ok(())
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .on_receive_request(
            async move |request: RawPermissionRequest, responder, _cx| {
                let responder = wrap(&request, responder);
                permissions
                    .route_permission(&request.0, PermissionResponder::Sdk(responder))
                    .await;
                Ok(())
            },
            agent_client_protocol::on_receive_request!(),
        )
        .connect_with(client, async move |cx| {
            let (session, events) = attach_in_mode(cx, conn, false, mode);
            let mut peer = Peer {
                session,
                events,
                agent,
                sequence: 0,
                cap_notices: 0,
            };
            peer.start().await;
            test(&mut peer).await;
            Ok(peer.agent)
        })
        .await
        .unwrap();
}

impl Peer {
    fn sdk_cancellation(&self, request: RequestId) -> RequestCancellation {
        let pending = self.session.shared.pending.lock();
        let PermissionResponder::Sdk(reply) = &pending.requests[&request].responder else {
            panic!("expected the SDK test responder");
        };
        reply.cancellation()
    }

    async fn start(&mut self) {
        self.queue_start().await;
        assert!(matches!(
            self.event().await,
            HarnessEvent::Event(EventKind::TurnStarted { .. })
        ));
        assert!(matches!(
            self.event().await,
            HarnessEvent::Event(EventKind::ItemUpserted { .. })
        ));
    }

    async fn queue_start(&mut self) {
        self.queue_turn(false).await;
    }

    async fn queue_turn(&mut self, compacting: bool) {
        let permit = self.session.tx.reserve().await.unwrap();
        let shared = &self.session.shared;
        self.sequence = shared.turns.lock().begin(compacting);
        self.session.refused.start_turn(self.sequence, || {
            permit.send(Inbound::Cmd(Cmd::StartTurn {
                turn: TurnId::new(),
                content: (None, Vec::new()),
                echo: String::new(),
                attribution: (None, None),
                model_notice: None,
            }));
        });
        if shared.guard.is_some() {
            assert!(shared.publish_prompt(self.sequence, self.sequence, Vec::new()));
        }
    }

    async fn queue_finish(&self) {
        self.queue_completion(self.sequence).await;
    }

    async fn queue_completion(&self, sequence: u64) {
        self.session
            .shared
            .conn
            .router
            .route_prompt_done(
                "synthetic-session",
                Inbound::PromptDone {
                    origin_route: self.session.shared.route_token.load(Ordering::Acquire),
                    first_sequence: sequence,
                    sequence,
                    result: Ok(acp::PromptResponse::new(acp::StopReason::EndTurn)),
                    settlement: None,
                },
            )
            .await;
    }

    async fn finish(&mut self) {
        self.queue_finish().await;
        while !matches!(
            self.event().await,
            HarnessEvent::Event(EventKind::TurnEnded { .. })
        ) {}
    }

    fn send(&mut self, message: Value) {
        self.agent
            .tx
            .unbounded_send(TransportFrame::Single(
                serde_json::from_value(message).unwrap(),
            ))
            .unwrap();
    }

    async fn event(&mut self) -> HarnessEvent {
        tokio::time::timeout(WAIT, self.events.recv())
            .await
            .unwrap()
            .unwrap()
    }

    async fn message(&mut self) -> Value {
        let frame = tokio::time::timeout(WAIT, self.agent.rx.next())
            .await
            .unwrap()
            .unwrap();
        let TransportFrame::Single(message) = frame else {
            panic!("unexpected batch")
        };
        serde_json::to_value(message).unwrap()
    }

    async fn reply(&mut self, id: u64) -> Value {
        let reply = self.message().await;
        assert_eq!(reply["id"], id);
        reply
    }

    async fn queue_dispatch_marker(&mut self, id: u64) {
        self.send_dispatch_marker(id);
        assert_eq!(
            self.reply(id).await["result"]["outcome"]["outcome"],
            "cancelled"
        );
    }

    fn send_dispatch_marker(&mut self, id: u64) {
        self.send(
            json!({"jsonrpc":"2.0", "id":id, "method":"session/request_permission", "params":{
                "sessionId":"synthetic-unregistered"
            }}),
        );
    }

    async fn announce(&mut self, tool: &str, name: &str) {
        self.send(
            json!({"jsonrpc":"2.0", "method":"session/update", "params":{
                "sessionId":"synthetic-session", "update":{"sessionUpdate":"tool_call",
                    "toolCallId":tool, "name":name, "kind":"edit", "title":"Edit file",
                    "status":"pending", "locations":[{"path":"/work/announcement.txt"}]}
            }}),
        );
        while !matches!(
            self.event().await,
            HarnessEvent::Event(EventKind::ItemUpserted { item })
            | HarnessEvent::ToolWithApprovalDisplay { item, .. } if item.native_id.as_deref() == Some(tool)
        ) {}
    }

    fn ask(&mut self, id: u64, tool: &str, fields: Value, duplicate: bool) {
        let Value::Object(mut call) = fields else {
            panic!("expected tool fields");
        };
        call.insert("toolCallId".into(), json!(tool));
        call.entry("title").or_insert_with(|| json!("Edit file"));
        call.entry("kind").or_insert_with(|| json!("edit"));
        self.send(json!({"jsonrpc":"2.0", "id":id, "method":"session/request_permission", "params":{
            "sessionId":"synthetic-session", "toolCall":call, "options":[
                {"optionId":"allow","name":"Allow","kind":"allow_once"},
                {"optionId":if duplicate { "allow" } else { "deny" },"name":"Deny","kind":"reject_once"}
            ]
        }}));
    }

    fn ask_with_options(&mut self, id: u64, tool: &str, options: &Value) {
        self.send(
            json!({"jsonrpc":"2.0", "id":id, "method":"session/request_permission", "params":{
                "sessionId":"synthetic-session", "options":options,
                "toolCall":{"toolCallId":tool,"kind":"edit","title":"Edit file"}
            }}),
        );
    }

    async fn reply_without_card(&mut self, id: u64, outcome: Value) {
        let frame = tokio::time::timeout(WAIT, async {
            loop {
                tokio::select! {
                    biased;
                    event = self.events.recv() => {
                        assert!(!matches!(event.unwrap(), HarnessEvent::Event(EventKind::ApprovalRequested { .. })), "request {id} opened a card");
                    }
                    frame = self.agent.rx.next() => break frame.unwrap(),
                }
            }
        })
        .await
        .expect("bounded permission reply");
        let TransportFrame::Single(message) = frame else {
            panic!("unexpected batch");
        };
        let reply = serde_json::to_value(message).unwrap();
        assert_eq!(reply["id"], id);
        assert_eq!(reply["result"]["outcome"], outcome);
    }

    async fn approved(&mut self, id: u64) {
        let mut shown = false;
        loop {
            match self.event().await {
                HarnessEvent::Event(EventKind::ItemUpserted { item })
                | HarnessEvent::ToolWithApprovalDisplay { item, .. } => {
                    if let ItemBody::ToolCall(call) = item.body {
                        shown |= call.title.contains(PATH);
                    }
                }
                HarnessEvent::Event(EventKind::ApprovalRequested { .. }) => {
                    panic!("expected automatic approval")
                }
                HarnessEvent::Event(EventKind::Notice { notice })
                    if notice.code == "permission_auto_approved" =>
                {
                    break;
                }
                _ => {}
            }
        }
        assert!(
            shown,
            "the request's own target must reach the sink before approval"
        );
        assert_eq!(
            self.reply(id).await["result"]["outcome"]["optionId"],
            "allow"
        );
    }

    async fn manual(&mut self, id: u64, reason: Option<&str>) -> ApprovalRequest {
        let card = self.card(reason).await;
        self.select(id, &card, "deny", DecisionEffect::DenyOnce)
            .await;
        card
    }

    async fn card(&mut self, reason: Option<&str>) -> ApprovalRequest {
        let (mut card, mut noticed) = (None, reason.is_none());
        while card.is_none() || !noticed {
            tokio::select! {
                event = tokio::time::timeout(WAIT, self.events.recv()) => match event.unwrap().unwrap() {
                    HarnessEvent::Event(EventKind::ApprovalRequested { request }) => card = Some(request),
                    HarnessEvent::Event(EventKind::Notice { notice }) if notice.code == "permission_needs_person" => {
                        assert!(notice.message.contains(reason.unwrap_or_default()), "{notice:?}");
                        noticed = true;
                    }
                    HarnessEvent::Event(EventKind::Notice { notice }) if notice.code == "permission_turn_limit" => self.cap_notices += 1,
                    event @ HarnessEvent::AutomaticWithdrawn { .. } => panic!("unexpected {event:?}"),
                    _ => {}
                },
                frame = self.agent.rx.next() => panic!("answered before the person: {frame:?}"),
            }
        }
        card.unwrap()
    }

    async fn select(
        &mut self,
        id: u64,
        card: &ApprovalRequest,
        option: &str,
        effect: DecisionEffect,
    ) {
        let session = Arc::clone(&self.session);
        let reply = session.respond(
            card.id,
            Decision::Selected {
                option: option.into(),
                effect,
                message: None,
            },
        );
        tokio::pin!(reply);
        loop {
            tokio::select! {
                result = &mut reply => { result.unwrap(); break; },
                event = self.events.recv() => assert!(event.is_some()),
            }
        }
        assert_eq!(
            self.reply(id).await["result"]["outcome"]["optionId"],
            option
        );
    }

    async fn tool_status(&mut self) -> ToolStatus {
        loop {
            if let Some(item) = trace_item(self.event().await)
                && item.native_id.as_deref() == Some(TOOL)
                && let ItemBody::ToolCall(call) = item.body
            {
                return call.status;
            }
        }
    }
}

fn target() -> Value {
    json!({"locations":[{"path":PATH}]})
}

/// Only the agent's response to the very prompt an input was sent as proves
/// the agent took it: a steer that was acknowledged and queued settles
/// nothing until then; an error response, or one whose stop reason is
/// `cancelled`, settles it as not taken.
#[cfg_attr(not(debug_assertions), ignore = "legacy steering is debug-only")]
#[tokio::test(start_paused = true)]
async fn only_the_agents_response_to_its_prompt_settles_an_input() {
    let mut agent =
        AcpAgentConfig::new("synthetic-agent", "unused").with_test_request_window(16, 64 * 1024);
    agent.steer_by_prompt = true;
    let conn = Connection::in_memory_with_config(WAIT, agent);
    let test = async |peer: &mut Peer| {
        let mut sent = Vec::new();
        for text in ["taken", "refused", "cancelled"] {
            let echo = fleet_core::ItemId::new();
            let sequence = peer.session.shared.turns.lock().next_sequence;
            let (reply, answered) = oneshot::channel();
            peer.session
                .tx
                .send(Inbound::Cmd(Cmd::Steer {
                    first_sequence: peer.sequence,
                    prompt: Vec::new(),
                    content: (Some(echo), vec![ContentBlock::Text { text: text.into() }]),
                    echo: String::new(),
                    epoch: None,
                    reply,
                }))
                .await
                .unwrap();
            answered.await.unwrap().unwrap();
            sent.push((echo, sequence));
            // Acknowledged and queued: nothing is settled. (Drained each
            // time: the test sink holds one event.)
            while let Ok(Some(event)) =
                tokio::time::timeout(Duration::from_millis(50), peer.events.recv()).await
            {
                assert!(
                    !matches!(
                        event,
                        HarnessEvent::InputSettled { .. }
                            | HarnessEvent::InputDeliveryUnknown { .. }
                    ),
                    "{event:?}"
                );
            }
        }
        // The agent answers the first prompt, refuses the second, and
        // answers the third as cancelled (a cancellation, not consumption).
        // Each settlement is read before the next answer (the test sink
        // holds one event).
        let answers = [
            Ok(acp::PromptResponse::new(acp::StopReason::EndTurn)),
            Err(agent_client_protocol::Error::internal_error()),
            Ok(acp::PromptResponse::new(acp::StopReason::Cancelled)),
        ];
        let mut settled = Vec::new();
        for ((_, sequence), result) in sent.iter().zip(answers) {
            peer.session
                .shared
                .conn
                .router
                .route_prompt_done(
                    "synthetic-session",
                    Inbound::PromptDone {
                        origin_route: peer.session.shared.route_token.load(Ordering::Acquire),
                        first_sequence: peer.sequence,
                        sequence: *sequence,
                        result,
                        settlement: None,
                    },
                )
                .await;
            loop {
                match peer.event().await {
                    HarnessEvent::InputSettled { echo, item } => {
                        settled.push((echo, Some(item), false));
                        break;
                    }
                    HarnessEvent::InputDeliveryUnknown { echo, cancelled } => {
                        settled.push((echo, None, cancelled));
                        break;
                    }
                    _ => {}
                }
            }
        }
        assert_eq!(
            settled,
            [
                (sent[0].0, Some(Some(sent[0].0)), false),
                (sent[1].0, Some(None), false),
                (sent[2].0, None, true),
            ]
        );
        peer.queue_finish().await;
    };
    run_on(conn, PermissionMode::FullAccess, test).await;
}

#[tokio::test(start_paused = true)]
async fn approval_cards_withdrawals_keep_the_permission_budget_until_turn_end() {
    run_in_mode(PermissionMode::Ask, async |peer| {
        for id in 1..=MAX_OPEN_PERMISSIONS as u64 {
            peer.ask(id, &format!("withdrawn-{id}"), target(), false);
            let card = peer.card(None).await;
            let marker = peer.sdk_cancellation(card.id);
            peer.send(
                json!({"jsonrpc":"2.0", "method":"$/cancel_request", "params":{"requestId":id}}),
            );
            tokio::time::timeout(WAIT, marker.cancelled())
                .await
                .unwrap();
            assert!(
                peer.session
                    .shared
                    .pending
                    .lock()
                    .requests
                    .contains_key(&card.id)
            );
        }
        let extra = MAX_OPEN_PERMISSIONS as u64 + 1;
        peer.ask(extra, "over-budget", target(), false);
        loop {
            match peer.event().await {
                HarnessEvent::Event(EventKind::Notice { notice })
                    if notice.code == "permission_request_limit" =>
                {
                    break;
                }
                HarnessEvent::Event(EventKind::ApprovalRequested { .. }) => {
                    panic!("withdrawals freed the permission budget")
                }
                _ => {}
            }
        }
        assert!(peer.reply(extra).await.get("error").is_some());
        peer.finish().await;
        let mut cancelled = std::collections::BTreeSet::new();
        for _ in 1..extra {
            let reply = peer.message().await;
            assert_eq!(reply["result"]["outcome"]["outcome"], "cancelled");
            cancelled.insert(reply["id"].as_u64().unwrap());
        }
        assert!(cancelled.into_iter().eq(1..extra));
        peer.start().await;
        peer.ask(extra + 1, "new-turn", target(), false);
        peer.manual(extra + 1, None).await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn complete_first_request_is_flushed_and_allowed() {
    run(async |peer| {
        peer.announce(TOOL, "write_file").await;
        assert!(peer.session.shared.sink.try_send(HarnessEvent::Event(notice_event(Severity::Info, "test_sink_full", "Test occupied the sink"))));
        peer.ask(1, TOOL, target(), false);
        tokio::time::sleep(WAIT / 10).await;
        assert!(peer.agent.rx.next().now_or_never().is_none());
        assert!(matches!(peer.event().await, HarnessEvent::Event(EventKind::Notice { notice }) if notice.code == "test_sink_full"));
        peer.approved(1).await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn peer_cancellation_during_target_flush_prevents_allow() {
    run(async |peer| {
        peer.announce(TOOL, "write_file").await;
        assert!(peer.session.shared.sink.try_send(HarnessEvent::Event(notice_event(
            Severity::Info, "test_sink_full", "Test occupied the sink",
        ))));
        peer.ask(1, TOOL, target(), false);
        tokio::time::sleep(WAIT / 10).await;
        peer.send(json!({"jsonrpc":"2.0", "method":"$/cancel_request", "params":{"requestId":1}}));
        tokio::time::sleep(WAIT / 10).await;
        assert!(matches!(peer.event().await, HarnessEvent::Event(EventKind::Notice { notice }) if notice.code == "test_sink_full"));
        assert_eq!(peer.reply(1).await["result"]["outcome"]["outcome"], "cancelled");
    }).await;
}

#[tokio::test(start_paused = true)]
async fn late_answer_to_withdrawn_permission_is_a_noop() {
    answer_withdrawn_permission(AnswerCleanup::None).await;
}

#[tokio::test(start_paused = true)]
async fn queued_answer_to_withdrawn_permission_survives_prompt_cleanup() {
    answer_withdrawn_permission(AnswerCleanup::Prompt).await;
}

#[tokio::test(start_paused = true)]
async fn queued_answer_to_withdrawn_permission_survives_terminal_drain() {
    answer_withdrawn_permission(AnswerCleanup::Terminal).await;
}

#[derive(Clone, Copy)]
enum AnswerCleanup {
    None,
    Prompt,
    Terminal,
}

async fn answer_withdrawn_permission(cleanup: AnswerCleanup) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let (to_agent, agent_in) = tokio::io::duplex(4096);
    let (from_agent, mut agent_out) = tokio::io::duplex(4096);
    let (conn, serve) = crate::connection::tests::serve_in_memory(WAIT, to_agent, from_agent);
    let mut lines = BufReader::new(agent_in).lines();
    let scenario = async {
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
        let (session, mut events) =
            attach_in_mode(up.cx.clone(), Arc::clone(&conn), false, PermissionMode::Ask);
        session
            .start_turn(TurnId::new(), TurnInput::text("synthetic prompt"))
            .await
            .unwrap();
        let prompt = read().await;
        send(json!({"jsonrpc":"2.0","id":"synthetic-card","method":"session/request_permission","params":{
            "sessionId":"synthetic-session","toolCall":{"toolCallId":TOOL,"title":"Read"},
            "options":[{"optionId":"allow","name":"Allow","kind":"allow_once"}]
        }})).await;
        let card = loop {
            if let HarnessEvent::Event(EventKind::ApprovalRequested { request }) =
                events.recv().await.unwrap()
            {
                break request;
            }
        };
        let release = if matches!(cleanup, AnswerCleanup::None) {
            None
        } else {
            let (entered, observing) = oneshot::channel();
            let (release, blocked) = oneshot::channel();
            session
                .tx
                .send(Inbound::Cmd(Cmd::ApprovalTrace {
                    observe: Box::new(move |_, _| {
                        entered.send(()).unwrap();
                    }),
                    release: Some(blocked),
                }))
                .await
                .unwrap();
            observing.await.unwrap();
            if matches!(cleanup, AnswerCleanup::Prompt) {
                let sequence = session
                    .shared
                    .turns
                    .lock()
                    .active
                    .as_ref()
                    .unwrap()
                    .first_sequence;
                conn.router
                    .route_prompt_done(
                        "synthetic-session",
                        Inbound::PromptDone {
                            origin_route: session.shared.route_token.load(Ordering::Acquire),
                            first_sequence: sequence,
                            sequence,
                            result: Ok(acp::PromptResponse::new(acp::StopReason::EndTurn)),
                            settlement: None,
                        },
                    )
                    .await;
            } else {
                let (reply, _done) = oneshot::channel();
                session
                    .tx
                    .send(Inbound::Cmd(Cmd::Abort {
                        close_remote: false,
                        reply,
                    }))
                    .await
                    .unwrap();
            }
            Some(release)
        };
        let answer = session.respond_with_outcome(
            card.id,
            Decision::Selected {
                option: "allow".into(),
                effect: DecisionEffect::AllowOnce,
                message: None,
            },
            None,
        );
        tokio::pin!(answer);
        if release.is_some() {
            assert!(futures::poll!(&mut answer).is_pending());
        }
        send(json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":"synthetic-card"}})).await;
        let cancelled = read().await;
        assert_eq!(cancelled["id"], "synthetic-card");
        assert_eq!(cancelled["result"]["outcome"]["outcome"], "cancelled");
        if let Some(release) = release {
            release.send(()).unwrap();
        }
        loop {
            tokio::select! {
                result = &mut answer => { assert_eq!(result.unwrap(), Decision::Cancelled); break; }
                event = events.recv() => assert!(event.is_some()),
            }
        }
        if matches!(cleanup, AnswerCleanup::Terminal) {
            assert_eq!(read().await["method"], "session/cancel");
        }
        send(json!({"jsonrpc":"2.0","id":"synthetic-barrier","method":"session/request_permission","params":{"sessionId":"synthetic-unregistered"}})).await;
        assert_eq!(
            read().await["id"],
            "synthetic-barrier",
            "no second reply to the card"
        );
        let unknown = RequestId::new();
        assert!(
            matches!(session.respond(unknown, Decision::Cancelled).await,
            Err(HarnessError::UnknownRequest(id)) if id == unknown)
        );
        send(json!({"jsonrpc":"2.0","id":prompt["id"],"result":{"stopReason":"end_turn"}})).await;
        agent_out.shutdown().await.unwrap();
    };
    let (result, ()) = tokio::time::timeout(WAIT, async { tokio::join!(serve, scenario) })
        .await
        .unwrap();
    result.unwrap();
}

#[tokio::test(start_paused = true)]
async fn the_session_automatic_commit_checks_a_matching_peer_cancel() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let (to_agent, agent_in) = tokio::io::duplex(4096);
    let (from_agent, mut agent_out) = tokio::io::duplex(4096);
    let (conn, serve) = crate::connection::tests::serve_in_memory(WAIT, to_agent, from_agent);
    let serve = Box::pin(serve);
    let mut lines = BufReader::new(agent_in).lines();
    let scenario = async {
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
        let (session, mut events) =
            attach_in_mode(up.cx.clone(), conn, false, PermissionMode::FullAccess);
        session
            .start_turn(TurnId::new(), TurnInput::text("synthetic prompt"))
            .await
            .unwrap();
        let prompt = read().await;
        assert_eq!(prompt["method"], "session/prompt");
        send(json!({"jsonrpc":"2.0","method":"session/update","params":{
            "sessionId":"synthetic-session","update":{"sessionUpdate":"tool_call",
                "toolCallId":TOOL,"title":"Edit file","kind":"edit","status":"pending"}
        }}))
        .await;
        while !matches!(events.recv().await.unwrap(),
            HarnessEvent::Event(EventKind::ItemUpserted { item }) if item.native_id.as_deref() == Some(TOOL))
        {
        }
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
        let inbox = session.tx.clone();
        let reserved: Vec<_> = (1..SESSION_INBOX)
            .map(|_| inbox.try_reserve().unwrap())
            .collect();
        let request = |id| {
            json!({"jsonrpc":"2.0","id":id,"method":"session/request_permission","params":{
                "sessionId":"synthetic-session","toolCall":{"toolCallId":TOOL,"title":"Edit file",
                    "kind":"edit","locations":[{"path":PATH}]},"options":[
                    {"optionId":"allow","name":"Allow","kind":"allow_once"},
                    {"optionId":"deny","name":"Deny","kind":"reject_once"}
                ]
            }})
        };
        send(request(1)).await;
        send(
            json!({"jsonrpc":"2.0","id":3,"method":"session/request_permission","params":{
                "sessionId":"synthetic-unregistered"
            }}),
        )
        .await;
        assert_eq!(read().await["id"], 3);
        let last_slot = inbox.reserve().await.unwrap();
        assert_eq!(session.shared.pending.lock().requests.len(), 1);
        drop(last_slot);
        drop(reserved);

        send(request(2)).await;
        send(json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":2}})).await;
        let cancelled = read().await;
        assert_eq!(cancelled["id"], 2);
        assert_eq!(cancelled["result"]["outcome"]["outcome"], "cancelled");
        let card = loop {
            tokio::select! {
                biased;
                reply = read() => panic!("answered before the person: {reply}"),
                event = events.recv() => if let HarnessEvent::Event(EventKind::ApprovalRequested { request }) = event.unwrap() {
                    break request;
                }
            }
        };
        let answer = session.respond(card.id, Decision::Cancelled);
        tokio::pin!(answer);
        loop {
            tokio::select! {
                result = &mut answer => { result.unwrap(); break; }
                event = events.recv() => assert!(event.is_some()),
            }
        }
        let original = read().await;
        assert_eq!(original["id"], 1);
        assert_eq!(original["result"]["outcome"]["outcome"], "cancelled");
        send(json!({"jsonrpc":"2.0","id":prompt["id"],"result":{"stopReason":"end_turn"}})).await;
        agent_out.shutdown().await.unwrap();
    };
    let (result, ()) = tokio::time::timeout(4 * WAIT, async { tokio::join!(serve, scenario) })
        .await
        .unwrap();
    result.unwrap();
}

#[tokio::test(start_paused = true)]
async fn oversized_refusal_does_not_stall_a_pooled_peer_and_counts_toward_cap() {
    run_pooled(async |peer| {
        for id in 1..MAX_PERMISSION_REQUESTS_PER_TURN as u64 {
            peer.ask(id, TOOL, target(), true);
            assert_eq!(peer.reply(id).await["result"]["outcome"]["outcome"], "cancelled");
            assert!(matches!(peer.event().await, HarnessEvent::Event(EventKind::Notice { notice }) if notice.code == "permission_request_invalid"));
        }
        let inbox = peer.session.tx.clone();
        let reservations: Vec<_> = (0..SESSION_INBOX)
            .map(|_| inbox.try_reserve().unwrap())
            .collect();
        let (ready_tx, mut ready_rx) = mpsc::channel(1);
        peer.session.shared.conn.router.register(
            "synthetic-peer", ready_tx, Arc::new(|| {}), Arc::new(|| {}),
        ).unwrap();
        let refused = MAX_PERMISSION_REQUESTS_PER_TURN as u64;
        peer.ask(refused, TOOL, json!({"rawInput": "x".repeat(4 * 1024 * 1024)}), false);
        peer.send(json!({"jsonrpc":"2.0", "method":"session/update", "params":{
            "sessionId":"synthetic-peer", "update":{"sessionUpdate":"agent_message_chunk"}
        }}));
        assert!(matches!(tokio::time::timeout(WAIT / 2, ready_rx.recv()).await,
            Ok(Some(Inbound::Update(_)))));
        assert!(peer.reply(refused).await["error"]["code"].is_number());
        drop(reservations);

        let next = "synthetic-next-tool";
        while peer.cap_notices == 0 {
            if matches!(peer.event().await, HarnessEvent::Event(EventKind::Notice { notice }) if notice.code == "permission_turn_limit") {
                peer.cap_notices += 1;
            }
        }
        peer.announce(next, "write_file").await;
        peer.ask(refused + 1, next, target(), false);
        peer.manual(refused + 1, Some("limit")).await;
    }).await;
}

#[tokio::test(start_paused = true)]
async fn deferred_refusal_before_start_turn_counts_and_prevents_automatic_retry() {
    run(async |peer| {
        peer.finish().await;
        occupy_sink(peer);
        let inbox = peer.session.tx.clone();
        let older_update = || {
            Inbound::Update(json!({"sessionUpdate":"tool_call",
            "toolCallId":"synthetic-older-tool", "title":"Earlier tool"}))
        };
        inbox.try_send(older_update()).unwrap();
        tokio::time::sleep(WAIT / 10).await;
        assert_eq!(
            inbox.capacity(),
            SESSION_INBOX,
            "the earlier update is flushing"
        );
        inbox.try_send(older_update()).unwrap();
        peer.queue_start().await;
        let reservations: Vec<_> = (0..inbox.capacity())
            .map(|_| inbox.try_reserve().unwrap())
            .collect();
        peer.ask(
            1,
            TOOL,
            json!({"rawInput": "x".repeat(4 * 1024 * 1024)}),
            false,
        );
        assert!(peer.reply(1).await["error"]["code"].is_number());
        drop(reservations);
        let mut refusal_reported = false;
        loop {
            match peer.event().await {
                HarnessEvent::Event(EventKind::Notice { notice })
                    if notice.code == "permission_request_refused" =>
                {
                    refusal_reported = true;
                }
                HarnessEvent::Event(EventKind::TurnStarted { .. }) => break,
                _ => {}
            }
        }
        assert!(
            refusal_reported,
            "the actor saw the refusal before the turn started"
        );
        peer.announce(TOOL, "write_file").await;
        peer.ask(2, TOOL, target(), false);
        peer.manual(2, Some("already")).await;
        assert_eq!(
            peer.session
                .shared
                .turns
                .lock()
                .active
                .as_ref()
                .unwrap()
                .permission_requests,
            2
        );
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn gate_refusal_after_queued_prompt_done_counts_in_next_turn() {
    run(async |peer| {
        occupy_sink(peer);
        let inbox = peer.session.tx.clone();
        inbox
            .try_send(Inbound::Update(json!({"sessionUpdate":"tool_call",
            "toolCallId":"synthetic-older-tool", "title":"Earlier tool"})))
            .unwrap();
        tokio::time::sleep(WAIT / 10).await;
        assert_eq!(
            inbox.capacity(),
            SESSION_INBOX,
            "the earlier update is flushing"
        );
        peer.queue_finish().await;
        let reservations: Vec<_> = (0..inbox.capacity())
            .map(|_| inbox.try_reserve().unwrap())
            .collect();
        peer.ask(
            1,
            TOOL,
            json!({"rawInput":"x".repeat(4 * 1024 * 1024)}),
            false,
        );
        assert!(peer.reply(1).await["error"]["code"].is_number());
        drop(reservations);
        while !matches!(
            peer.event().await,
            HarnessEvent::Event(EventKind::TurnEnded { .. })
        ) {}
        peer.queue_start().await;
        peer.announce(TOOL, "write_file").await;
        peer.ask(2, TOOL, target(), false);
        peer.manual(2, Some("already")).await;
        assert_eq!(
            peer.session
                .shared
                .turns
                .lock()
                .active
                .as_ref()
                .unwrap()
                .permission_requests,
            2
        );
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn gate_ingress_permission_limits_preserve_pooled_peer_progress() {
    run_pooled(async |peer| {
        let inbox = peer.session.tx.clone();
        let reservations: Vec<_> = (0..SESSION_INBOX)
            .map(|_| inbox.try_reserve().unwrap())
            .collect();
        let (ready_tx, mut ready_rx) = mpsc::channel(1);
        peer.session.shared.conn.router.register(
            "synthetic-peer", ready_tx, Arc::new(|| {}), Arc::new(|| {}),
        ).unwrap();
        let option = |id: String| json!({"optionId": id, "name":"Allow", "kind":"allow_once"});
        let long = "x".repeat(MAX_LABEL_BYTES + 1);
        let many: Vec<_> = (0..17).map(|index| option(format!("allow-{index}"))).collect();
        for (index, (tool, options)) in [(TOOL, many), (&long, vec![option("allow".into())]),
            (TOOL, vec![option(long.clone())])].into_iter().enumerate() {
            let id = index as u64 + 1;
            peer.send(json!({"jsonrpc":"2.0", "id":id, "method":"session/request_permission", "params":{
                "sessionId":"synthetic-session", "toolCall":{"toolCallId":tool}, "options":options
            }}));
            peer.send(json!({"jsonrpc":"2.0", "method":"session/update", "params":{
                "sessionId":"synthetic-peer", "update":{"sessionUpdate":"agent_message_chunk"}
            }}));
            assert!(matches!(tokio::time::timeout(WAIT / 2, ready_rx.recv()).await,
                Ok(Some(Inbound::Update(_)))), "a refusal must not wait on the full inbox");
            assert_eq!(peer.reply(id).await["result"]["outcome"]["outcome"], "cancelled");
        }
        drop(reservations);
        assert!(matches!(peer.event().await, HarnessEvent::Event(EventKind::Notice { notice })
            if notice.code == "permission_request_too_large"));
        peer.announce(TOOL, "write_file").await;
        peer.ask(4, TOOL, target(), false);
        peer.manual(4, Some("already")).await;
        assert_eq!(peer.session.shared.turns.lock().active.as_ref().unwrap().permission_requests, 4);
    }).await;
}

#[tokio::test(start_paused = true)]
async fn gate_close_settles_an_open_permission_card_with_a_full_inbox() {
    run_in_mode(PermissionMode::Ask, async |peer| {
        peer.announce(TOOL, "write_file").await;
        peer.ask(1, TOOL, target(), false);
        let card = peer.card(None).await;
        let session = Arc::clone(&peer.session);
        let _reservations: Vec<_> = (0..SESSION_INBOX)
            .map(|_| session.tx.try_reserve().unwrap())
            .collect();
        let close = session.close(CloseMode::Park);
        tokio::pin!(close);
        assert!(matches!(
            futures::poll!(close.as_mut()),
            std::task::Poll::Ready(Ok(_))
        ));
        assert!(
            !session
                .shared
                .pending
                .lock()
                .requests
                .contains_key(&card.id),
            "the card must settle at close acceptance"
        );
        assert_eq!(
            peer.reply(1).await["result"]["outcome"]["outcome"],
            "cancelled"
        );
        let Some(TransportFrame::Single(cancel)) = tokio::time::timeout(WAIT, peer.agent.rx.next())
            .await
            .unwrap()
        else {
            panic!("expected session/cancel after the card reply");
        };
        assert_eq!(
            serde_json::to_value(cancel).unwrap()["method"],
            "session/cancel"
        );
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn clean_agent_output_eof_during_target_flush_prevents_allow() {
    let conn = Connection::in_memory(WAIT);
    let (client, agent) = Channel::duplex();
    let (input, output) = client.into_parts();
    let input = input.map(|frame| {
        let TransportFrame::Single(message) = frame else {
            panic!("unexpected batch");
        };
        serde_json::to_string(&message).map_err(std::io::Error::other)
    });
    let output = output
        .sink_map_err(std::io::Error::other)
        .with(|line: String| {
            std::future::ready(
                serde_json::from_str(&line)
                    .map(TransportFrame::Single)
                    .map_err(std::io::Error::other),
            )
        });
    let lines = Lines::new(output, Arc::clone(&conn).watch_agent_output(input));
    run_with_transport(conn, PermissionMode::FullAccess, lines, agent, async |peer| {
        peer.announce(TOOL, "write_file").await;
        occupy_sink(peer);
        peer.ask(1, TOOL, target(), false);
        tokio::time::sleep(WAIT / 10).await;
        assert!(!peer.session.shared.pending.lock().requests.is_empty());
        peer.agent.tx.close_channel();
        tokio::time::timeout(WAIT, peer.session.shared.cx.incoming_closed()).await.unwrap();
        assert!(matches!(peer.event().await, HarnessEvent::Event(EventKind::Notice { notice }) if notice.code == "test_sink_full"));
        assert_eq!(peer.tool_status().await, ToolStatus::AwaitingApproval);
        assert_eq!(peer.reply(1).await["result"]["outcome"]["outcome"], "cancelled");
    }).await;
}

#[tokio::test(start_paused = true)]
async fn shutdown_during_target_flush_prevents_allow() {
    run(async |peer| {
        peer.announce(TOOL, "write_file").await;
        occupy_sink(peer);
        peer.ask(1, TOOL, target(), false);
        tokio::time::sleep(WAIT / 10).await;
        assert!(!peer.session.shared.pending.lock().requests.is_empty());
        peer.session.shared.conn.mark_dead();
        assert!(matches!(peer.event().await, HarnessEvent::Event(EventKind::Notice { notice }) if notice.code == "test_sink_full"));
        assert_eq!(peer.tool_status().await, ToolStatus::AwaitingApproval);
        assert_eq!(peer.reply(1).await["result"]["outcome"]["outcome"], "cancelled");
    }).await;
}

#[tokio::test(start_paused = true)]
async fn interrupt_during_target_flush_settles_the_tool_without_a_card() {
    run(async |peer| {
        peer.announce(TOOL, "write_file").await;
        occupy_sink(peer);
        peer.ask(1, TOOL, target(), false);
        tokio::time::sleep(WAIT / 10).await;
        assert!(!peer.session.shared.pending.lock().requests.is_empty());
        peer.session.interrupt().await.unwrap();
        assert_eq!(peer.reply(1).await["result"]["outcome"]["outcome"], "cancelled");
        assert!(matches!(peer.event().await, HarnessEvent::Event(EventKind::Notice { notice }) if notice.code == "test_sink_full"));
        assert_eq!(peer.tool_status().await, ToolStatus::AwaitingApproval);
        loop {
            match peer.event().await {
                HarnessEvent::Event(EventKind::ApprovalRequested { .. }) => panic!("unexpected approval card"),
                HarnessEvent::Event(EventKind::ItemUpserted { item })
                | HarnessEvent::ToolWithApprovalDisplay { item, .. } if item.native_id.as_deref() == Some(TOOL) => {
                    assert!(matches!(item.body, ItemBody::ToolCall(call) if call.status.is_terminal()));
                    break;
                }
                _ => {}
            }
        }
    }).await;
}

fn occupy_sink(peer: &Peer) {
    assert!(
        peer.session
            .shared
            .sink
            .try_send(HarnessEvent::Event(notice_event(
                Severity::Info,
                "test_sink_full",
                "Test occupied the sink",
            )))
    );
}

async fn check_refusal_during_target_flush(deferred: bool) {
    run(async |peer| {
        peer.announce(TOOL, "write_file").await;
        occupy_sink(peer);
        let inbox = peer.session.tx.clone();
        let reserved: Vec<_> = (1..SESSION_INBOX)
            .map(|_| inbox.try_reserve().unwrap())
            .collect();
        peer.ask(1, TOOL, target(), false);
        peer.queue_dispatch_marker(2).await;
        let last_slot = tokio::time::timeout(WAIT, inbox.reserve()).await.unwrap().unwrap();
        assert_eq!(peer.session.shared.pending.lock().requests.len(), 1);
        let held_for_refusal = deferred.then_some(last_slot);
        refuse_tool(peer, 3);
        assert_eq!(peer.reply(3).await["error"]["code"], -32602);
        drop(held_for_refusal);
        drop(reserved);
        assert_eq!(inbox.capacity(), SESSION_INBOX - usize::from(!deferred));
        assert!(matches!(peer.event().await, HarnessEvent::Event(EventKind::Notice { notice }) if notice.code == "test_sink_full"));
        peer.manual(1, Some("refused")).await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn automatic_approval_orders_with_queued_refusal() {
    check_refusal_during_target_flush(false).await;
}

#[tokio::test(start_paused = true)]
async fn automatic_approval_orders_with_deferred_refusal() {
    check_refusal_during_target_flush(true).await;
}

#[tokio::test(start_paused = true)]
async fn agy_full_access_later_refusal_does_not_take_the_first_requests_authority() {
    run_agy_full_access(async |peer| {
        peer.announce(TOOL, "write_file").await;
        occupy_sink(peer);
        let inbox = peer.session.tx.clone();
        let reserved: Vec<_> = (1..SESSION_INBOX)
            .map(|_| inbox.try_reserve().unwrap())
            .collect();
        peer.ask(1, TOOL, target(), false);
        peer.queue_dispatch_marker(2).await;
        drop(
            tokio::time::timeout(WAIT, inbox.reserve())
                .await
                .unwrap()
                .unwrap(),
        );
        assert_eq!(peer.session.shared.pending.lock().requests.len(), 1);
        drop(reserved);

        let options: Vec<_> = (0..17)
            .map(|index| json!({"optionId":index.to_string(),"name":"Deny","kind":"reject_once"}))
            .collect();
        peer.ask_with_options(3, TOOL, &json!(options));
        assert_eq!(
            peer.reply(3).await["result"]["outcome"]["outcome"],
            "cancelled"
        );
        peer.reply_without_card(1, json!({"outcome":"selected","optionId":"allow"}))
            .await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn late_prompt_completion_preserves_current_turn_refusal_watch() {
    for completion_first in [false, true] {
        run(async |peer| {
            let old_sequence = peer.sequence;
            peer.session.interrupt().await.unwrap();
            assert_eq!(peer.message().await["method"], "session/cancel");
            tokio::time::advance(peer.session.shared.tuning.cancel_grace).await;
            loop {
                if let HarnessEvent::Event(EventKind::TurnEnded { outcome, .. }) = peer.event().await {
                    assert!(matches!(outcome, TurnOutcome::Interrupted));
                    break;
                }
            }

            peer.start().await;
            peer.announce(TOOL, "write_file").await;
            occupy_sink(peer);
            let inbox = peer.session.tx.clone();
            let reserved: Vec<_> = (1..SESSION_INBOX)
                .map(|_| inbox.try_reserve().unwrap())
                .collect();
            peer.ask(1, TOOL, target(), false);
            peer.queue_dispatch_marker(2).await;
            let last_slot = tokio::time::timeout(WAIT, inbox.reserve()).await.unwrap().unwrap();
            assert_eq!(peer.session.shared.pending.lock().requests.len(), 1);
            drop(last_slot);
            drop(reserved);

            if completion_first {
                peer.queue_completion(old_sequence).await;
            }
            refuse_tool(peer, 3);
            assert_eq!(peer.reply(3).await["error"]["code"], -32602);
            if !completion_first {
                peer.queue_completion(old_sequence).await;
            }
            assert!(matches!(peer.event().await, HarnessEvent::Event(EventKind::Notice { notice }) if notice.code == "test_sink_full"));
            peer.manual(1, Some("refused")).await;
        }).await;
    }
}

fn refuse_tool(peer: &mut Peer, id: u64) {
    refuse_named_tool(peer, id, TOOL);
}

#[tokio::test(start_paused = true)]
async fn permission_stays_manual_when_the_prompt_was_not_admitted_to_the_writer() {
    let mut conn = Connection::in_memory(WAIT / 4);
    let connection = Arc::get_mut(&mut conn).unwrap();
    connection.prompts = ProcessPrompts::new(true);
    connection.publications = Some(Arc::default());
    let (client, agent) = Channel::duplex();
    run_with_transport(
        conn,
        PermissionMode::FullAccess,
        client,
        agent,
        async |peer| {
            assert_eq!(peer.message().await["method"], "session/prompt");
            peer.announce(TOOL, "write_file").await;
            peer.ask(1, TOOL, target(), false);
            peer.manual(1, Some("prompt is not published")).await;
        },
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn committed_close_seals_ingress_while_a_permission_is_queued() {
    run(async |peer| {
        occupy_sink(peer);
        peer.ask(1, TOOL, target(), false);
        peer.queue_dispatch_marker(2).await;
        let shared = &peer.session.shared;
        assert!(shared.held.get().unwrap().permission_queued());
        peer.session.close(CloseMode::Stop).await.unwrap();
        assert!(!shared.closed.load(Ordering::Acquire));
        let reply = shared.conn.permission_claims.refusal_for_test(TransportFrame::parse_json(
            r#"{"jsonrpc":"2.0","id":3,"method":"session/request_permission","params":{"sessionId":"synthetic-session"}}"#,
        ));
        assert_eq!(reply["id"], 3);
        assert_eq!(reply["result"]["outcome"]["outcome"], "cancelled");
    }).await;
}

fn refuse_named_tool(peer: &mut Peer, id: u64, tool: &str) {
    peer.send(
        json!({"jsonrpc":"2.0", "id":id, "method":"session/request_permission", "params":{
            "sessionId":"synthetic-session", "options":null,
            "toolCall":{"toolCallId":tool}
        }}),
    );
}

#[tokio::test(start_paused = true)]
async fn permission_commit_keeps_its_prompt_interval() {
    run(async |peer| {
        peer.announce(TOOL, "write_file").await;
        occupy_sink(peer);
        peer.ask(1, TOOL, target(), false);
        peer.queue_dispatch_marker(2).await;
        peer.queue_finish().await;
        let inbox = peer.session.tx.clone();
        let reserved: Vec<_> = (0..inbox.capacity())
            .map(|_| inbox.try_reserve().unwrap())
            .collect();
        refuse_tool(peer, 3);
        assert_eq!(peer.reply(3).await["error"]["code"], -32602);
        drop(reserved);
        peer.approved(1).await;
        while !matches!(
            peer.event().await,
            HarnessEvent::Event(EventKind::TurnEnded { .. })
        ) {}
        peer.queue_start().await;
        peer.announce(TOOL, "write_file").await;
        peer.ask(4, TOOL, target(), false);
        peer.manual(4, Some("already")).await;
    })
    .await;
}

struct EnqueueBarrier {
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

impl EnqueueBarrier {
    fn new() -> (Self, oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, reached) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        (
            Self {
                entered,
                release: wait,
            },
            reached,
            release,
        )
    }

    fn wrap(self, responder: SdkPermissionResponder) -> SdkPermissionResponder {
        responder.wrap_params(move |_, response| {
            let _ = self.entered.send(());
            let _ = tokio::task::block_in_place(|| self.release.blocking_recv());
            response
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guarded_peer_progresses_during_handed_off_refusal_reply() {
    let (allow, allow_enqueuing, release_allow) = EnqueueBarrier::new();
    let (refusal, refusal_enqueuing, release_refusal) = EnqueueBarrier::new();
    let pause_allow = Mutex::new(Some(allow));
    let pause_refusal = Mutex::new(Some(refusal));
    let process = ProcessPrompts::new(true);
    let mut conn = Connection::in_memory(WAIT);
    Arc::get_mut(&mut conn).unwrap().prompts = Arc::clone(&process);
    let (client, agent) = Channel::duplex();
    run_with_permission_responder(
        conn,
        PermissionMode::FullAccess,
        client,
        agent,
        move |request, responder| {
            let pause = if request.0["options"].is_array() {
                pause_allow.lock().take()
            } else if request.0["toolCall"]["toolCallId"] == TOOL {
                pause_refusal.lock().take()
            } else {
                None
            };
            match pause {
                Some(pause) => pause.wrap(responder),
                None => responder,
            }
        },
        async |peer| {
            assert_eq!(peer.message().await["method"], "session/prompt");
            let shared = Arc::clone(&peer.session.shared);
            let router = &shared.conn.router;
            let detached = acp::SessionId::new("synthetic-detached");
            let (detached_tx, _detached_rx) = mpsc::channel(1);
            let registration = router
                .register(&detached.0, detached_tx, Arc::new(|| {}), Arc::new(|| {}))
                .unwrap();
            send_tracked_prompt(
                shared
                    .cx
                    .prepare_request(PromptRequest::new(detached.clone(), Vec::new())),
                Arc::clone(router),
                &process,
                &detached,
                PromptKey {
                    route: registration.token,
                    turn: 0,
                    sequence: 0,
                },
                None,
            )
            .unwrap();
            let prompt = peer.message().await;
            assert_eq!(prompt["params"]["sessionId"], detached.0.as_ref());
            router.unregister(&detached.0, registration.token);
            let (peer_tx, mut peer_rx) = mpsc::channel(1);
            router
                .register("synthetic-peer", peer_tx, Arc::new(|| {}), Arc::new(|| {}))
                .unwrap();

            peer.announce(TOOL, "write_file").await;
            peer.ask(1, TOOL, target(), false);
            tokio::time::timeout(WAIT, allow_enqueuing)
                .await
                .unwrap()
                .unwrap();
            refuse_tool(peer, 2);
            peer.queue_dispatch_marker(3).await;
            release_allow.send(()).unwrap();
            tokio::time::timeout(WAIT, refusal_enqueuing)
                .await
                .unwrap()
                .unwrap();

            let progress = tokio::spawn(async move {
                let update = tokio::time::timeout(WAIT, peer_rx.recv()).await;
                release_refusal.send(()).unwrap();
                update
            });
            peer.send(
                json!({"jsonrpc":"2.0", "id":prompt["id"], "result":{"stopReason":"end_turn"}}),
            );
            peer.send(
                json!({"jsonrpc":"2.0", "method":"session/update", "params":{
                    "sessionId":"synthetic-peer", "update":{"sessionUpdate":"agent_message_chunk"}
                }}),
            );
            let update = progress.await.unwrap();
            assert!(
                matches!(update, Ok(Some(Inbound::Update(_)))),
                "the pooled peer must receive the update before the refusal reply is released"
            );
            assert_eq!(
                peer.reply(1).await["result"]["outcome"]["optionId"],
                "allow"
            );
            assert_eq!(peer.reply(2).await["error"]["code"], -32602);
        },
    )
    .await;
    process.exited();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn permission_refusal_backlog_is_bounded_and_peer_keeps_progressing() {
    const HANDOFF_BOUND: u64 = 16;
    let (allow, allow_enqueuing, release_allow) = EnqueueBarrier::new();
    let (refusal, refusal_enqueuing, release_refusal) = EnqueueBarrier::new();
    let pause_allow = Mutex::new(Some(allow));
    let pause_refusal = Mutex::new(Some(refusal));
    let (client, agent) = Channel::duplex();
    run_with_permission_responder(
        Connection::in_memory(WAIT),
        PermissionMode::FullAccess,
        client,
        agent,
        move |request, responder| {
            let pause = if request.0["options"].is_array() {
                pause_allow.lock().take()
            } else if request.0["toolCall"]["toolCallId"] == TOOL {
                pause_refusal.lock().take()
            } else {
                None
            };
            match pause {
                Some(pause) => pause.wrap(responder),
                None => responder,
            }
        },
        async |peer| {
            peer.announce(TOOL, "write_file").await;
            let (peer_tx, mut peer_rx) = mpsc::channel(1);
            peer.session
                .shared
                .conn
                .router
                .register("synthetic-peer", peer_tx, Arc::new(|| {}), Arc::new(|| {}))
                .unwrap();
            peer.ask(1, TOOL, target(), false);
            tokio::time::timeout(WAIT, allow_enqueuing)
                .await
                .unwrap()
                .unwrap();
            let overflow = HANDOFF_BOUND + 2;
            for id in 2..=overflow {
                refuse_tool(peer, id);
            }
            peer.send(
                json!({"jsonrpc":"2.0", "method":"session/update", "params":{
                    "sessionId":"synthetic-peer", "update":{"sessionUpdate":"agent_message_chunk"}
                }}),
            );
            assert!(
                matches!(tokio::time::timeout(WAIT, peer_rx.recv()).await, Ok(Some(Inbound::Update(_)))),
                "the pooled peer must receive updates before the backlog drains"
            );
            peer.send_dispatch_marker(overflow + 1);
            assert_eq!(peer.reply(overflow).await["result"]["outcome"]["outcome"], "cancelled");
            assert_eq!(peer.reply(overflow + 1).await["result"]["outcome"]["outcome"], "cancelled");

            release_allow.send(()).unwrap();
            tokio::time::timeout(WAIT, refusal_enqueuing).await.unwrap().unwrap();
            let conn = Arc::clone(&peer.session.shared.conn);
            let progress = tokio::task::spawn_blocking(move || conn.while_alive(|| ()));
            assert_eq!(
                tokio::time::timeout(WAIT, progress).await.unwrap().unwrap(),
                Some(()),
                "other commits must not wait for handed-off refusal replies"
            );
            release_refusal.send(()).unwrap();
            assert_eq!(peer.reply(1).await["result"]["outcome"]["optionId"], "allow");
            for id in 2..overflow {
                assert_eq!(peer.reply(id).await["error"]["code"], -32602);
            }
            loop {
                if matches!(peer.event().await, HarnessEvent::Event(EventKind::Notice { notice }) if notice.code == "permission_refusal_queue_full") {
                    break;
                }
            }
            peer.ask(overflow + 2, TOOL, target(), false);
            peer.manual(overflow + 2, Some("already")).await;
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn permission_refusal_first_at_commit_keeps_the_request_manual() {
    const NEXT_TOOL: &str = "synthetic-next-tool";
    let (allow, allow_enqueuing, release_allow) = EnqueueBarrier::new();
    let pause_allow = Mutex::new(Some(allow));
    let (client, agent) = Channel::duplex();
    run_with_permission_responder(
        Connection::in_memory(WAIT),
        PermissionMode::FullAccess,
        client,
        agent,
        move |request, responder| {
            if request.0["toolCall"]["toolCallId"] == NEXT_TOOL
                && request.0["options"].is_array()
                && let Some(pause) = pause_allow.lock().take()
            {
                pause.wrap(responder)
            } else {
                responder
            }
        },
        async |peer| {
            peer.announce(TOOL, "write_file").await;
            occupy_sink(peer);
            peer.ask(1, TOOL, target(), false);
            peer.queue_dispatch_marker(2).await;
            refuse_tool(peer, 3);
            assert_eq!(peer.reply(3).await["error"]["code"], -32602);
            peer.manual(1, Some("refused")).await;

            peer.announce(NEXT_TOOL, "write_file").await;
            peer.ask(4, NEXT_TOOL, target(), false);
            tokio::time::timeout(WAIT, allow_enqueuing)
                .await
                .unwrap()
                .unwrap();
            refuse_named_tool(peer, 5, NEXT_TOOL);
            peer.queue_dispatch_marker(6).await;
            release_allow.send(()).unwrap();
            assert_eq!(
                peer.reply(4).await["result"]["outcome"]["optionId"],
                "allow"
            );
            assert_eq!(peer.reply(5).await["error"]["code"], -32602);
        },
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn permission_during_compaction_does_not_treat_deferred_flush_as_shown() {
    run(async |peer| {
        peer.finish().await;
        peer.send(json!({"jsonrpc":"2.0", "method":"session/update", "params":{
            "sessionId":"synthetic-session", "update":{"sessionUpdate":"available_commands_update",
                "availableCommands":[{"name":"compact", "description":"Compact"}]}
        }}));
        assert!(matches!(peer.event().await, HarnessEvent::Commands(_)));
        let (committed, deadline) = oneshot::channel();
        let compact = Inbound::Cmd(Cmd::Compact {
            check: CheckedPrompt {
                shared: Arc::new(|| None),
                key: PromptKey {
                    route: 0,
                    turn: 0,
                    sequence: 0,
                },
            },
            prompt: Vec::new(),
            deadline,
        });
        peer.session.tx.send(compact).await.unwrap();
        let reply_by = Instant::now() + peer.session.shared.tuning.compact_timeout;
        peer.queue_turn(true).await;
        committed.send(reply_by).unwrap();
        assert!(matches!(
            peer.event().await,
            HarnessEvent::Event(EventKind::TurnStarted { .. })
        ));
        assert!(matches!(
            peer.event().await,
            HarnessEvent::Event(EventKind::ItemUpserted { .. })
        ));
        peer.announce(TOOL, "write_file").await;
        occupy_sink(peer);
        peer.ask(1, TOOL, target(), false);
        tokio::time::sleep(WAIT / 10).await;
        assert!(peer.agent.rx.next().now_or_never().is_none());
        peer.manual(1, Some("cannot be shown")).await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn partial_request_and_resend_after_persons_deny_stay_manual() {
    run(async |peer| {
        peer.announce(TOOL, "write_file").await;
        peer.ask(1, TOOL, json!({}), false);
        peer.manual(1, Some("complete")).await;
        peer.ask(2, TOOL, target(), false);
        peer.manual(2, Some("already")).await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn complete_resend_after_persons_deny_stays_manual_after_mode_edit() {
    run(async |peer| {
        let edit = peer
            .session
            .begin_mode_edit(PermissionMode::FullAccess)
            .unwrap();
        peer.announce(TOOL, "write_file").await;
        peer.ask(1, TOOL, target(), false);
        peer.manual(1, Some("mode change")).await;
        peer.session.end_mode_edit(edit);
        peer.announce(TOOL, "write_file").await;
        peer.ask(2, TOOL, target(), false);
        peer.manual(2, Some("already")).await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn refused_partial_request_then_complete_resend_stays_manual() {
    run(async |peer| {
        peer.announce(TOOL, "write_file").await;
        peer.ask(1, TOOL, json!({}), true);
        assert_eq!(
            peer.reply(1).await["result"]["outcome"]["outcome"],
            "cancelled"
        );
        peer.ask(2, TOOL, target(), false);
        peer.manual(2, Some("already")).await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn same_id_replay_and_fresh_id_after_allow_stay_manual() {
    run(async |peer| {
        peer.announce(TOOL, "write_file").await;
        peer.ask(1, TOOL, target(), false);
        peer.approved(1).await;
        peer.ask(1, TOOL, target(), false);
        peer.manual(1, Some("already")).await;
        peer.ask(2, TOOL, target(), false);
        peer.manual(2, Some("already")).await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn first_request_for_the_same_tool_in_a_new_turn_resets_eligibility() {
    run(async |peer| {
        for id in 1..=2 {
            peer.announce(TOOL, "write_file").await;
            peer.ask(id, TOOL, target(), false);
            peer.approved(id).await;
            peer.finish().await;
            peer.start().await;
        }
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn cap_routes_fresh_tools_to_the_person_without_withdrawing_authority() {
    run(async |peer| {
        for id in 1..=33 {
            let tool = format!("tool-{id}");
            peer.announce(&tool, "write_file").await;
            peer.ask(id, &tool, target(), false);
            if id < 32 {
                peer.approved(id).await;
            } else {
                peer.manual(id, Some("limit")).await;
                let edit = peer
                    .session
                    .begin_mode_edit(PermissionMode::FullAccess)
                    .unwrap();
                peer.session.end_mode_edit(edit);
            }
        }
        assert_eq!(peer.cap_notices, 1);
        assert!(peer.session.automatic_withdrawal().is_none());
        peer.finish().await;
        peer.start().await;
        peer.announce(TOOL, "write_file").await;
        peer.ask(34, TOOL, target(), false);
        peer.approved(34).await;
    })
    .await;
}

async fn agy_cancels_without_allow_once(options: &Value) {
    run_agy_full_access(async |peer| {
        peer.announce(TOOL, "write_file").await;
        peer.ask_with_options(1, TOOL, options);
        peer.reply_without_card(1, json!({"outcome":"cancelled"}))
            .await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn agy_full_access_cancels_persistent_only_options() {
    agy_cancels_without_allow_once(&json!([
        {"optionId":"always","name":"Always","kind":"allow_always"}
    ]))
    .await;
}

#[tokio::test(start_paused = true)]
async fn agy_full_access_cancels_reject_only_options() {
    agy_cancels_without_allow_once(&json!([
        {"optionId":"deny","name":"Deny","kind":"reject_once"}
    ]))
    .await;
}

#[tokio::test(start_paused = true)]
async fn agy_full_access_cancels_empty_options() {
    agy_cancels_without_allow_once(&json!([])).await;
}

#[tokio::test(start_paused = true)]
async fn agy_full_access_does_not_ask_at_the_turn_permission_cap() {
    run_agy_full_access(async |peer| {
        for id in 1..=33 {
            let tool = format!("tool-{id}");
            peer.announce(&tool, "write_file").await;
            peer.ask(id, &tool, target(), false);
            peer.reply_without_card(id, json!({"outcome":"selected","optionId":"allow"}))
                .await;
        }
        peer.ask(34, "tool-32", target(), false);
        peer.reply_without_card(34, json!({"outcome":"cancelled"}))
            .await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn agy_full_access_crosses_the_history_boundary_then_requests_reopen() {
    run_agy_full_access(async |peer| {
        peer.session.shared.turns.lock().opening = false;
        peer.announce("earlier", "run_command").await;
        peer.finish().await;
        peer.start().await;
        peer.announce(TOOL, "run_command").await;
        peer.ask(1, TOOL, target(), false);
        peer.reply_without_card(1, json!({"outcome":"selected","optionId":"allow"}))
            .await;
        peer.session.refused.seed_permission_history(4094);
        peer.announce("fresh", "run_command").await;
        peer.ask(2, "fresh", target(), false);
        peer.reply_without_card(2, json!({"outcome":"selected","optionId":"allow"}))
            .await;
        peer.ask(3, TOOL, target(), false);
        peer.reply_without_card(3, json!({"outcome":"cancelled"}))
            .await;
        assert_eq!(peer.session.automatic_withdrawal(), None);
        assert!(!peer.session.route_rollover_pending());
        peer.finish().await;
        assert!(peer.session.route_rollover_pending());
        assert_eq!(peer.session.automatic_withdrawal(), None);
        peer.start().await;
        peer.announce("waiting-for-reopen", "run_command").await;
        peer.ask(4, "waiting-for-reopen", target(), false);
        peer.manual(4, None).await;
        let _ = peer.session.begin_mode_edit(PermissionMode::Ask);
        assert_eq!(peer.session.automatic_withdrawal(), Some(false));
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn agy_full_access_shows_untracked_live_requests_instead_of_denying_them() {
    run_agy_full_access(async |peer| {
        peer.announce("tracked", "run_command").await;
        peer.session.refused.seed_permission_history(8191);
        peer.ask(1, "tracked", target(), false);
        peer.reply_without_card(1, json!({"outcome":"selected","optionId":"allow"}))
            .await;
        peer.ask(2, "tracked", target(), false);
        peer.reply_without_card(2, json!({"outcome":"cancelled"}))
            .await;
        peer.announce(TOOL, "run_command").await;
        peer.ask(3, TOOL, target(), false);
        peer.manual(3, Some("history")).await;
        peer.announce("another", "run_command").await;
        peer.ask(4, "another", target(), false);
        let card = peer.card(Some("history")).await;
        peer.select(4, &card, "allow", DecisionEffect::AllowOnce)
            .await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn agy_overflow_denial_leaves_no_duplicate_card() {
    run_agy_full_access(async |peer| {
        peer.session.refused.seed_permission_history(8192);
        peer.announce(TOOL, "run_command").await;
        peer.ask(1, TOOL, target(), false);
        let card = peer.card(Some("history")).await;
        peer.ask(2, TOOL, target(), false);
        assert_eq!(
            peer.reply(2).await["result"]["outcome"]["outcome"],
            "cancelled"
        );
        assert!(matches!(
            peer.event().await,
            HarnessEvent::Event(EventKind::Notice { notice })
                if notice.code == "permission_request_cancelled"
        ));
        assert_eq!(peer.session.shared.pending.lock().requests.len(), 1);
        peer.select(1, &card, "deny", DecisionEffect::DenyOnce)
            .await;
        assert!(peer.session.shared.pending.lock().is_empty());
        peer.announce(TOOL, "run_command").await;
        peer.ask(3, TOOL, target(), false);
        peer.reply_without_card(3, json!({"outcome":"cancelled"}))
            .await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn agy_ineligible_overflow_request_consumes_the_tool_id() {
    run_agy_full_access(async |peer| {
        peer.session.refused.seed_permission_history(8192);
        peer.announce(TOOL, "run_command").await;
        peer.ask_with_options(
            1,
            TOOL,
            &json!([{"optionId":"deny","name":"Deny","kind":"reject_once"}]),
        );
        for id in [1, 2] {
            if id == 2 {
                peer.ask(id, TOOL, target(), false);
            }
            assert!(matches!(
                peer.event().await,
                HarnessEvent::Event(EventKind::Notice { notice })
                    if notice.code == "permission_request_cancelled"
                        && (id == 1 || notice.message.contains("already"))
            ));
            assert_eq!(
                peer.reply(id).await["result"]["outcome"]["outcome"],
                "cancelled"
            );
            assert!(peer.session.shared.pending.lock().is_empty());
        }
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn agy_deferred_terminal_refusal_blocks_manual_allow_at_ingress() {
    run_agy_full_access(async |peer| {
        peer.session.refused.seed_permission_history(8192);
        peer.announce(TOOL, "run_command").await;
        occupy_sink(peer);
        let inbox = peer.session.tx.clone();
        let reserved: Vec<_> = (1..SESSION_INBOX)
            .map(|_| inbox.try_reserve().unwrap())
            .collect();
        peer.ask(1, TOOL, target(), false);
        peer.queue_dispatch_marker(2).await;
        let last = tokio::time::timeout(WAIT, inbox.reserve())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(peer.session.shared.pending.lock().requests.len(), 1);
        peer.send(
            json!({"jsonrpc":"2.0", "id":3, "method":"session/request_permission", "params":{
                "sessionId":"synthetic-session", "options":null,
                "toolCall":{"toolCallId":TOOL,"status":"completed"}
            }}),
        );
        assert_eq!(peer.reply(3).await["error"]["code"], -32602);
        let (_, deferred) = peer.session.refused.take(true);
        assert_eq!(deferred.deferred.len(), 1);
        drop((reserved, last));
        let card = peer.card(Some("history")).await;
        let answer = peer
            .session
            .respond_with_outcome(
                card.id,
                Decision::Selected {
                    option: "allow".into(),
                    effect: DecisionEffect::AllowOnce,
                    message: None,
                },
                None,
            )
            .await
            .unwrap();
        assert!(matches!(answer, Decision::Cancelled));
        peer.reply_without_card(1, json!({"outcome":"cancelled"}))
            .await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn agy_overflow_terminal_tool_retires_card_and_rejects_late_allow() {
    check_terminal_manual_approval(false).await;
}

#[tokio::test(start_paused = true)]
async fn agy_rollover_terminal_tool_retires_card_and_rejects_late_allow() {
    check_terminal_manual_approval(true).await;
}

async fn check_terminal_manual_approval(rollover: bool) {
    run_agy_full_access(async |peer| {
        let reason = if rollover {
            peer.session.refused.seed_permission_history(4096);
            peer.finish().await;
            peer.start().await;
            assert!(peer.session.route_rollover_pending());
            None
        } else {
            peer.session.refused.seed_permission_history(8192);
            Some("history")
        };
        for (id, tool) in [(1, TOOL), (2, "failed-tool"), (5, "finished-tool")] {
            peer.announce(tool, "run_command").await;
            peer.ask(id, tool, target(), false);
            let card = peer.card(reason).await;
            if id == 2 {
                peer.ask(3, tool, json!({"status":"failed"}), false);
            } else {
                let kind = if id == 1 { "tool_call_update" } else { "tool_call" };
                peer.send(json!({"jsonrpc":"2.0", "method":"session/update", "params":{
                    "sessionId":"synthetic-session", "update":{"sessionUpdate":kind,
                        "toolCallId":tool, "title":"Finished", "kind":"edit", "status":"completed"}
                }}));
            }
            while !matches!(
                peer.event().await,
                HarnessEvent::Event(EventKind::ApprovalResolved { request, decision: Decision::Cancelled })
                    if request == card.id
            ) {}
            assert_eq!(peer.reply(id).await["result"]["outcome"]["outcome"], "cancelled");
            if id == 2 {
                peer.reply_without_card(3, json!({"outcome":"cancelled"})).await;
            }
            let allow = Decision::Selected {
                option: "allow".into(),
                effect: DecisionEffect::AllowOnce,
                message: None,
            };
            assert!(matches!(
                peer.session.respond(card.id, allow).await,
                Err(HarnessError::UnknownRequest(request)) if request == card.id
            ));
        }
        peer.announce("stale", "run_command").await;
        peer.ask(4, "stale", target(), false);
        let card = peer.card(reason).await;
        let mut stale = Normalizer::default();
        stale.begin_turn(card.turn, String::new());
        let mut resolution = None;
        let answer = peer.session.shared.answer_approval(
            card.id,
            Decision::Selected {
                option: "allow".into(),
                effect: DecisionEffect::AllowOnce,
                message: None,
            },
            None, None, &stale, &mut resolution,
        );
        assert!(matches!(answer, Ok(Decision::Cancelled)));
        assert!(!resolution.unwrap().allowed);
        peer.reply_without_card(4, json!({"outcome":"cancelled"})).await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn agy_full_access_cancels_a_late_request_for_a_recurring_tool_id() {
    run_agy_full_access(async |peer| {
        peer.announce(TOOL, "write_file").await;
        peer.finish().await;
        peer.start().await;
        peer.announce(TOOL, "write_file").await;
        peer.ask(1, TOOL, target(), false);
        assert_eq!(peer.reply(1).await["result"]["outcome"]["outcome"], "cancelled");
        assert!(matches!(
            peer.event().await,
            HarnessEvent::Event(EventKind::Notice { notice })
                if notice.code == "permission_request_cancelled" && notice.severity == Severity::Error
        ));
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn routed_names_cannot_be_changed_by_the_permission_frame() {
    run(async |peer| {
        for (index, name) in fleet_harness::DAEMON_ROUTED_TOOLS.iter().enumerate() {
            peer.announce(name, name).await;
            let mut fields = target();
            fields["name"] = json!("write_file");
            let id = (index + 1) as u64;
            peer.ask(id, name, fields, false);
            let card = peer.manual(id, None).await;
            assert!(matches!(card.subject, ApprovalSubject::Tool { name: actual, .. } if actual == *name));
        }
    }).await;
}

#[tokio::test(start_paused = true)]
async fn unannounced_or_malformed_target_needs_a_person() {
    run(async |peer| {
        peer.ask(1, "unknown", target(), false);
        peer.manual(1, Some("announce")).await;
        peer.announce(TOOL, "write_file").await;
        peer.ask(
            2,
            TOOL,
            json!({"locations":[{"path":PATH}, {"path":42}]}),
            false,
        );
        peer.manual(2, Some("complete")).await;
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn refused_terminal_carrier_retires_an_already_allowed_tool() {
    run(async |peer| {
        peer.announce(TOOL, "write_file").await;
        peer.ask(1, TOOL, target(), false);
        peer.approved(1).await;
        peer.ask(2, TOOL, json!({"status":"completed"}), true);
        assert_eq!(peer.reply(2).await["result"]["outcome"]["outcome"], "cancelled");
        assert!(matches!(trace_item(peer.event().await), Some(item) if matches!(&item.body, ItemBody::ToolCall(call) if call.status == ToolStatus::Completed)));
        assert!(peer.agent.rx.next().now_or_never().is_none());
    }).await;
}

#[tokio::test(start_paused = true)]
async fn router_refusal_preserves_terminal_evidence_and_first_request_order() {
    run(async |peer| {
        peer.announce(TOOL, "write_file").await;
        peer.ask(1, TOOL, target(), false);
        peer.approved(1).await;
        for (id, tool) in [(2, TOOL), (3, "another-tool")] {
            peer.send(json!({"jsonrpc":"2.0", "id":id, "method":"session/request_permission", "params":{
                "sessionId":"synthetic-session", "options":null,
                "toolCall":{"toolCallId":tool,"status":"completed"}
            }}));
            assert_eq!(peer.reply(id).await["error"]["code"], -32602);
        }
        assert!(matches!(trace_item(peer.event().await), Some(item) if matches!(&item.body, ItemBody::ToolCall(call) if call.status == ToolStatus::Completed)));
        peer.announce("another-tool", "write_file").await;
        peer.ask(4, "another-tool", target(), false);
        peer.manual(4, Some("already")).await;
    }).await;
}

#[tokio::test(start_paused = true)]
async fn regression_refused_overlong_tool_counts_toward_turn_limit() {
    run(async |peer| {
        peer.send(
            json!({"jsonrpc":"2.0", "id":1, "method":"session/request_permission", "params":{
                "sessionId":"synthetic-session", "options":null,
                "toolCall":{"toolCallId":"x".repeat(MAX_LABEL_BYTES + 1)}
            }}),
        );
        assert_eq!(peer.reply(1).await["error"]["code"], -32602);
        peer.ask(2, &"y".repeat(MAX_LABEL_BYTES + 1), target(), false);
        assert_eq!(
            peer.reply(2).await["result"]["outcome"]["outcome"],
            "cancelled"
        );
        for id in 3..=32 {
            peer.ask(id, &format!("unannounced-{id}"), target(), false);
            peer.manual(id, Some("")).await;
        }
        peer.announce(TOOL, "write_file").await;
        peer.ask(33, TOOL, target(), false);
        peer.manual(33, Some("limit")).await;
        assert_eq!(peer.cap_notices, 1);
        assert!(peer.session.automatic_withdrawal().is_none());
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn regression_manual_allow_after_deny_updates_transcript() {
    run_in_mode(PermissionMode::Ask, async |peer| {
        peer.announce(TOOL, "write_file").await;
        peer.ask(1, TOOL, target(), false);
        peer.manual(1, None).await;
        assert_eq!(peer.tool_status().await, ToolStatus::Denied);
        peer.ask(2, TOOL, target(), false);
        assert_eq!(peer.tool_status().await, ToolStatus::AwaitingApproval);
        let card = peer.card(None).await;
        peer.select(2, &card, "allow", DecisionEffect::AllowOnce)
            .await;
        assert_eq!(peer.tool_status().await, ToolStatus::Running);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn manually_approved_unannounced_agy_shell_times_out() {
    run_on(
        Connection::in_memory_with_config(WAIT, AcpAgentConfig::new(ANTIGRAVITY_ID, "unused")),
        PermissionMode::Ask,
        async |peer| {
            peer.ask(
                1,
                TOOL,
                json!({"name": "run_command", "kind": "execute"}),
                false,
            );
            let card = peer.card(None).await;
            tokio::time::advance(Duration::from_hours(1)).await;
            assert!(peer.agent.rx.next().now_or_never().is_none());
            peer.select(1, &card, "allow", DecisionEffect::AllowOnce)
                .await;
            assert_eq!(peer.tool_status().await, ToolStatus::Running);
            tokio::time::advance(Duration::from_hours(1)).await;
            let cancel = tokio::time::timeout(WAIT, peer.agent.rx.next())
                .await
                .expect("approved run_command must be cancelled");
            assert!(matches!(cancel, Some(TransportFrame::Single(message))
                if serde_json::to_value(&message).unwrap()["method"] == "session/cancel"));
            assert_eq!(peer.tool_status().await, ToolStatus::Failed);
            assert!(matches!(peer.event().await,
                HarnessEvent::Event(EventKind::TurnEnded {
                    outcome: TurnOutcome::Failed { message, retryable: false }, ..
                }) if message.contains("60 minutes")));
        },
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn regression_manual_move_keeps_announced_input_when_omitted() {
    run_in_mode(PermissionMode::Ask, async |peer| {
        let input = json!({"source":"/work/from.txt", "destination":"/work/to.txt"});
        peer.send(
            json!({"jsonrpc":"2.0", "method":"session/update", "params":{
                "sessionId":"synthetic-session", "update":{"sessionUpdate":"tool_call",
                    "toolCallId":TOOL, "name":"move_file", "kind":"move", "title":"Move file",
                    "status":"pending", "rawInput":input}
            }}),
        );
        assert_eq!(peer.tool_status().await, ToolStatus::Pending);
        peer.ask(
            1,
            TOOL,
            json!({"kind":"move", "locations":[
                {"path":"/work/from.txt"}, {"path":"/work/to.txt"}
            ]}),
            false,
        );
        let card = peer.manual(1, None).await;
        assert!(
            matches!(card.subject, ApprovalSubject::Tool { input: actual, .. } if actual == input)
        );
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn regression_ask_does_not_report_automatic_approval_limits() {
    run_in_mode(PermissionMode::Ask, async |peer| {
        peer.announce(TOOL, "write_file").await;
        for id in 1..=33 {
            let tool = if id == 1 { TOOL.to_owned() } else { format!("unannounced-{id}") };
            peer.ask(id, &tool, target(), false);
            let request = loop {
                match peer.event().await {
                    HarnessEvent::Event(EventKind::ApprovalRequested { request }) => break request,
                    HarnessEvent::Event(EventKind::Notice { notice }) => panic!("unexpected notice: {notice:?}"),
                    _ => {}
                }
            };
            let session = Arc::clone(&peer.session);
            let answer = session.respond(request.id, Decision::Selected {
                option: "deny".into(), effect: DecisionEffect::DenyOnce, message: None,
            });
            tokio::pin!(answer);
            loop {
                tokio::select! {
                    result = &mut answer => { result.unwrap(); break; }
                    event = peer.events.recv() => {
                        assert!(!matches!(event, Some(HarnessEvent::Event(EventKind::Notice { .. }))), "{event:?}");
                    }
                }
            }
            assert_eq!(peer.reply(id).await["result"]["outcome"]["optionId"], "deny");
        }
    }).await;
}

#[tokio::test(start_paused = true)]
async fn regression_automatic_approval_requires_absolute_targets() {
    run(async |peer| {
        peer.announce(TOOL, "write_file").await;
        peer.ask(1, TOOL, target(), false);
        peer.approved(1).await;
        for (id, fields) in [
            (2, json!({"locations":[{"path":"request.txt"}]})),
            (
                3,
                json!({"content":[{"type":"diff","path":"request.txt","newText":"example"}]}),
            ),
            (
                4,
                json!({"locations":[{"path":"/work/folder/../request.txt"}]}),
            ),
        ] {
            let tool = format!("tool-{id}");
            peer.announce(&tool, "write_file").await;
            peer.ask(id, &tool, fields, false);
            peer.manual(id, Some("complete")).await;
        }
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn regression_optional_nulls_do_not_hide_a_complete_target() {
    run(async |peer| {
        peer.announce(TOOL, "write_file").await;
        peer.ask(1, TOOL, json!({
            "locations":[{"path":PATH,"line":null,"_meta":null}],
            "content":[{"type":"diff","path":PATH,"oldText":null,"newText":"example","_meta":null}],
            "rawInput":null,
        }), false);
        peer.approved(1).await;
        peer.announce("another-tool", "write_file").await;
        peer.ask(
            2,
            "another-tool",
            json!({"content":[{
                "type":"diff","path":PATH,"oldText":null,"newText":"example","unknownField":null,
            }]}),
            false,
        );
        peer.manual(2, Some("complete")).await;
    })
    .await;
}
