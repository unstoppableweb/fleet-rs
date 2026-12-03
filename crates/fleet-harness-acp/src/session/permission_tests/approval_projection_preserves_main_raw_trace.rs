use super::*;
use sha2::{Digest, Sha256};

const MAIN: &str = "78a139712d6d09c8ea17940e34242d984cf39133";
const WAIT_TOOL: &str = fleet_core::event::NATIVE_WAIT_TOOL;
const SECOND: &str = "synthetic-second-tool";

#[derive(Default)]
struct Trace {
    items: HashMap<String, usize>,
    requests: HashMap<String, usize>,
    delivery: Vec<Value>,
    steps: Vec<Value>,
}

impl Trace {
    fn ordinal(ids: &mut HashMap<String, usize>, value: &mut Value) {
        if let Some(id) = value.as_str() {
            let next = ids.len() + 1;
            *value = json!(*ids.entry(id.into()).or_insert(next));
        }
    }

    fn requested(&mut self, request: &ApprovalRequest) {
        self.delivery
            .push(json!({"requested": [request.id, request.item]}));
    }

    fn event(&mut self, event: HarnessEvent) -> Option<Item> {
        if let Some((item, waiting)) = trace_routing(&event) {
            self.delivery.push(json!({"routing": [item, waiting]}));
        }
        match event {
            HarnessEvent::Event(EventKind::ApprovalRequested { request }) => {
                self.requested(&request);
                None
            }
            HarnessEvent::Event(EventKind::ApprovalResolved { request, decision }) => {
                self.delivery.push(json!({"resolved": [request, decision]}));
                None
            }
            event => {
                let display = trace_display(&event);
                let mut item = trace_item(event)?;
                if let ItemBody::ToolCall(call) = &mut item.body {
                    self.delivery
                        .push(json!({"upserted": [item.native_id, item.id, call.status]}));
                }
                if let (Some(status), ItemBody::ToolCall(call)) = (display, &mut item.body) {
                    call.status = status;
                }
                Some(item)
            }
        }
    }

    fn normalize(&mut self, events: &mut [Value]) {
        for event in events {
            if let Some(fields) = event.get_mut("tool") {
                Self::ordinal(&mut self.items, &mut fields[1]);
            } else if let Some(fields) = event.get_mut("upserted") {
                Self::ordinal(&mut self.items, &mut fields[1]);
            } else if let Some(fields) = event.get_mut("requested") {
                Self::ordinal(&mut self.requests, &mut fields[0]);
                Self::ordinal(&mut self.items, &mut fields[1]);
            } else if let Some(fields) = event.get_mut("resolved") {
                Self::ordinal(&mut self.requests, &mut fields[0]);
            } else if let Some(fields) = event.get_mut("routing") {
                Self::ordinal(&mut self.items, &mut fields[0]);
            }
        }
    }

    async fn update(&mut self, peer: &mut Peer, tool: &str, mut update: Value) -> ToolStatus {
        update["toolCallId"] = json!(tool);
        peer.send(
            json!({"jsonrpc":"2.0", "method":"session/update", "params":{
                "sessionId":"synthetic-session", "update":update,
            }}),
        );
        loop {
            if let Some(item) = self.event(peer.event().await)
                && item.native_id.as_deref() == Some(tool)
                && let ItemBody::ToolCall(call) = item.body
            {
                return call.status;
            }
        }
    }

    async fn announcement(&mut self, peer: &mut Peer, tool: &str, name: &str, status: &str) {
        self.update(peer, tool, json!({
            "sessionUpdate":"tool_call", "title":"Synthetic tool", "kind":"edit", "name":name, "status":status,
        })).await;
    }

    async fn checkpoint(&mut self, peer: &mut Peer, label: &str, tools: &[&'static str]) {
        let tools = tools.to_vec();
        let (mut tools, mut raw) = self
            .probe(
                peer,
                move |norm, out| (norm.trace_tools(&tools), std::mem::take(&mut out.raw)),
                None,
            )
            .await;
        self.normalize(&mut raw);
        for tool in tools["entries"].as_array_mut().unwrap() {
            if !tool.is_null() {
                Self::ordinal(&mut self.items, &mut tool[0]);
            }
        }
        let mut delivered = std::mem::take(&mut self.delivery);
        self.normalize(&mut delivered);
        let pending = self.reservations(peer);
        self.steps.push(json!({
            "at": label,
            "tools": tools,
            "reservations": pending,
            "raw": raw_sequence(&raw),
            "delivery": raw_sequence(&delivered),
        }));
    }

    fn reservations(&mut self, peer: &Peer) -> Value {
        let turns = peer.session.shared.turns.lock();
        let active = turns.active.as_ref();
        let seen = active.map(|turn| {
            let mut seen: Vec<_> = turn.permission_tools.iter().collect();
            seen.sort_unstable();
            seen
        });
        let pending = peer.session.shared.pending.lock();
        let mut ids: Vec<_> = pending
            .requests
            .iter()
            .map(|(id, record)| (trace_pending_key(record), record.wire_bytes, id.to_string()))
            .collect();
        ids.sort_unstable_by_key(|(tool, bytes, id)| {
            (*tool, *bytes, self.requests.get(id).copied())
        });
        let mut ids: Vec<_> = ids
            .into_iter()
            .map(|(tool, bytes, id)| {
                let mut id = json!(id);
                Self::ordinal(&mut self.requests, &mut id);
                (id.as_u64().unwrap(), tool, bytes)
            })
            .collect();
        ids.sort_unstable();
        json!({
            "pending": ids,
            "pending_bytes": pending.bytes,
            "queued_bytes": peer.session.shared.held.get().unwrap().trace_queued_permission_bytes(),
            "request_count": active.map(|turn| turn.permission_requests),
            "seen": seen,
        })
    }

    async fn probe<T: Send + 'static>(
        &mut self,
        peer: &mut Peer,
        observe: impl FnOnce(&mut Normalizer, &mut ApprovalTraceOutput) -> T + Send + 'static,
        release: Option<oneshot::Receiver<()>>,
    ) -> T {
        let (done, mut reply) = oneshot::channel();
        peer.session
            .tx
            .try_send(Inbound::Cmd(Cmd::ApprovalTrace {
                observe: Box::new(move |norm, out| {
                    let _ = done.send(observe(norm, out));
                }),
                release,
            }))
            .unwrap();
        let deadline = tokio::time::sleep(WAIT);
        tokio::pin!(deadline);
        loop {
            tokio::select! {
                biased;
                event = peer.events.recv() => { self.event(event.unwrap()); }
                value = &mut reply => return value.unwrap(),
                () = &mut deadline => panic!("approval checkpoint did not reach the actor"),
            }
        }
    }

    async fn start(&mut self, peer: &mut Peer, disabled: bool) {
        self.probe(
            peer,
            move |norm, out| {
                *out = ApprovalTraceOutput::default();
                norm.trace_disable_projection(disabled);
            },
            None,
        )
        .await;
    }

    async fn card(&mut self, peer: &mut Peer) -> ApprovalRequest {
        loop {
            let event = peer.event().await;
            if let HarnessEvent::Event(EventKind::ApprovalRequested { request }) = event {
                self.requested(&request);
                return request;
            }
            self.event(event);
        }
    }

    async fn wire_reply(&mut self, peer: &mut Peer, id: u64) {
        let reply = peer.reply(id).await;
        self.steps.push(json!({"sdk_reply":reply}));
    }

    async fn automatic(&mut self, peer: &mut Peer, id: u64) {
        loop {
            let event = peer.event().await;
            let done = matches!(&event, HarnessEvent::Event(EventKind::Notice { notice })
                if notice.code == "permission_auto_approved");
            assert!(!matches!(
                &event,
                HarnessEvent::Event(EventKind::ApprovalRequested { .. })
            ));
            self.event(event);
            if done {
                break;
            }
        }
        self.wire_reply(peer, id).await;
    }

    #[allow(
        clippy::print_stdout,
        reason = "the baseline capture reads these records"
    )]
    fn compare(self, name: &str, disabled: bool, mismatches: &mut Vec<String>) {
        if TRACE_BASELINE {
            if !disabled {
                println!("MAIN_TRACE {name} {}", json!(self.steps));
            }
            return;
        }
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/approval-main-trace.json"
        ))
        .unwrap();
        assert_eq!(fixture["base"], MAIN);
        let expected = fixture[name].as_array().unwrap();
        let mode = if disabled { "off" } else { "on" };
        compare_steps(name, mode, expected, &self.steps, mismatches);
    }
}

fn compare_steps(
    name: &str,
    mode: &str,
    expected: &[Value],
    actual: &[Value],
    mismatches: &mut Vec<String>,
) {
    for index in 0..expected.len().max(actual.len()) {
        match (expected.get(index), actual.get(index)) {
            (Some(Value::Object(expected)), Some(Value::Object(actual))) => {
                let fields = expected
                    .keys()
                    .chain(actual.keys())
                    .collect::<std::collections::BTreeSet<_>>();
                for field in fields {
                    let (expected, actual) = (expected.get(field), actual.get(field));
                    if expected != actual {
                        mismatches.push(format!("{name}, projection {mode}, step {index}, {field}: expected {expected:?}, got {actual:?}"));
                    }
                }
            }
            (expected, actual) if expected != actual => mismatches.push(format!(
                "{name}, projection {mode}, step {index}: expected {expected:?}, got {actual:?}"
            )),
            _ => {}
        }
    }
}

#[test]
fn delivery_comparison_detects_swapped_statuses_and_reports_later_mismatches() {
    let expected = [
        json!({"delivery":[{"upserted":[TOOL, 1, ToolStatus::AwaitingApproval]}, {"upserted":[SECOND, 2, ToolStatus::Running]}]}),
        json!({"person":"cancelled"}),
    ];
    let actual = [
        json!({"delivery":[{"upserted":[TOOL, 1, ToolStatus::Running]}, {"upserted":[SECOND, 2, ToolStatus::AwaitingApproval]}]}),
        json!({"person":"unknown_request"}),
    ];
    let mut mismatches = Vec::new();
    compare_steps("synthetic", "on", &expected, &actual, &mut mismatches);
    assert_eq!(mismatches.len(), 2);
    assert!(mismatches[0].contains("step 0, delivery"));
    assert!(mismatches[1].contains("step 1, person"));
}

#[test]
fn native_wait_delivery_comparison_rejects_a_status_swap() {
    if TRACE_BASELINE {
        return;
    }
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/approval-main-trace.json"
    ))
    .unwrap();
    let expected = fixture["withdrawal"].as_array().unwrap();
    let mut swapped = expected.clone();
    let mut seen = (false, false);
    for step in &mut swapped {
        let Some(delivery) = step.get_mut("delivery").and_then(Value::as_array_mut) else {
            continue;
        };
        for event in delivery {
            let Some(fields) = event.get_mut("upserted").and_then(Value::as_array_mut) else {
                continue;
            };
            if fields[0] != TOOL {
                continue;
            }
            match fields[2].as_str() {
                Some("awaiting_approval") => {
                    seen.0 = true;
                    fields[2] = json!(ToolStatus::Running);
                }
                Some("running") => {
                    seen.1 = true;
                    fields[2] = json!(ToolStatus::AwaitingApproval);
                }
                _ => {}
            }
        }
    }
    assert_eq!(seen, (true, true));
    let mut mismatches = Vec::new();
    compare_steps("withdrawal", "swapped", expected, &swapped, &mut mismatches);
    assert_eq!(mismatches.len(), 2, "{mismatches:?}");
    assert!(
        mismatches
            .iter()
            .all(|mismatch| mismatch.contains(", delivery:"))
    );
}

fn raw_sequence(raw: &[Value]) -> Value {
    if raw.len() < 64 {
        return json!(raw);
    }
    let wire = serde_json::to_vec(raw).unwrap();
    let digest: [u8; 32] = Sha256::digest(wire).into();
    json!({"count": raw.len(), "first": raw.first(), "last": raw.last(), "ordered_sha256": digest})
}

fn select_option(option: &str) -> Decision {
    Decision::Selected {
        option: option.into(),
        effect: DecisionEffect::AllowOnce,
        message: None,
    }
}

fn answer_result(result: Result<Decision, HarnessError>) -> Value {
    match result {
        Ok(decision) => json!(decision),
        Err(HarnessError::UnknownRequest(_)) => json!("unknown_request"),
        Err(HarnessError::Closed) => json!("closed"),
        Err(HarnessError::Protocol(_)) => json!("protocol"),
        Err(other) => panic!("unexpected person-answer result: {other}"),
    }
}

async fn answer(peer: &mut Peer, request: RequestId, decision: Decision) -> Value {
    let session = Arc::clone(&peer.session);
    tokio::time::timeout(WAIT, session.respond_with_outcome(request, decision, None))
        .await
        .map_or_else(|_| panic!("person answer timed out"), answer_result)
}

async fn withdraw(peer: &mut Peer, wire_id: u64, request: RequestId) {
    let marker = peer.sdk_cancellation(request);
    peer.send(
        json!({"jsonrpc":"2.0", "method":"$/cancel_request", "params":{"requestId":wire_id}}),
    );
    tokio::time::timeout(WAIT, marker.cancelled())
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn queued_person_answer_and_withdrawal() {
    let mut mismatches = Vec::new();
    for disabled in [false, true] {
        run_in_mode(PermissionMode::Ask, async |peer| {
            let mut trace = Trace::default();
            trace.start(peer, disabled).await;
            trace.announcement(peer, TOOL, WAIT_TOOL, "pending").await;
            peer.ask(1, TOOL, target(), false);
            let first = trace.card(peer).await;
            peer.ask(2, TOOL, target(), false);
            let second = trace.card(peer).await;
            trace.checkpoint(peer, "two open", &[TOOL]).await;
            let invalid = answer(peer, first.id, select_option("synthetic-invalid")).await;
            trace.steps.push(json!({"invalid_answer":invalid}));
            trace
                .checkpoint(peer, "invalid answer kept reservation", &[TOOL])
                .await;

            let (release, barrier) = oneshot::channel();
            trace.probe(peer, |_, _| {}, Some(barrier)).await;
            let session = Arc::clone(&peer.session);
            let choice = session.respond_with_outcome(first.id, select_option("allow"), None);
            tokio::pin!(choice);
            assert!(futures::poll!(choice.as_mut()).is_pending());
            withdraw(peer, 1, first.id).await;
            release.send(()).unwrap();
            let resolved = loop {
                tokio::select! {
                    result = &mut choice => break answer_result(result),
                    event = peer.events.recv() => { trace.event(event.unwrap()); }
                }
            };
            trace.steps.push(json!({"queued_answer": resolved}));
            trace.wire_reply(peer, 1).await;
            trace.checkpoint(peer, "first answer", &[TOOL]).await;
            let allowed = answer(peer, second.id, select_option("allow")).await;
            trace.steps.push(json!({"second_answer":allowed}));
            trace.wire_reply(peer, 2).await;
            trace.checkpoint(peer, "last answer", &[TOOL]).await;
            assert_eq!(
                trace
                    .update(
                        peer,
                        TOOL,
                        json!({"sessionUpdate":"tool_call_update", "status":"in_progress"})
                    )
                    .await,
                ToolStatus::Running
            );
            trace.checkpoint(peer, "native wait resumed", &[TOOL]).await;
            peer.finish().await;
            trace.checkpoint(peer, "ended", &[TOOL]).await;
            trace.compare("withdrawal", disabled, &mut mismatches);
        })
        .await;
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

#[tokio::test(start_paused = true)]
async fn blocked_target_flush_and_terminal_refusal() {
    let mut mismatches = Vec::new();
    for disabled in [false, true] {
        run(async |peer| {
            let mut trace = Trace::default();
            trace.start(peer, disabled).await;
            trace
                .announcement(peer, TOOL, "write_file", "pending")
                .await;
            occupy_sink(peer);
            peer.ask(1, TOOL, target(), false);
            let request = tokio::time::timeout(WAIT, async {
                loop {
                    if let Some(id) = peer.session.shared.pending.lock().requests.keys().next() {
                        break *id;
                    }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap();
            let before = trace.reservations(peer);
            assert!(peer.agent.rx.next().now_or_never().is_none());
            withdraw(peer, 1, request).await;
            let after = trace.reservations(peer);
            trace
                .steps
                .push(json!({"blocked":before,"withdrawn":after}));
            trace.event(peer.event().await);
            trace.wire_reply(peer, 1).await;
            trace
                .checkpoint(peer, "after automatic withdrawal", &[TOOL])
                .await;

            trace
                .announcement(peer, SECOND, "write_file", "pending")
                .await;
            peer.ask(2, SECOND, target(), false);
            trace.automatic(peer, 2).await;
            peer.ask(3, SECOND, json!({}), false);
            trace.card(peer).await;
            trace
                .checkpoint(peer, "live card before terminal refusal", &[TOOL, SECOND])
                .await;
            let (release, barrier) = oneshot::channel();
            trace.probe(peer, |_, _| {}, Some(barrier)).await;
            peer.send(
                json!({"jsonrpc":"2.0", "id":4, "method":"session/request_permission", "params":{
                    "sessionId":"synthetic-session", "options":null,
                    "toolCall":{"toolCallId":SECOND,"status":"completed"}
                }}),
            );
            trace.wire_reply(peer, 4).await;
            release.send(()).unwrap();
            trace.wire_reply(peer, 3).await;
            trace
                .checkpoint(peer, "terminal refusal", &[TOOL, SECOND])
                .await;
            trace.compare("blocked", disabled, &mut mismatches);
        })
        .await;
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

#[tokio::test(start_paused = true)]
async fn blocked_display_does_not_block_automatic_commit() {
    let mut mismatches = Vec::new();
    for disabled in [false, true] {
        run(async |peer| {
            let mut trace = Trace::default();
            trace.start(peer, disabled).await;
            trace.announcement(peer, TOOL, WAIT_TOOL, "pending").await;
            trace.announcement(peer, SECOND, "write_file", "pending").await;
            peer.ask(1, TOOL, json!({}), false);
            let first = trace.card(peer).await;
            peer.ask(2, TOOL, json!({}), false);
            let second = trace.card(peer).await;
            trace.checkpoint(peer, "two manual cards", &[TOOL, SECOND]).await;
            let denied = answer(peer, first.id, select_option("deny")).await;
            trace.steps.push(json!({"person":denied}));
            trace.wire_reply(peer, 1).await;
            trace.checkpoint(peer, "raw wait ended", &[TOOL, SECOND]).await;

            let (blocked, entered) = oneshot::channel();
            let (release, gate) = oneshot::channel();
            trace.probe(peer, move |_, out| out.display_gate = Some((blocked, gate)), None).await;
            let allowed = answer(peer, second.id, select_option("allow")).await;
            trace.steps.push(json!({"person":allowed}));
            trace.wire_reply(peer, 2).await;
            peer.ask(3, SECOND, target(), false);
            let reply = tokio::time::timeout(WAIT / 2, async {
                loop {
                    tokio::select! {
                        biased;
                        event = peer.events.recv() => { trace.event(event.unwrap()); }
                        frame = peer.agent.rx.next() => {
                            let TransportFrame::Single(frame) = frame.unwrap() else { panic!("unexpected batch") };
                            let reply = serde_json::to_value(frame).unwrap();
                            assert_eq!(reply["id"], 3);
                            break reply;
                        }
                    }
                }
            }).await;
            if !TRACE_BASELINE && !disabled {
                tokio::time::timeout(WAIT, entered).await.expect("display gate reached").unwrap();
            }
            trace.steps.push(json!({"committed_while_display_held":reply.as_ref().ok()}));
            let _ = release.send(());
            if reply.is_err() {
                loop {
                    let event = peer.event().await;
                    let committed = matches!(&event, HarnessEvent::Event(EventKind::Notice { notice })
                        if notice.code == "permission_auto_approved");
                    trace.event(event);
                    if committed { break; }
                }
                let _ = peer.reply(3).await;
            }
            trace.checkpoint(peer, "after commit", &[TOOL, SECOND]).await;
            trace.compare("display_blocked", disabled, &mut mismatches);
        }).await;
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

#[tokio::test(start_paused = true)]
async fn queued_router_bytes_saturate_before_the_pending_store() {
    let mut mismatches = Vec::new();
    for disabled in [false, true] {
        run_in_mode(PermissionMode::Ask, async |peer| {
            let mut trace = Trace::default();
            trace.start(peer, disabled).await;
            let (release, barrier) = oneshot::channel();
            trace.probe(peer, |_, _| {}, Some(barrier)).await;
            let payload = json!({"rawInput": "x".repeat(2 * 1024 * 1024)});
            peer.ask(1, TOOL, payload.clone(), false);
            peer.ask(2, SECOND, payload, false);
            trace.wire_reply(peer, 2).await;
            let reserved = trace.reservations(peer);
            assert_eq!(reserved["pending"], json!([]));
            assert!(reserved["queued_bytes"].as_u64().unwrap() > 2 * 1024 * 1024);
            trace.steps.push(json!({"queue_saturated":reserved}));
            release.send(()).unwrap();
            let card = trace.card(peer).await;
            trace
                .checkpoint(peer, "router charge moved to store", &[TOOL, SECOND])
                .await;
            let result = answer(peer, card.id, select_option("deny")).await;
            trace.steps.push(json!({"person":result}));
            trace.wire_reply(peer, 1).await;
            trace
                .checkpoint(peer, "after release", &[TOOL, SECOND])
                .await;
            trace.compare("router_byte_cap", disabled, &mut mismatches);
        })
        .await;
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

#[tokio::test(start_paused = true)]
async fn first_request_after_eviction_requires_announcement() {
    check_first_request_after_eviction(false).await;
}

#[tokio::test(start_paused = true)]
async fn first_request_after_eviction_accepts_a_real_announcement() {
    check_first_request_after_eviction(true).await;
}

async fn check_first_request_after_eviction(announced: bool) {
    let mut mismatches = Vec::new();
    for disabled in [false, true] {
        {
            run(async |peer| {
                let mut trace = Trace::default();
                trace.start(peer, disabled).await;
                peer.ask(1, "synthetic-held-card", json!({}), false);
                trace.card(peer).await;
                trace
                    .announcement(peer, TOOL, "write_file", "completed")
                    .await;
                trace.checkpoint(peer, "before eviction", &[TOOL]).await;
                for index in 0..crate::translate::MAX_TOOLS {
                    trace
                        .announcement(
                            peer,
                            &format!("synthetic-completed-{index}"),
                            "write_file",
                            "completed",
                        )
                        .await;
                }
                trace
                    .checkpoint(
                        peer,
                        "after eviction",
                        &[TOOL, "synthetic-completed-0", "synthetic-completed-1"],
                    )
                    .await;
                trace
                    .update(
                        peer,
                        TOOL,
                        json!({"sessionUpdate":"tool_call_update", "status":"in_progress"}),
                    )
                    .await;
                if announced {
                    trace
                        .announcement(peer, TOOL, "write_file", "in_progress")
                        .await;
                }
                trace
                    .checkpoint(peer, "before first request", &[TOOL])
                    .await;
                peer.ask(2, TOOL, target(), false);
                if announced {
                    trace.automatic(peer, 2).await;
                } else {
                    let card = trace.card(peer).await;
                    let selected = answer(peer, card.id, select_option("deny")).await;
                    trace.steps.push(json!({"person": selected}));
                    trace.wire_reply(peer, 2).await;
                }
                trace.checkpoint(peer, "after first request", &[TOOL]).await;
                let new_tool = "synthetic-display-at-capacity";
                trace
                    .announcement(peer, new_tool, "write_file", "in_progress")
                    .await;
                let status = trace
                    .update(
                        peer,
                        new_tool,
                        json!({"sessionUpdate":"tool_call_update", "title":"Changed title"}),
                    )
                    .await;
                trace.checkpoint(peer, "status-less raw update", &[new_tool]).await;
                trace.compare(if announced { "reannounced" } else { "unannounced" }, disabled, &mut mismatches);
                if status != ToolStatus::Running {
                    mismatches.push(format!("a status-less update must preserve Running, got {status:?} (projection disabled: {disabled})"));
                }
            })
            .await;
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

#[tokio::test(start_paused = true)]
async fn sdk_send_failure_and_router_charge_are_observable() {
    let mut mismatches = Vec::new();
    for disabled in [false, true] {
        run_in_mode(PermissionMode::Ask, async |peer| {
            let mut trace = Trace::default();
            trace.start(peer, disabled).await;
            let (release, barrier) = oneshot::channel();
            trace.probe(peer, |_, _| {}, Some(barrier)).await;

            let router = Arc::clone(&peer.session.shared.conn.router);
            let (client, agent) = Channel::duplex();
            let (disconnect, finish) = oneshot::channel();
            let sdk = tokio::spawn(Client.v1().on_receive_request(
                async move |request: RawPermissionRequest, responder, _cx| {
                    router.route_permission(&request.0, PermissionResponder::Sdk(responder)).await;
                    Ok(())
                }, agent_client_protocol::on_receive_request!(),
            ).connect_with(client, async move |_| {
                finish.await.unwrap();
                Ok(())
            }));
            let message = json!({"jsonrpc":"2.0", "id":7, "method":"session/request_permission", "params":{
                "sessionId":"synthetic-session", "toolCall":{"toolCallId":TOOL,"title":"Synthetic tool","kind":"edit"},
                "options":[{"optionId":"allow","name":"Allow","kind":"allow_once"}],
            }});
            agent.tx.unbounded_send(TransportFrame::Single(serde_json::from_value(message).unwrap())).unwrap();
            let charged = tokio::time::timeout(WAIT, async {
                loop {
                    let bytes = peer.session.shared.held.get().unwrap().trace_queued_permission_bytes();
                    if bytes != 0 { break bytes; }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }).await.unwrap();
            trace.steps.push(json!({"router_bytes":charged,"store_bytes":peer.session.shared.pending.lock().bytes}));
            release.send(()).unwrap();
            let card = trace.card(peer).await;
            trace.checkpoint(peer, "at store", &[TOOL]).await;
            disconnect.send(()).unwrap();
            tokio::time::timeout(WAIT, sdk).await.unwrap().unwrap().unwrap();

            let result = answer(peer, card.id, select_option("allow")).await;
            trace.steps.push(json!({"sdk_enqueue":result}));
            trace.checkpoint(peer, "failed send", &[TOOL]).await;
            trace.compare("send_failure", disabled, &mut mismatches);
        }).await;
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

#[tokio::test(start_paused = true)]
async fn pending_count_saturates_independently() {
    check_pending_saturation(false).await;
}

#[tokio::test(start_paused = true)]
async fn pending_bytes_saturate_independently() {
    check_pending_saturation(true).await;
}

async fn check_pending_saturation(byte_budget: bool) {
    let mut mismatches = Vec::new();
    for disabled in [false, true] {
        {
            run_in_mode(PermissionMode::Ask, async |peer| {
                let mut trace = Trace::default();
                trace.start(peer, disabled).await;
                let fields = if byte_budget { json!({"rawInput":"x".repeat(63 * 1024)}) } else { target() };
                let limit = if byte_budget { 16 } else { MAX_OPEN_PERMISSIONS };
                let mut first = None;
                for index in 0..limit {
                    peer.ask(index as u64 + 1, &format!("synthetic-cap-{index}"), fields.clone(), false);
                    let card = trace.card(peer).await;
                    first.get_or_insert(card.id);
                }
                trace.checkpoint(peer, "at cap", &["synthetic-cap-0"]).await;
                let overflow = limit as u64 + 1;
                peer.ask(overflow, "synthetic-overflow", fields.clone(), false);
                loop {
                    let event = peer.event().await;
                    if matches!(&event, HarnessEvent::Event(EventKind::Notice { notice }) if notice.code == "permission_request_limit") { break; }
                    assert!(!matches!(&event, HarnessEvent::Event(EventKind::ApprovalRequested { .. })));
                    trace.event(event);
                }
                trace.wire_reply(peer, overflow).await;
                trace.checkpoint(peer, "refused", &["synthetic-overflow"]).await;
                let selected = answer(peer, first.unwrap(), select_option("deny")).await;
                trace.steps.push(json!({"person":selected}));
                trace.wire_reply(peer, 1).await;
                trace.checkpoint(peer, "released", &["synthetic-cap-0"]).await;
                peer.ask(overflow + 1, "synthetic-refilled", fields, false);
                trace.card(peer).await;
                trace.checkpoint(peer, "refilled", &["synthetic-refilled"]).await;
                trace.compare(if byte_budget { "byte_cap" } else { "count_cap" }, disabled, &mut mismatches);
            }).await;
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}
