use std::io::Write as _;

use fleet_core::event::{ApprovalRequest, ApprovalSubject};
use fleet_core::question::{Answer, Question, QuestionDelivery, QuestionInput, Reply, Unanswered};
use serde_json::{Value, json};

use super::*;

const AGY_QUESTION: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/agy-1.5.13-question.jsonl"
);
const PROMPT: &str = "Use the ask_question tool to ask me \"Which color?\" with exactly Red and Blue as options. After I answer, reply with the color only.";

fn questions(request: &ApprovalRequest) -> &[Question] {
    assert_eq!(request.options, []);
    let ApprovalSubject::Questions {
        delivery: QuestionDelivery::Blocking,
        questions,
    } = &request.subject
    else {
        panic!("expected a blocking question, got {:?}", request.subject);
    };
    questions
}

fn given(question: &str, chosen: &[&str], text: Option<&str>) -> Answer {
    Answer {
        question: question.into(),
        reply: Reply::Given {
            chosen: chosen.iter().map(ToString::to_string).collect(),
            text: text.map(str::to_owned),
            notes: None,
        },
    }
}

fn unanswered(question: &str, reason: Unanswered) -> Answer {
    Answer {
        question: question.into(),
        reply: Reply::Unanswered { reason },
    }
}

fn fixture(opt_in: bool, exchange: &[(bool, Value)]) -> tempfile::NamedTempFile {
    peer_fixture("mock", opt_in, exchange)
}

fn peer_fixture(peer: &str, opt_in: bool, exchange: &[(bool, Value)]) -> tempfile::NamedTempFile {
    let mut caps = json!({"fs":{"readTextFile":false,"writeTextFile":false},"terminal":false,"auth":{"terminal":false}});
    if opt_in {
        caps["elicitation"] = json!({"form":{}});
    }
    let mut file = tempfile::NamedTempFile::new().unwrap();
    for (out, msg) in [
        (false, json!({"id":1,"method":"initialize","params":{"clientCapabilities":caps}})),
        (true, json!({"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentInfo":{"name":peer,"version":"1.5.13"}}})),
        (false, json!({"id":2,"method":"session/new"})),
        (true, json!({"jsonrpc":"2.0","id":2,"result":{"sessionId":"mock-form"}})),
    ]
    .iter()
    .chain(exchange)
    {
        let dir = if *out { "out" } else { "in" };
        writeln!(file, "{}", json!({"dir":dir,"msg":msg})).unwrap();
    }
    file
}

fn form(schema: &Value, id: u64) -> Value {
    json!({"jsonrpc":"2.0","id":id,"method":"elicitation/create","params":{
        "sessionId":"mock-form","mode":"form","message":"Question", "requestedSchema":schema
    }})
}

fn prompt() -> Value {
    json!({"id":3,"method":"session/prompt"})
}

fn prompt_end(id: u64) -> Value {
    json!({"jsonrpc":"2.0","id":id,"result":{"stopReason":"end_turn"}})
}

fn expected_answer(id: u64, result: &Value) -> Value {
    json!({"id":id,"result":result})
}

fn schema(properties: &Value) -> Value {
    json!({"type":"object","properties":properties})
}

fn invalid_params(id: u64) -> Value {
    json!({"id":id,"error":{"code":-32602}})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_turn_forms_keep_the_persons_answers_during_a_steer() {
    let fields = schema(&json!({"text":{"type":"string"}}));
    let answer =
        |id, value: &str| expected_answer(id, &json!({"action":"accept","content":{"text":value}}));
    let file = peer_fixture(
        "Antigravity ACP Server",
        true,
        &[
            (false, prompt()),
            (true, form(&fields, 70)),
            (false, json!({"id":4,"method":"session/prompt"})),
            (false, answer(70, "first")),
            (true, form(&fields, 71)),
            (false, answer(71, "second")),
            (true, prompt_end(3)),
            (true, prompt_end(4)),
        ],
    );
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream, first) = start_form(&driver).await;
    session.steer(TurnInput::text("next")).await.unwrap();
    for (request, value) in [(Some(first), "first"), (None, "second")] {
        let request = match request {
            Some(request) => request,
            None => approval(&mut stream).await,
        };
        let answer = session
            .respond_with_outcome(
                request.id,
                Decision::Answers {
                    answers: vec![given("text", &[], Some(value))],
                },
                None,
            )
            .await
            .unwrap();
        assert!(matches!(answer, Decision::Answers { .. }), "{answer:?}");
    }
    assert_eq!(
        outcome(&until_turn_end(&mut stream).await),
        &TurnOutcome::Completed
    );
    assert_eq!(agy_log(&log).matches("client-response").count(), 2);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_4_rejects_long_form_ids_without_opening_an_approval() {
    let long_id = "é".repeat(129);
    let mut request = form(&schema(&json!({"text":{"type":"string"}})), 70);
    request["id"] = json!(&long_id);
    let mut file = fixture(true, &[(false, prompt()), (true, request)]);
    writeln!(
        file,
        "{}",
        json!({"dir":"await-response","msg":{"id":long_id}})
    )
    .unwrap();
    writeln!(file, "{}", json!({"dir":"out","msg":prompt_end(3)})).unwrap();
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    let events = until_turn_end(&mut stream).await;
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, EventKind::ApprovalRequested { .. }))
    );
    let TurnOutcome::Failed { message, .. } = outcome(&events) else {
        panic!("unreplyable form did not fail the turn: {events:?}");
    };
    assert!(
        message.contains("the agent sent a request Fleet could not answer"),
        "{message}"
    );
    assert!(
        !message.contains(&long_id),
        "the rejected ID must not be echoed"
    );
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gate_2_uses_sdk_method_and_id_for_duplicate_members() {
    let mut file = fixture(true, &[(false, prompt())]);
    let wire = form(&schema(&json!({"text":{"type":"string"}})), 73);
    let params = &wire["params"];
    let padding = "x".repeat(8192);
    writeln!(file, r#"{{"dir":"out","msg":{{"jsonrpc":"2.0","id":70,"method":"session/request_permission","padding":"{padding}","params":{params},"method":"elicitation/create","id":73}}}}"#).unwrap();
    writeln!(
        file,
        "{}",
        json!({"dir":"in","msg":expected_answer(73, &json!({"action":"decline"}))})
    )
    .unwrap();
    writeln!(file, "{}", json!({"dir":"out","msg":prompt_end(3)})).unwrap();
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream, request) = start_form(&driver).await;
    check_answer(
        session.as_ref(),
        &mut stream,
        request,
        Decision::Answers { answers: vec![] },
    )
    .await;
    assert!(!agy_log(&log).contains("replay-mismatch"));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gate_2_cancels_both_pooled_forms_while_one_sink_is_blocked() {
    let requested = schema(&json!({"text":{"type":"string"}}));
    let neighbour_form = |id| {
        let mut request = form(&requested, id);
        request["params"]["sessionId"] = json!("neighbour");
        request
    };
    let mut oversized = neighbour_form(73);
    oversized["id"] = json!("x".repeat(257));
    let mut file = fixture(
        true,
        &[
            (false, json!({"id":4,"method":"session/new"})),
            (
                true,
                json!({"jsonrpc":"2.0","id":4,"result":{"sessionId":"neighbour"}}),
            ),
            (false, prompt()),
            (true, form(&requested, 70)),
            (true, form(&requested, 74)),
            (true, form(&requested, 75)),
            (false, json!({"id":5,"method":"session/prompt"})),
            (
                true,
                json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":74}}),
            ),
            (false, expected_answer(74, &json!({"action":"cancel"}))),
            (
                true,
                json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":75}}),
            ),
            (false, expected_answer(75, &json!({"action":"cancel"}))),
            (true, neighbour_form(71)),
            (true, neighbour_form(72)),
            (false, expected_answer(72, &json!({"action":"decline"}))),
            (true, oversized),
        ],
    );
    writeln!(file, "{}", json!({"dir":"await-cancels","msg":[70,71]})).unwrap();
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, supervisor) = driver(vec![recorded_agent(file.path(), &log)]);
    let agent = fleet_harness_acp::ANTIGRAVITY_ID;
    let (sink, mut blocked_stream) = channel(32);
    let blocked = tokio::time::timeout(WAIT, driver.open(spec(agent), sink.clone()))
        .await
        .unwrap()
        .unwrap();
    let (neighbour, mut stream) = open(&driver, agent).await;
    assert_eq!(supervisor.spawned_total(), 1);
    assert_eq!(blocked.os_pid(), neighbour.os_pid());
    blocked
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    let first = approval(&mut blocked_stream).await;
    let dequeued = approval(&mut blocked_stream).await;
    let queued = approval(&mut blocked_stream).await;
    while sink.queued() < 31 {
        assert!(sink.try_send(HarnessEvent::PermissionMode(PermissionMode::Ask)));
    }
    neighbour
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    let second = approval(&mut stream).await;
    let trigger = approval(&mut stream).await;
    tokio::time::timeout(WAIT, async {
        while sink.queued() != 32 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the first resolution filled the last slot before the notice");
    neighbour
        .respond(trigger.id, Decision::Answers { answers: vec![] })
        .await
        .unwrap();
    wait_for_cancels(&log, 4).await;
    assert_eq!(sink.queued(), 32, "the blocked sink was not drained");
    let events = until_turn_end(&mut blocked_stream).await;
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event,
                EventKind::Notice { notice } if notice.code == "acp_form_cancelled_by_agent"
            ))
            .count(),
        2,
        "a dequeued cancellation must retain its undelivered notice"
    );
    for id in [first.id, dequeued.id, queued.id] {
        assert_eq!(events.iter().filter(|event| matches!(event,
            EventKind::ApprovalResolved { request, decision: Decision::Cancelled } if *request == id
        )).count(), 1, "the resolution must be emitted exactly once");
    }
    assert!(matches!(
        outcome(&until_turn_end(&mut stream).await),
        TurnOutcome::Failed { .. }
    ));
    assert!(
        blocked
            .respond(first.id, Decision::Cancelled)
            .await
            .is_err()
    );
    assert!(
        neighbour
            .respond(second.id, Decision::Cancelled)
            .await
            .is_err()
    );
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_4_withdraws_agent_cancelled_form_and_refuses_late_answer() {
    let requested = schema(&json!({"text":{"type":"string"}}));
    let mut exchange = vec![(false, prompt())];
    exchange.extend((70..78).map(|id| (true, form(&requested, id))));
    exchange.extend([
        (false, expected_answer(77, &json!({"action":"decline"}))),
        (
            true,
            json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":70}}),
        ),
        (false, expected_answer(70, &json!({"action":"cancel"}))),
        (true, form(&requested, 78)),
        (true, form(&requested, 79)),
        (false, expected_answer(79, &json!({"action":"decline"}))),
        (true, prompt_end(3)),
    ]);
    let file = fixture(true, &exchange);
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream, cancelled) = start_form(&driver).await;
    let mut trigger = approval(&mut stream).await;
    for _ in 0..6 {
        trigger = approval(&mut stream).await;
    }
    let skip = || Decision::Answers { answers: vec![] };
    session.respond(trigger.id, skip()).await.unwrap();
    let mut resolved = false;
    let mut noticed = false;
    let mut replacement = None;
    tokio::time::timeout(WAIT, async {
        while let Some(event) = stream.recv().await {
            match event {
                HarnessEvent::Event(EventKind::ApprovalResolved { request, decision })
                    if request == cancelled.id =>
                {
                    assert_eq!(decision, Decision::Cancelled);
                    resolved = true;
                }
                HarnessEvent::Event(EventKind::Notice { notice })
                    if notice.message.contains("cancelled by the agent") =>
                {
                    noticed = true;
                }
                HarnessEvent::Event(EventKind::ApprovalRequested { request }) => {
                    if replacement.replace(request).is_some() {
                        break;
                    }
                }
                _ => {}
            }
        }
    })
    .await
    .expect("agent cancellation must withdraw the form and release its slot");
    assert!(resolved && noticed);
    assert!(
        matches!(session.respond(cancelled.id, skip()).await, Err(HarnessError::UnknownRequest(id)) if id == cancelled.id)
    );
    session
        .respond(replacement.unwrap().id, skip())
        .await
        .unwrap();
    assert_eq!(
        *outcome(&until_turn_end(&mut stream).await),
        TurnOutcome::Completed
    );
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_4_validates_form_formats() {
    let cases = [
        ("date", "tomorrow", false),
        ("date", "2023-02-29", false),
        ("date", "2024-02-29", true),
        ("date-time", "2024-02-29 12:30:00+05:30", false),
        ("date-time", "2024-02-29T12:30:00+05:30", true),
        ("uri", "/relative/path", false),
        ("uri", "https://example.invalid/%ZZ", false),
        ("uri", "mailto:person@example.invalid", true),
        ("email", "person@example+invalid", false),
        ("email", "Person <person@example.invalid>", false),
        ("email", r#""space\ here"@example.invalid"#, true),
    ];
    let mut exchange = vec![(false, prompt())];
    for (id, (format, text, valid)) in (70..).zip(cases) {
        let requested = schema(&json!({"text":{"type":"string","format":format}}));
        exchange.push((true, form(&requested, id)));
        let result = if valid {
            json!({"action":"accept","content":{"text":text}})
        } else {
            json!({"action":"decline"})
        };
        exchange.push((false, expected_answer(id, &result)));
    }
    let unsupported = schema(&json!({"text":{"type":"string","format":"hostname"}}));
    exchange.extend([
        (true, form(&unsupported, 90)),
        (false, invalid_params(90)),
        (true, prompt_end(3)),
    ]);
    let file = fixture(true, &exchange);
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    for (_, text, _) in cases {
        let request = approval(&mut stream).await;
        let answer = Decision::Answers {
            answers: vec![given("text", &[], Some(text))],
        };
        session.respond(request.id, answer).await.unwrap();
    }
    ends_without_questions(&mut stream).await;
    assert!(agy_log(&log).contains("client-error -32602"));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_4_open_regex_validators_charge_and_release_the_session_budget() {
    let three = schema(&json!({
        "alpha":{"type":"string","pattern":"a"},
        "beta":{"type":"string","pattern":"b"},
        "gamma":{"type":"string","pattern":"g"}
    }));
    let one = schema(&json!({"delta":{"type":"string","pattern":"d"}}));
    let plain = schema(&json!({"text":{"type":"string"}}));
    let decline = |id| (false, expected_answer(id, &json!({"action":"decline"})));
    let file = fixture(
        true,
        &[
            (false, prompt()),
            (true, form(&three, 70)),
            (true, form(&plain, 71)),
            decline(71),
            (true, form(&one, 72)),
            (false, invalid_params(72)),
            decline(70),
            (true, form(&one, 73)),
            decline(73),
            (true, prompt_end(3)),
        ],
    );
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream, first) = start_form(&driver).await;
    let trigger = approval(&mut stream).await;
    let skip = || Decision::Answers { answers: vec![] };
    session.respond(trigger.id, skip()).await.unwrap();
    wait_for_invalid_params(&log, 1).await;
    session.respond(first.id, skip()).await.unwrap();
    let replacement = approval(&mut stream).await;
    assert_eq!(questions(&replacement)[0].id, "delta");
    session.respond(replacement.id, skip()).await.unwrap();
    assert_eq!(
        *outcome(&until_turn_end(&mut stream).await),
        TurnOutcome::Completed
    );
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_3_refuses_bounds_without_exact_decimal_text() {
    let requested = schema(&json!({"value":{"type":"number","minimum":"EXACT_BOUND"}}));
    let file = fixture(
        true,
        &[
            (false, prompt()),
            (true, form(&requested, 70)),
            (
                false,
                json!({"id":70,"error":{"code":-32602,"data":"requestedSchema numeric bounds must use JSON integers; ACP cannot verify decimal precision"}}),
            ),
            (true, prompt_end(3)),
        ],
    );
    let script = std::fs::read_to_string(file.path())
        .unwrap()
        .replace("\"EXACT_BOUND\"", "1.00000000000000000001")
        .replace("elicitation/create", "elicitation\\/create");
    std::fs::write(file.path(), script).unwrap();
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    ends_without_questions(&mut stream).await;
    assert!(!agy_log(&log).contains("replay-mismatch"));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_3_rejects_over_budget_forms_before_enqueue() {
    let padded = |bytes| {
        let mut requested = schema(&json!({"text":{"type":"string"}}));
        requested["_meta"] = json!({"padding":"x".repeat(bytes)});
        requested
    };
    let over_limit = padded(1024 * 1024);
    let under_limit = padded(600 * 1024);
    let file = fixture(
        true,
        &[
            (false, prompt()),
            (true, form(&over_limit, 70)),
            (false, invalid_params(70)),
            (true, form(&under_limit, 71)),
            (true, form(&under_limit, 72)),
            (false, invalid_params(72)),
            (false, expected_answer(71, &json!({"action":"cancel"}))),
            (true, prompt_end(3)),
        ],
    );
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream) = start_blocked_form_turn(&driver).await;
    wait_for_invalid_params(&log, 2).await;
    let request = approval(&mut stream).await;
    session
        .respond(request.id, Decision::Cancelled)
        .await
        .unwrap();
    let events = ends_without_questions(&mut stream).await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    driver.shutdown().await;
}

async fn start_blocked_form_turn(driver: &AcpDriver) -> (Session, EventStream) {
    let (sink, stream) = channel(32);
    let session = tokio::time::timeout(
        WAIT,
        driver.open(spec(fleet_harness_acp::ANTIGRAVITY_ID), sink.clone()),
    )
    .await
    .unwrap()
    .unwrap();
    while sink.try_send(HarnessEvent::PermissionMode(PermissionMode::Ask)) {}
    assert_eq!(sink.queued(), 32);
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    (session, stream)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn light_gate_close_precedes_a_queued_pattern_error() {
    let invalid = schema(&json!({"text":{"type":"string","pattern":"["}}));
    let barrier = schema(&json!({"text":{"type":"string","format":"hostname"}}));
    let file = fixture(
        true,
        &[
            (false, prompt()),
            (true, form(&invalid, 70)),
            (true, form(&barrier, 71)),
            (false, invalid_params(71)),
            (false, expected_answer(70, &json!({"action":"cancel"}))),
            (false, json!({"method":"session/cancel"})),
        ],
    );
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream) = start_blocked_form_turn(&driver).await;
    wait_for_invalid_params(&log, 1).await;
    session.close(CloseMode::Park).await.unwrap();
    let events = until_turn_end(&mut stream).await;
    assert_eq!(*outcome(&events), TurnOutcome::Interrupted);
    wait_for_cancels(&log, 1).await;
    assert!(!agy_log(&log).contains("replay-mismatch"));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_3_checks_text_limits_and_rejects_unsupported_patterns() {
    let constrained =
        schema(&json!({"text":{"type":"string","minLength":2,"maxLength":3,"pattern":"é"}}));
    let exchange = [
        (false, prompt()),
        (
            true,
            form(
                &schema(&json!({"text":{"type":"string","pattern":"["}})),
                70,
            ),
        ),
        (false, invalid_params(70)),
        (
            true,
            form(
                &schema(&json!({"text":{"type":"string","pattern":"(?=x)x"}})),
                71,
            ),
        ),
        (false, invalid_params(71)),
        (
            true,
            form(
                &schema(&json!({"text":{"type":"string","maxLength":3}})),
                72,
            ),
        ),
        (false, expected_answer(72, &json!({"action":"decline"}))),
        (true, form(&constrained, 73)),
        (false, expected_answer(73, &json!({"action":"decline"}))),
        (true, form(&constrained, 74)),
        (false, expected_answer(74, &json!({"action":"decline"}))),
        (true, form(&constrained, 75)),
        (
            false,
            expected_answer(75, &json!({"action":"accept","content":{"text":"aé🦀"}})),
        ),
        (true, prompt_end(3)),
    ];
    let file = fixture(true, &exchange);
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    wait_for_invalid_params(&log, 2).await;
    let first = approval(&mut stream).await;
    let answer = |text| Decision::Answers {
        answers: vec![given("text", &[], Some(text))],
    };
    session.respond(first.id, answer("four")).await.unwrap();
    for text in ["é", "abc", "aé🦀"] {
        let request = approval(&mut stream).await;
        session.respond(request.id, answer(text)).await.unwrap();
    }
    assert_eq!(
        *outcome(&until_turn_end(&mut stream).await),
        TurnOutcome::Completed
    );
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_2_bounds_concurrent_form_count_and_wire_bytes() {
    let small = schema(&json!({"text":{"type":"string"}}));
    let options: Vec<_> = (0..59)
        .map(|index| json!({"const":index.to_string(),"title":format!("{index}:{}", "\u{001f}".repeat(680))}))
        .collect();
    let large = schema(&json!({"choice":{"type":"string","oneOf":options}}));
    let cancel = |id| expected_answer(id, &json!({"action":"cancel"}));
    let mut exchange = vec![(false, prompt())];
    exchange.extend((70..=78).map(|id| (true, form(&small, id))));
    exchange.push((false, cancel(78)));
    exchange.extend((70..78).map(|id| (false, cancel(id))));
    exchange.extend((80..=84).map(|id| (true, form(&large, id))));
    exchange.push((false, invalid_params(84)));
    exchange.push((false, cancel(80)));
    exchange.push((true, form(&large, 85)));
    exchange.extend((81..84).map(|id| (false, cancel(id))));
    exchange.push((false, cancel(85)));
    exchange.push((true, prompt_end(3)));

    let file = fixture(true, &exchange);
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream, first) = start_form(&driver).await;
    let mut small_requests = vec![first];
    for _ in 1..8 {
        small_requests.push(approval(&mut stream).await);
    }
    assert!(
        matches!(next_kind(&mut stream).await, EventKind::Notice { notice } if notice.severity == Severity::Warning)
    );
    for request in small_requests {
        session
            .respond(request.id, Decision::Cancelled)
            .await
            .unwrap();
    }

    let mut large_requests = Vec::new();
    for _ in 0..4 {
        large_requests.push(approval(&mut stream).await);
    }
    wait_for_invalid_params(&log, 1).await;
    let mut requests = large_requests.into_iter();
    session
        .respond(requests.next().unwrap().id, Decision::Cancelled)
        .await
        .unwrap();
    let replacement = approval(&mut stream).await;
    for request in requests.chain([replacement]) {
        session
            .respond(request.id, Decision::Cancelled)
            .await
            .unwrap();
    }
    assert_eq!(
        *outcome(&until_turn_end(&mut stream).await),
        TurnOutcome::Completed
    );
    assert!(!agy_log(&log).contains("replay-mismatch"));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_2_checks_native_numeric_constraints() {
    let cases = [
        (
            json!({"type":"integer","minimum":9_007_199_254_740_993_i64}),
            "9007199254740992",
            None,
        ),
        (
            json!({"type":"number","minimum":9_007_199_254_740_993_i64}),
            "9007199254740992",
            None,
        ),
        (
            json!({"type":"integer","maximum":9_007_199_254_740_992_i64}),
            "9007199254740993",
            None,
        ),
        (
            json!({"type":"integer","minimum":9_007_199_254_740_993_i64}),
            "9007199254740993",
            Some(json!(9_007_199_254_740_993_i64)),
        ),
        (
            json!({"type":"number","minimum":0,"maximum":1}),
            "0.3",
            Some(json!(0.3)),
        ),
        (json!({"type":"number","maximum":0}), "0.71", None),
        (json!({"type":"number","minimum":1}), "0.29", None),
        (
            json!({"type":"integer","exclusiveMinimum":1,"exclusiveMaximum":6,"multipleOf":2}),
            "4",
            Some(json!(4)),
        ),
        (json!({"type":"integer","exclusiveMinimum":1}), "1", None),
        (json!({"type":"number","exclusiveMaximum":0}), "0", None),
        (
            json!({"type":"number","multipleOf":2}),
            "4.0",
            Some(json!(4.0)),
        ),
        (
            json!({"type":"number","multipleOf":1}),
            "0.30000000000000004",
            None,
        ),
        (json!({"type":"integer","multipleOf":2}), "3", None),
    ];
    let mut exchange = vec![(false, prompt())];
    for (index, (property, _, expected)) in cases.iter().enumerate() {
        let id = 70 + u64::try_from(index).unwrap();
        exchange.push((true, form(&schema(&json!({"value":property})), id)));
        let result = match expected {
            Some(value) => json!({"action":"accept","content":{"value":value}}),
            None => json!({"action":"decline"}),
        };
        exchange.push((false, expected_answer(id, &result)));
    }
    exchange.push((true, prompt_end(3)));
    let file = fixture(true, &exchange);
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    for (_, text, _) in cases {
        let request = approval(&mut stream).await;
        session
            .respond(
                request.id,
                Decision::Answers {
                    answers: vec![given("value", &[], Some(text))],
                },
            )
            .await
            .unwrap();
    }
    assert_eq!(
        *outcome(&until_turn_end(&mut stream).await),
        TurnOutcome::Completed
    );
    assert!(!agy_log(&log).contains("replay-mismatch"));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_2_cancels_pending_form_when_event_stream_drops() {
    let requested = schema(&json!({"text":{"type":"string"}}));
    let file = fixture(
        true,
        &[
            (false, prompt()),
            (true, form(&requested, 70)),
            (false, expected_answer(70, &json!({"action":"cancel"}))),
            (
                false,
                json!({"method":"session/cancel","params":{"sessionId":"mock-form"}}),
            ),
        ],
    );
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, stream, _) = start_form(&driver).await;
    drop(stream);
    wait_for_cancels(&log, 1).await;
    drop(session);
    driver.shutdown().await;
}

fn recorded_agent(file: &std::path::Path, log: &tempfile::NamedTempFile) -> AcpAgentConfig {
    let mut agent = AcpAgentConfig::antigravity(
        MOCK,
        std::path::Path::new("synthetic-fleet-home"),
        "synthetic-agy-home",
        None,
        false,
    )
    .with_test_request_window(16, 64 * 1024)
    .env("MOCK_REPLAY", file.display().to_string())
    .env("MOCK_LOG", log.path().display().to_string());
    // The recorded forms carry no model request: the form mechanics run
    // without the model guard (which needs a confirmed model per prompt).
    agent.require_model = false;
    agent
}

async fn wait_for_invalid_params(log: &tempfile::NamedTempFile, count: usize) {
    tokio::time::timeout(WAIT, async {
        loop {
            let text = agy_log(log);
            assert!(!text.contains("replay-mismatch"), "{text}");
            if text.matches("client-error -32602").count() == count {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("invalid forms must get errors while the session actor is blocked");
}

async fn start_form(driver: &AcpDriver) -> (Session, EventStream, ApprovalRequest) {
    let (session, mut stream) = open(driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    let request = approval(&mut stream).await;
    questions(&request);
    (session, stream, request)
}

async fn wait_for_cancels(log: &tempfile::NamedTempFile, count: usize) {
    tokio::time::timeout(WAIT, async {
        loop {
            let text = agy_log(log);
            assert!(!text.contains("replay-mismatch"), "{text}");
            if text
                .matches(r#"client-response {"action":"cancel"}"#)
                .count()
                >= count
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("expected {count} cancellations, got {}", agy_log(log)));
}

async fn check_answer(
    session: &dyn HarnessSession,
    stream: &mut EventStream,
    request: ApprovalRequest,
    decision: Decision,
) {
    session.respond(request.id, decision).await.unwrap();
    let events = until_turn_end(stream).await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    assert!(events.iter().any(|event| matches!(event, EventKind::ApprovalResolved { request: id, .. } if *id == request.id)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_full_access_waits_for_an_answer_to_a_recorded_form() {
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(
        std::path::Path::new(AGY_QUESTION),
        &log,
    )]);
    let (session, mut stream) = open_spec(&driver, agy_spec(PermissionMode::FullAccess))
        .await
        .unwrap();
    session
        .start_turn(TurnId::new(), TurnInput::text(PROMPT))
        .await
        .unwrap();
    let request = approval(&mut stream).await;
    let [question] = questions(&request) else {
        panic!("expected one question")
    };
    assert_eq!(question.id, "q1");
    assert_eq!(question.prompt, "The agent has a question.\n\nWhich color?");
    assert!(request.item.is_some());
    assert!(question.takes_text());
    assert_eq!(
        question
            .options()
            .iter()
            .map(|option| option.label.as_str())
            .collect::<Vec<_>>(),
        ["Red", "Blue"]
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), until_turn_end(&mut stream))
            .await
            .is_err(),
        "the turn must wait for the person's answer"
    );
    assert!(!agy_log(&log).contains("client-response"));
    let id = request.id;
    session
        .respond(
            id,
            Decision::Answers {
                answers: vec![given("q1", &["Red"], None)],
            },
        )
        .await
        .unwrap();
    let events = until_turn_end(&mut stream).await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    assert!(agy_log(&log).contains(r#""content":{"q1":"1"}"#));
    assert!(events.iter().any(|event| matches!(event,
        EventKind::ApprovalResolved { request, decision: Decision::Answers { answers } }
        if *request == id && *answers == [given("q1", &[fleet_core::question::HIDDEN], None)]
    )));
    assert!(question.secret);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn declines_skipped_and_cancels_dismissed() {
    for (reason, action) in [
        (Unanswered::Skipped, "decline"),
        (Unanswered::Dismissed, "cancel"),
    ] {
        let file = fixture(
            true,
            &[
                (false, prompt()),
                (true, form(&schema(&json!({"q1":{"type":"string"}})), 70)),
                (false, expected_answer(70, &json!({"action":action}))),
                (true, prompt_end(3)),
            ],
        );
        let log = tempfile::NamedTempFile::new().unwrap();
        let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
        let (session, mut stream, request) = start_form(&driver).await;
        check_answer(
            session.as_ref(),
            &mut stream,
            request,
            Decision::Answers {
                answers: vec![unanswered("q1", reason)],
            },
        )
        .await;
        driver.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interruption_cancels_forms_even_if_the_agent_never_finishes_the_prompt() {
    let question = schema(&json!({"q1":{"type":"string"}}));
    let file = fixture(
        true,
        &[
            (true, form(&question, 69)),
            (false, expected_answer(69, &json!({"action":"cancel"}))),
            (false, prompt()),
            (true, form(&question, 70)),
            (false, expected_answer(70, &json!({"action":"cancel"}))),
            (
                false,
                json!({"method":"session/cancel","params":{"sessionId":"mock-form"}}),
            ),
            (true, form(&question, 71)),
            (false, json!({"id":71,"error":{"code":-32800}})),
            (false, json!({"id":4,"method":"session/prompt"})),
            (true, prompt_end(4)),
        ],
    );
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver_with(vec![recorded_agent(file.path(), &log)], |config| {
        config.cancel_grace(Duration::from_millis(300))
    });
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    wait_for_cancels(&log, 1).await;
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    let request = approval(&mut stream).await;
    questions(&request);
    session.interrupt().await.unwrap();
    wait_for_cancels(&log, 2).await;
    let events = until_turn_end(&mut stream).await;
    assert_eq!(
        *outcome(&events),
        TurnOutcome::Interrupted,
        "{}",
        agy_log(&log)
    );
    assert!(events.iter().any(|event| matches!(event, EventKind::ApprovalResolved { request: id, decision: Decision::Cancelled } if *id == request.id)));
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, EventKind::ApprovalRequested { .. }))
    );
    session
        .start_turn(TurnId::new(), TurnInput::text("next turn"))
        .await
        .unwrap();
    assert_eq!(
        *outcome(&until_turn_end(&mut stream).await),
        TurnOutcome::Completed
    );
    assert!(agy_log(&log).contains("client-error -32800"));
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn encodes_arrays_unique_labels_and_other_answers() {
    let mut schema = schema(&json!({
        "q1":{"type":"array","items":{"type":"string","enum":["x","y"]}},
        "q2":{"type":"array","items":{"anyOf":[{"const":"a","title":"Same"},{"const":"b","title":"Same"}]}},
        "q2_other":{"type":"string"},
        "q3":{"type":"string","oneOf":[{"const":"c","title":"Choice"}]},
        "q3_other":{"type":"string"},
    }));
    schema["required"] = json!(["q3"]);
    let file = fixture(
        true,
        &[
            (false, prompt()),
            (true, form(&schema, 70)),
            (
                false,
                expected_answer(
                    70,
                    &json!({"action":"accept","content":{"q1":["x","y"],"q2":["b"],"q2_other":"typed","q3":"c"}}),
                ),
            ),
            (true, prompt_end(3)),
        ],
    );
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream, request) = start_form(&driver).await;
    let [first, second, required] = questions(&request) else {
        panic!("expected three questions")
    };
    assert!(first.multi_select() && second.multi_select());
    assert!(second.takes_text());
    assert!(required.required && !required.takes_text());
    assert_ne!(second.options()[0].label, second.options()[1].label);
    let selected = second.options()[1].label.clone();
    check_answer(
        session.as_ref(),
        &mut stream,
        request,
        Decision::Answers {
            answers: vec![
                given("q1", &["x", "y"], None),
                given("q2", &[&selected], Some("typed")),
                given("q3", &["Choice"], None),
            ],
        },
    )
    .await;
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn encodes_native_values_and_omits_skipped_properties() {
    let file = fixture(
        true,
        &[
            (false, prompt()),
            (
                true,
                form(
                    &schema(&json!({
                        "flag":{"type":"boolean"}, "count":{"type":"integer"}, "size":{"type":"number"},
                        "text":{"type":"string"}, "skip":{"type":"string"},
                    })),
                    70,
                ),
            ),
            (
                false,
                expected_answer(
                    70,
                    &json!({"action":"accept","content":{"flag":false,"count":7,"size":1.25,"text":"yes"}}),
                ),
            ),
            (true, prompt_end(3)),
        ],
    );
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream, request) = start_form(&driver).await;
    assert!(
        questions(&request)
            .iter()
            .all(|question| !question.required)
    );
    assert!(matches!(
        questions(&request)[0].input,
        QuestionInput::Number
    ));
    let invalid = session
        .respond(
            request.id,
            Decision::Answers {
                answers: vec![given("count", &[], Some("1.25"))],
            },
        )
        .await;
    assert!(matches!(invalid, Err(HarnessError::Protocol(_))));
    check_answer(
        session.as_ref(),
        &mut stream,
        request,
        Decision::Answers {
            answers: vec![
                given("flag", &["No"], None),
                given("count", &[], Some("7")),
                given("size", &[], Some("1.25")),
                given("text", &[], Some("yes")),
                unanswered("skip", Unanswered::Skipped),
            ],
        },
    )
    .await;
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keeps_text_fallback_without_opt_in() {
    let question = format!("{}\nWhich color?\n- [1] Red\n- [2] Blue", "x".repeat(8192));
    let file = fixture(
        false,
        &[
            (false, prompt()),
            (
                true,
                json!({"jsonrpc":"2.0","params":{"sessionId":"mock-form","update":{
                    "sessionUpdate":"agent_message_chunk","content":{"type":"text","text":question}
                }},"method":"session/update"}),
            ),
            (true, prompt_end(3)),
            (
                false,
                json!({"id":4,"method":"session/prompt","params":{"prompt":[{"type":"text","text":"Red"}]}}),
            ),
            (true, prompt_end(4)),
        ],
    );
    let (driver, _sup) = driver(vec![
        mock("mock").env("MOCK_REPLAY", file.path().display().to_string()),
    ]);
    let (session, mut stream) = open(&driver, "mock").await;
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    let events = until_turn_end(&mut stream).await;
    assert_eq!(*outcome(&events), TurnOutcome::Completed);
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, EventKind::ApprovalRequested { .. }))
    );
    assert_eq!(
        assistant_texts(&events).last().map(String::as_str),
        Some(question.as_str())
    );
    session
        .start_turn(TurnId::new(), TurnInput::text("Red"))
        .await
        .unwrap();
    assert_eq!(
        *outcome(&until_turn_end(&mut stream).await),
        TurnOutcome::Completed
    );
    driver.shutdown().await;
}

fn tool_update(kind: &str, id: &str) -> Value {
    json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"mock-form","update":{
        "sessionUpdate":kind,"toolCallId":id,"status":"pending","title":"ask_question"
    }}})
}

async fn ends_without_questions(stream: &mut EventStream) -> Vec<EventKind> {
    let mut events = Vec::new();
    loop {
        let event = next_kind(stream).await;
        assert!(
            !matches!(event, EventKind::ApprovalRequested { .. }),
            "agent received a question approval"
        );
        let ended = matches!(event, EventKind::TurnEnded { .. });
        events.push(event);
        if ended {
            assert_eq!(*outcome(&events), TurnOutcome::Completed);
            return events;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_cancels_form_for_previous_tool_even_after_a_late_update() {
    let mut late = form(&schema(&json!({"name":{"type":"string"}})), 70);
    late["params"]["toolCallId"] = json!("tool-first-turn");
    let file = fixture(
        true,
        &[
            (false, prompt()),
            (true, tool_update("tool_call", "tool-first-turn")),
            (true, prompt_end(3)),
            (false, json!({"id":4,"method":"session/prompt"})),
            (true, tool_update("tool_call_update", "tool-first-turn")),
            (true, late),
            (false, expected_answer(70, &json!({"action":"cancel"}))),
            (true, prompt_end(4)),
        ],
    );
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    for text in ["first turn", "second turn"] {
        session
            .start_turn(TurnId::new(), TurnInput::text(text))
            .await
            .unwrap();
        ends_without_questions(&mut stream).await;
    }
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_shows_required_other_and_declines_if_it_is_missing() {
    let mut requested = schema(&json!({
        "q1":{"type":"string","oneOf":[{"const":"red","title":"Red"}]},
        "q1_other":{"type":"string","title":"Explain"},
    }));
    requested["required"] = json!(["q1_other"]);
    let file = fixture(
        true,
        &[
            (false, prompt()),
            (true, form(&requested, 70)),
            (false, expected_answer(70, &json!({"action":"decline"}))),
            (true, form(&requested, 71)),
            (
                false,
                expected_answer(
                    71,
                    &json!({"action":"accept","content":{"q1_other":"because","q1":"red"}}),
                ),
            ),
            (true, prompt_end(3)),
        ],
    );
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream, request) = start_form(&driver).await;
    let [choice, explanation] = questions(&request) else {
        panic!("expected required explanation as its own question")
    };
    assert!(!choice.takes_text());
    assert!(explanation.required && matches!(explanation.input, QuestionInput::Text { .. }));
    session
        .respond(
            request.id,
            Decision::Answers {
                answers: vec![
                    given("q1", &["Red"], None),
                    given("q1_other", &[], Some("  ")),
                ],
            },
        )
        .await
        .unwrap();
    let request = approval(&mut stream).await;
    check_answer(
        session.as_ref(),
        &mut stream,
        request,
        Decision::Answers {
            answers: vec![
                given("q1", &["Red"], None),
                given("q1_other", &[], Some("because")),
            ],
        },
    )
    .await;
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_declines_array_answers_outside_item_limits() {
    let requested = schema(&json!({"array":{"type":"array","minItems":2,"maxItems":3,
        "items":{"type":"string","enum":["first","second","third","fourth"]}}}));
    let file = fixture(
        true,
        &[
            (false, prompt()),
            (true, form(&requested, 70)),
            (false, expected_answer(70, &json!({"action":"decline"}))),
            (true, form(&requested, 71)),
            (false, expected_answer(71, &json!({"action":"decline"}))),
            (true, form(&requested, 72)),
            (
                false,
                expected_answer(
                    72,
                    &json!({"action":"accept","content":{"array":["first","second"]}}),
                ),
            ),
            (true, prompt_end(3)),
        ],
    );
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream, request) = start_form(&driver).await;
    session
        .respond(
            request.id,
            Decision::Answers {
                answers: vec![given("array", &["first"], None)],
            },
        )
        .await
        .unwrap();
    let request = approval(&mut stream).await;
    session
        .respond(
            request.id,
            Decision::Answers {
                answers: vec![given(
                    "array",
                    &["first", "second", "third", "fourth"],
                    None,
                )],
            },
        )
        .await
        .unwrap();
    let request = approval(&mut stream).await;
    check_answer(
        session.as_ref(),
        &mut stream,
        request,
        Decision::Answers {
            answers: vec![given("array", &["first", "second"], None)],
        },
    )
    .await;
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_cancels_oversized_forms_without_publishing_an_approval() {
    let properties = Value::Object(
        (0..65)
            .map(|index| (format!("field{index}"), json!({"type":"string"})))
            .collect(),
    );
    let too_many = form(&schema(&properties), 70);
    let mut too_long = form(&schema(&json!({"text":{"type":"string"}})), 71);
    too_long["params"]["message"] = json!("x".repeat(4097));
    let long_options: Vec<_> = (0..65)
        .map(|index| json!({"const":index.to_string(),"title":"x".repeat(4096)}))
        .collect();
    let too_large = form(
        &schema(&json!({"choice":{"type":"string","oneOf":long_options}})),
        72,
    );
    let file = fixture(
        true,
        &[
            (false, prompt()),
            (true, too_many),
            (false, expected_answer(70, &json!({"action":"cancel"}))),
            (true, too_long),
            (false, expected_answer(71, &json!({"action":"cancel"}))),
            (true, too_large),
            (false, expected_answer(72, &json!({"action":"cancel"}))),
            (true, prompt_end(3)),
        ],
    );
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    let events = ends_without_questions(&mut stream).await;
    assert_eq!(events.iter().filter(|event| matches!(event, EventKind::Notice { notice } if notice.code == "acp_form_too_large" && notice.severity == Severity::Warning)).count(), 3);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_rejects_url_mode_with_invalid_params() {
    let file = fixture(
        true,
        &[
            (false, prompt()),
            (
                true,
                json!({"jsonrpc":"2.0","id":70,"method":"elicitation/create","params":{
                    "sessionId":"mock-form","mode":"url","message":"Question","elicitationId":"synthetic-elicitation","url":"https://example.invalid/"
                }}),
            ),
            (false, json!({"id":70,"error":{"code":-32602}})),
            (true, prompt_end(3)),
        ],
    );
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream) = open(&driver, fleet_harness_acp::ANTIGRAVITY_ID).await;
    session
        .start_turn(TurnId::new(), TurnInput::text("ask"))
        .await
        .unwrap();
    ends_without_questions(&mut stream).await;
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_preserves_the_form_message() {
    let file = fixture(
        true,
        &[
            (false, prompt()),
            (
                true,
                form(
                    &schema(&json!({"text":{"type":"string","title":"Field"}})),
                    70,
                ),
            ),
            (false, expected_answer(70, &json!({"action":"decline"}))),
            (true, prompt_end(3)),
        ],
    );
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream, request) = start_form(&driver).await;
    assert_eq!(questions(&request)[0].prompt, "Question\n\nField");
    check_answer(
        session.as_ref(),
        &mut stream,
        request,
        Decision::Answers { answers: vec![] },
    )
    .await;
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_keeps_original_labels_when_disambiguating_duplicates() {
    let file = fixture(
        true,
        &[
            (false, prompt()),
            (
                true,
                form(
                    &schema(&json!({"choice":{"type":"string","oneOf":[
                        {"const":"1","title":"Red"},{"const":"2","title":"Red"},{"const":"3","title":"Red (2)"}
                    ]}})),
                    70,
                ),
            ),
            (
                false,
                expected_answer(70, &json!({"action":"accept","content":{"choice":"3"}})),
            ),
            (true, prompt_end(3)),
        ],
    );
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream, request) = start_form(&driver).await;
    assert_eq!(questions(&request)[0].options()[2].label, "Red (2)");
    check_answer(
        session.as_ref(),
        &mut stream,
        request,
        Decision::Answers {
            answers: vec![given("choice", &["Red (2)"], None)],
        },
    )
    .await;
    driver.shutdown().await;
}

/// A question form goes through the session's one commit point with the
/// permission requests, and is never answered automatically: an answer
/// given with an authority epoch is refused and the form stays open; the
/// person's answer then goes out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_form_is_never_answered_automatically() {
    let requested = schema(&json!({"text":{"type":"string"}}));
    let file = fixture(
        true,
        &[
            (false, prompt()),
            (true, form(&requested, 70)),
            (false, expected_answer(70, &json!({"action":"decline"}))),
            (true, prompt_end(3)),
        ],
    );
    let log = tempfile::NamedTempFile::new().unwrap();
    let (driver, _sup) = driver(vec![recorded_agent(file.path(), &log)]);
    let (session, mut stream, request) = start_form(&driver).await;
    let skip = || Decision::Answers { answers: vec![] };
    let epoch = fleet_harness::AuthorityEpoch::now(Arc::new(std::sync::atomic::AtomicU64::new(0)));
    let refused = session
        .respond_with_outcome(request.id, skip(), Some(epoch))
        .await;
    assert!(
        matches!(refused, Err(HarnessError::NeedsPerson(_))),
        "{refused:?}"
    );
    session.respond(request.id, skip()).await.unwrap();
    assert_eq!(
        *outcome(&until_turn_end(&mut stream).await),
        TurnOutcome::Completed
    );
    assert!(!agy_log(&log).contains("replay-mismatch"));
    driver.shutdown().await;
}
