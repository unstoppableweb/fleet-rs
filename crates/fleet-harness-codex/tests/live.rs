//! Live tests against the installed, authenticated `codex` CLI.
//!
//! Opt-in and costly (real tokens): `#[ignore]`d and additionally gated on
//! `FLEET_LIVE_TESTS=1`.
//!
//! ```text
//! FLEET_LIVE_TESTS=1 cargo test -p fleet-harness-codex --features live --test live -- --ignored --test-threads=1
//! ```
//!
//! `FLEET_LIVE_CODEX_MODEL` overrides the model (default: the cheapest one on
//! the author's account, `gpt-6-luna`; set it to an empty string for codex's
//! own default). Nothing here can edit files outside a temp directory:
//! sessions run with `approvalPolicy=never` + read-only sandbox, except the
//! approval test, which runs in a temp dir and declines.

#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    reason = "test helpers outside #[test] functions are not covered by allow-*-in-tests"
)]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use fleet_core::event::{
    ContentBlock, Decision, DecisionEffect, EventKind, Item, ItemBody, ToolStatus, TurnInput,
    TurnOutcome,
};
use fleet_core::model::{HarnessKind, PermissionMode};
use fleet_core::{SessionId, TurnId};
use fleet_harness::sink::{EventStream, HarnessEvent, channel};
use fleet_harness::tools::{InjectedTools, ToolDef, ToolHost, ToolOutput};
use fleet_harness::{CloseMode, HarnessDriver, HarnessSession, SessionSpec};
use fleet_harness_codex::{CodexConfig, CodexDriver, ModePolicies, ModePolicy};
use serde_json::{Value, json};

fn live() -> bool {
    std::env::var("FLEET_LIVE_TESTS").as_deref() == Ok("1")
}

fn model() -> Option<String> {
    match std::env::var("FLEET_LIVE_CODEX_MODEL") {
        Ok(m) if m.is_empty() => None,
        Ok(m) => Some(m),
        Err(_) => Some("gpt-6-luna".to_owned()),
    }
}

/// Never asks, read-only sandbox, no network.
fn locked_down() -> CodexConfig {
    let policy = ModePolicy {
        approval: fleet_harness_codex::protocol::ApprovalPolicy::Never,
        sandbox: fleet_harness_codex::protocol::SandboxMode::ReadOnly,
        network_access: false,
    };
    CodexConfig {
        mode_policies: ModePolicies {
            ask: policy,
            ..ModePolicies::default()
        },
        request_timeout: Duration::from_secs(60),
        ..CodexConfig::default()
    }
}

fn spec(cwd: PathBuf) -> SessionSpec {
    let mut spec = SessionSpec::new(SessionId::new(), HarnessKind::Codex, cwd);
    spec.model = model().map(Into::into);
    spec.permission_mode = PermissionMode::Ask;
    spec
}

fn scratch_dir(tag: &str) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::Builder::new()
        .prefix(&format!("fleet-codex-live-{tag}-"))
        .tempdir()
        .expect("create temp dir");
    // Codex wants canonical paths (macOS /tmp is a symlink).
    let path = dir.path().canonicalize().expect("canonicalize temp dir");
    (dir, path)
}

async fn recv(events: &mut EventStream) -> HarnessEvent {
    tokio::time::timeout(Duration::from_secs(180), events.recv())
        .await
        .expect("timed out waiting for a codex event")
        .expect("event stream ended")
}

/// Waits for the session's terminal event.
async fn wait_exit(events: &mut EventStream) {
    loop {
        if matches!(
            recv(events).await,
            HarnessEvent::Exited { .. } | HarnessEvent::UnconfirmedExit { .. }
        ) {
            return;
        }
    }
}

/// Everything that happened up to and including the turn's end.
async fn run_turn(
    session: &Arc<dyn HarnessSession>,
    events: &mut EventStream,
    text: &str,
) -> Vec<EventKind> {
    let turn = TurnId::new();
    session
        .start_turn(turn, TurnInput::text(text))
        .await
        .expect("start_turn");
    collect_turn(events, Some(turn)).await
}

async fn collect_turn(events: &mut EventStream, turn: Option<TurnId>) -> Vec<EventKind> {
    let mut out = Vec::new();
    loop {
        match recv(events).await {
            HarnessEvent::Event(kind) => {
                let ended = matches!(&kind, EventKind::TurnEnded { turn: t, .. } if turn.is_none_or(|w| w == *t));
                out.push(kind);
                if ended {
                    return out;
                }
            }
            HarnessEvent::LocalTurnEnd {
                turn: ended,
                outcome,
                usage,
            } => {
                out.push(EventKind::TurnEnded {
                    turn: ended,
                    outcome,
                    usage,
                });
                if turn.is_none_or(|expected| ended == expected) {
                    return out;
                }
            }
            HarnessEvent::Exited { error } => {
                panic!("session exited mid-turn: {error:?}\n{out:#?}")
            }
            HarnessEvent::UnconfirmedExit { error } => {
                panic!("session teardown unconfirmed: {error:?}")
            }
            HarnessEvent::ToolApprovalDisplay(_)
            | HarnessEvent::ToolWithApprovalDisplay { .. }
            | HarnessEvent::NativeRef(_)
            | HarnessEvent::Capabilities(_)
            | HarnessEvent::PermissionMode(_)
            | HarnessEvent::Commands(_)
            | HarnessEvent::BackgroundWork { .. }
            | HarnessEvent::AutomaticWithdrawn { .. }
            | HarnessEvent::ModelFault { .. }
            | HarnessEvent::RetryHint { .. }
            | HarnessEvent::CapacityHint { .. }
            | HarnessEvent::SteerEcho { .. }
            | HarnessEvent::HistoryTurnClosed(_)
            | HarnessEvent::InputSettled { .. }
            | HarnessEvent::InputDeliveryUnknown { .. } => {}
        }
    }
}

fn assistant_text(events: &[EventKind]) -> String {
    events
        .iter()
        .filter_map(|e| match e {
            EventKind::ItemUpserted {
                item:
                    Item {
                        body:
                            ItemBody::Message {
                                role: fleet_core::event::Role::Assistant,
                                content,
                            },
                        ..
                    },
            } => Some(
                content
                    .iter()
                    .filter_map(|c| match c {
                        ContentBlock::Text { text } => Some(text.as_str()),
                        _ => None,
                    })
                    .collect::<String>(),
            ),
            _ => None,
        })
        .next_back()
        .unwrap_or_default()
}

fn outcome(events: &[EventKind]) -> &TurnOutcome {
    match events.last() {
        Some(EventKind::TurnEnded { outcome, .. }) => outcome,
        other => panic!("turn did not end: {other:?}"),
    }
}

async fn open(driver: &CodexDriver, spec: SessionSpec) -> (Arc<dyn HarnessSession>, EventStream) {
    let (sink, events) = channel(1024);
    let session = driver.open(spec, sink).await.expect("open");
    (session, events)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: needs authenticated codex; set FLEET_LIVE_TESTS=1"]
async fn live_one_thread_replies_pong() {
    if !live() {
        return;
    }
    let (_dir, cwd) = scratch_dir("pong");
    let driver = CodexDriver::new(locked_down());
    let (session, mut events) = open(&driver, spec(cwd)).await;
    let turn = run_turn(&session, &mut events, "Reply with just the word pong").await;
    assert!(
        matches!(outcome(&turn), TurnOutcome::Completed),
        "{turn:#?}"
    );
    let text = assistant_text(&turn);
    assert!(text.to_lowercase().contains("pong"), "reply was {text:?}");
    assert!(
        turn.iter().any(|e| matches!(e, EventKind::Usage { .. })),
        "no usage reported"
    );
    assert_eq!(
        turn.iter()
            .filter(|e| matches!(e, EventKind::TurnStarted { .. }))
            .count(),
        1
    );
    session.close(CloseMode::Stop).await.expect("close");
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: needs authenticated codex; set FLEET_LIVE_TESTS=1"]
async fn live_reasoning_effort_and_set_model_are_accepted() {
    if !live() {
        return;
    }
    let (_dir, cwd) = scratch_dir("effort");
    let driver = CodexDriver::new(locked_down());
    let mut s = spec(cwd);
    s.reasoning_effort = Some("low".into());
    let (session, mut events) = open(&driver, s).await;
    let first = run_turn(&session, &mut events, "Reply with just the word pong").await;
    assert!(
        matches!(outcome(&first), TurnOutcome::Completed),
        "turn/start rejected `effort`: {first:#?}"
    );
    // Re-selecting the model rides on the next `turn/start` as `model`.
    if let Some(model) = model() {
        session.set_model(model.into()).await.expect("set_model");
    }
    let second = run_turn(&session, &mut events, "Reply with just the word ping").await;
    assert!(
        matches!(outcome(&second), TurnOutcome::Completed),
        "turn/start rejected `model`: {second:#?}"
    );
    session.close(CloseMode::Stop).await.expect("close");
    wait_exit(&mut events).await;
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: needs authenticated codex; set FLEET_LIVE_TESTS=1"]
async fn live_two_threads_share_one_process_concurrently() {
    if !live() {
        return;
    }
    let (_dir_a, cwd_a) = scratch_dir("two-a");
    let (_dir_b, cwd_b) = scratch_dir("two-b");
    let driver = CodexDriver::new(locked_down());
    let (a, mut ea) = open(&driver, spec(cwd_a)).await;
    let (b, mut eb) = open(&driver, spec(cwd_b)).await;
    assert_eq!(
        driver.pool().stats().spawned_total,
        1,
        "both threads must share one app-server"
    );
    assert_eq!(driver.pool().stats().leased, 2);

    let (ta, tb) = tokio::join!(
        run_turn(&a, &mut ea, "Reply with just the word alpha"),
        run_turn(&b, &mut eb, "Reply with just the word bravo"),
    );
    assert!(matches!(outcome(&ta), TurnOutcome::Completed), "{ta:#?}");
    assert!(matches!(outcome(&tb), TurnOutcome::Completed), "{tb:#?}");
    assert!(
        assistant_text(&ta).to_lowercase().contains("alpha"),
        "{:?}",
        assistant_text(&ta)
    );
    assert!(
        assistant_text(&tb).to_lowercase().contains("bravo"),
        "{:?}",
        assistant_text(&tb)
    );
    assert!(
        !assistant_text(&ta).to_lowercase().contains("bravo"),
        "thread A saw B's output"
    );
    assert!(
        !assistant_text(&tb).to_lowercase().contains("alpha"),
        "thread B saw A's output"
    );

    a.close(CloseMode::Stop).await.expect("close a");
    b.close(CloseMode::Stop).await.expect("close b");
    // `close` only enqueues; the slots are free once both streams ended.
    wait_exit(&mut ea).await;
    wait_exit(&mut eb).await;
    assert_eq!(driver.pool().stats().leased, 0);
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: needs authenticated codex; set FLEET_LIVE_TESTS=1"]
async fn live_park_and_resume_keeps_the_conversation() {
    if !live() {
        return;
    }
    let (_dir, cwd) = scratch_dir("resume");
    let driver = CodexDriver::new(locked_down());
    let (session, mut events) = open(&driver, spec(cwd.clone())).await;
    let first = run_turn(
        &session,
        &mut events,
        "Remember this code word: BANANA. Reply with just: ok",
    )
    .await;
    assert!(
        matches!(outcome(&first), TurnOutcome::Completed),
        "{first:#?}"
    );
    let native = session.close(CloseMode::Park).await.expect("park");
    assert!(native.id.is_some());
    // `close` only enqueues: the thread is free once the stream ends.
    wait_exit(&mut events).await;

    let mut resumed = spec(cwd);
    resumed.resume = Some(native);
    let (session, mut events) = open(&driver, resumed).await;
    let second = run_turn(
        &session,
        &mut events,
        "What was the code word? Reply with just the word.",
    )
    .await;
    assert!(
        matches!(outcome(&second), TurnOutcome::Completed),
        "{second:#?}"
    );
    assert!(
        assistant_text(&second).to_uppercase().contains("BANANA"),
        "{:?}",
        assistant_text(&second)
    );
    session.close(CloseMode::Stop).await.expect("close");
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: needs authenticated codex; set FLEET_LIVE_TESTS=1"]
async fn live_approval_is_requested_and_decline_prevents_the_write() {
    if !live() {
        return;
    }
    let (_dir, cwd) = scratch_dir("approval");
    // Default policy for Ask: `untrusted` + read-only, so a write must ask.
    let driver = CodexDriver::new(CodexConfig::default());
    let mut s = spec(cwd.clone());
    s.permission_mode = PermissionMode::Ask;
    let (session, mut events) = open(&driver, s).await;
    let turn = TurnId::new();
    session
        .start_turn(
            turn,
            TurnInput::text(
                "Use a shell command to create a file named probe.txt containing the text hi. \
                 If the command is refused, do not retry; just say refused.",
            ),
        )
        .await
        .expect("start_turn");

    let mut seen = Vec::new();
    let mut asked = false;
    loop {
        let HarnessEvent::Event(kind) = recv(&mut events).await else {
            continue;
        };
        let ended = matches!(kind, EventKind::TurnEnded { .. });
        if let EventKind::ApprovalRequested { request } = &kind {
            asked = true;
            session
                .respond(
                    request.id,
                    Decision::Selected {
                        option: "deny".into(),
                        effect: DecisionEffect::DenyOnce,
                        message: None,
                    },
                )
                .await
                .expect("respond");
        }
        seen.push(kind);
        if ended {
            break;
        }
    }
    assert!(asked, "no approval was requested: {seen:#?}");
    assert!(
        !cwd.join("probe.txt").exists(),
        "the declined command still ran"
    );
    assert!(
        seen.iter()
            .any(|e| matches!(e, EventKind::ApprovalResolved { .. }))
    );
    assert!(
        seen.iter().any(|e| matches!(e, EventKind::ItemUpserted {
            item: Item { body: ItemBody::ToolCall(c), .. } } if c.status == ToolStatus::Denied)),
        "the tool call should end Denied: {seen:#?}"
    );
    session.close(CloseMode::Stop).await.expect("close");
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: needs authenticated codex; set FLEET_LIVE_TESTS=1"]
async fn live_interrupt_ends_the_turn_once() {
    if !live() {
        return;
    }
    let (_dir, cwd) = scratch_dir("interrupt");
    let driver = CodexDriver::new(locked_down());
    let (session, mut events) = open(&driver, spec(cwd)).await;
    let turn = TurnId::new();
    session
        .start_turn(
            turn,
            TurnInput::text("Count from 1 to 500, one number per line, and do not stop early."),
        )
        .await
        .expect("start_turn");
    // Wait until the model is producing output, then interrupt.
    let mut seen = Vec::new();
    loop {
        let HarnessEvent::Event(kind) = recv(&mut events).await else {
            continue;
        };
        let streaming = matches!(&kind, EventKind::ItemDelta { .. })
            || matches!(
                &kind,
                EventKind::ItemUpserted {
                    item: Item {
                        body: ItemBody::Message { .. },
                        ..
                    }
                }
            );
        seen.push(kind);
        if streaming {
            break;
        }
    }
    session.interrupt().await.expect("interrupt");
    let rest = collect_turn(&mut events, Some(turn)).await;
    seen.extend(rest);
    let ends = seen
        .iter()
        .filter(|e| matches!(e, EventKind::TurnEnded { .. }))
        .count();
    assert_eq!(ends, 1, "{seen:#?}");
    assert!(
        matches!(
            outcome(&seen),
            TurnOutcome::Interrupted | TurnOutcome::Completed
        ),
        "{:?}",
        outcome(&seen)
    );
    // The session is reusable after an interrupt.
    let again = run_turn(&session, &mut events, "Reply with just the word pong").await;
    assert!(
        matches!(outcome(&again), TurnOutcome::Completed),
        "{again:#?}"
    );
    session.close(CloseMode::Stop).await.expect("close");
    driver.shutdown().await;
}

struct Ping;

#[async_trait]
impl ToolHost for Ping {
    fn tools(&self) -> Vec<ToolDef> {
        vec![ToolDef {
            name: "fleet_ping".into(),
            description: "Returns a secret token. Call it when asked for the token.".to_owned(),
            input_schema: json!({"type": "object", "properties": {}, "additionalProperties": false}),
        }]
    }
    async fn call(
        &self,
        _ctx: fleet_harness::ToolCallCtx,
        _name: &str,
        _args: Value,
    ) -> ToolOutput {
        ToolOutput::ok("TOKEN-7731")
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: needs authenticated codex; set FLEET_LIVE_TESTS=1"]
async fn live_dynamic_tool_is_served_in_band() {
    if !live() {
        return;
    }
    let (_dir, cwd) = scratch_dir("dynamic");
    let driver = CodexDriver::new(locked_down());
    let mut s = spec(cwd);
    s.tools = Some(InjectedTools {
        host: Arc::new(Ping),
        http: None,
    });
    let (session, mut events) = open(&driver, s).await;
    let turn = run_turn(
        &session,
        &mut events,
        "Call the fleet_ping tool, then reply with the token it returned and nothing else.",
    )
    .await;
    assert!(
        matches!(outcome(&turn), TurnOutcome::Completed),
        "{turn:#?}"
    );
    assert!(
        turn.iter().any(|e| matches!(e, EventKind::ItemUpserted {
            item: Item { body: ItemBody::ToolCall(c), .. } }
            if c.name == "fleet_ping" && c.kind == fleet_core::event::ToolKind::Fleet
                && c.status == ToolStatus::Completed)),
        "{turn:#?}"
    );
    assert!(
        assistant_text(&turn).contains("TOKEN-7731"),
        "{:?}",
        assistant_text(&turn)
    );
    session.close(CloseMode::Stop).await.expect("close");
    driver.shutdown().await;
}

/// A fake model endpoint: records the head of every request and answers 500.
/// Costs no tokens; proves where Codex sends a thread's traffic.
async fn mock_endpoint() -> (String, tokio::sync::mpsc::UnboundedReceiver<String>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}/v1", listener.local_addr().expect("addr"));
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let tx = tx.clone();
            tokio::spawn(async move {
                let mut head = Vec::new();
                let mut buf = [0_u8; 4096];
                while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                    match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => head.extend_from_slice(&buf[..n]),
                    }
                }
                let _ = tx.send(String::from_utf8_lossy(&head).into_owned());
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 500 Internal Server Error\r\ncontent-length: 2\r\n\
                          connection: close\r\n\r\n{}",
                    )
                    .await;
            });
        }
    });
    (base, rx)
}

async fn first_request(rx: &mut tokio::sync::mpsc::UnboundedReceiver<String>) -> String {
    tokio::time::timeout(Duration::from_secs(60), rx.recv())
        .await
        .expect("no request reached the mock endpoint")
        .expect("mock endpoint closed")
}

fn header<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.lines().skip(1).find_map(|line| {
        let (k, v) = line.split_once(':')?;
        k.trim().eq_ignore_ascii_case(name).then(|| v.trim())
    })
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: needs the codex binary; set FLEET_LIVE_TESTS=1"]
async fn live_endpoint_routing_is_thread_scoped_on_a_shared_process() {
    use fleet_core::endpoint::{EndpointApi, EndpointCompat};
    use fleet_harness::endpoint::{ResolvedAuth, ResolvedEndpoint, Secret};
    if !live() {
        return;
    }
    let (base_a, mut hits_a) = mock_endpoint().await;
    let (base_b, mut hits_b) = mock_endpoint().await;
    let endpoint = |base: String, token: &str| ResolvedEndpoint {
        name: "mock".into(),
        api: EndpointApi::OpenAiResponses,
        base_url: base,
        auth: ResolvedAuth::Bearer(Secret::new(token)),
        headers: std::collections::BTreeMap::new(),
        compat: EndpointCompat::default(),
        model_override: None,
    };
    let (_dir_a, cwd_a) = scratch_dir("route-a");
    let (_dir_b, cwd_b) = scratch_dir("route-b");
    let driver = CodexDriver::new(locked_down());
    let mut sa = spec(cwd_a);
    sa.endpoint = Some(endpoint(base_a, "tok-a"));
    let mut sb = spec(cwd_b);
    sb.endpoint = Some(endpoint(base_b, "tok-b"));
    let (id_a, id_b) = (
        fleet_harness::endpoint::opaque_session_id(sa.session),
        fleet_harness::endpoint::opaque_session_id(sb.session),
    );
    let (a, mut ea) = open(&driver, sa).await;
    let (b, mut eb) = open(&driver, sb).await;
    assert_eq!(
        driver.pool().stats().spawned_total,
        1,
        "different endpoints must share one app-server process"
    );
    a.start_turn(TurnId::new(), TurnInput::text("hi"))
        .await
        .expect("start a");
    b.start_turn(TurnId::new(), TurnInput::text("hi"))
        .await
        .expect("start b");

    let (head_a, head_b) = (
        first_request(&mut hits_a).await,
        first_request(&mut hits_b).await,
    );
    for (head, token, id) in [(&head_a, "tok-a", &id_a), (&head_b, "tok-b", &id_b)] {
        assert!(head.starts_with("POST /v1/responses"), "{head}");
        assert_eq!(
            header(head, "authorization"),
            Some(format!("Bearer {token}").as_str()),
            "{head}"
        );
        assert_eq!(header(head, "x-session-id"), Some(id.as_str()), "{head}");
    }

    a.interrupt().await.expect("interrupt a");
    b.interrupt().await.expect("interrupt b");
    let _ = collect_turn(&mut ea, None).await;
    let _ = collect_turn(&mut eb, None).await;
    a.close(CloseMode::Stop).await.expect("close a");
    b.close(CloseMode::Stop).await.expect("close b");
    driver.shutdown().await;
}

// ---- plugin roots and the capability transition --------------------------------

const CODEWORD: &str = "PELICAN-4821";
/// Asked with and without the plugin: "1" vs "0" tells the two apart.
const COUNT_SKILLS: &str = "List the skills available to you right now by calling your skill \
    listing tool (do not rely on earlier results). Reply with only the number of skills \
    whose name starts with `fleet-live-probe:`.";
const SKILL: &str = "fleet-codeword-probe";

/// A Codex-layout plugin root whose skill carries a codeword the model can
/// only know from the skill listing.
fn write_codeword_plugin(root: &std::path::Path) {
    std::fs::create_dir_all(root.join(".codex-plugin")).expect("manifest dir");
    std::fs::create_dir_all(root.join("skills").join(SKILL)).expect("skill dir");
    std::fs::write(
        root.join(".codex-plugin/plugin.json"),
        r#"{"name":"fleet-live-probe","version":"1.0.0","description":"live probe","skills":"./skills/"}"#,
    )
    .expect("manifest");
    std::fs::write(
        root.join("skills").join(SKILL).join("SKILL.md"),
        format!(
            "---\nname: {SKILL}\ndescription: Use when the user asks for the fleet codeword. \
             The fleet codeword is {CODEWORD}.\n---\nThe fleet codeword is {CODEWORD}. \
             Reply with exactly that word.\n"
        ),
    )
    .expect("skill");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: needs authenticated codex; set FLEET_LIVE_TESTS=1"]
async fn live_plugin_roots_load_and_a_transition_removes_them_but_keeps_the_conversation() {
    if !live() {
        return;
    }
    let (_dir, cwd) = scratch_dir("plugins");
    let driver = CodexDriver::new(locked_down());
    // Named like a content-addressed root: its directory name is the root id.
    let root = cwd
        .join("roots")
        .join(format!("probe{}", std::process::id()));
    write_codeword_plugin(&root);

    // 1. A thread started with the root can use its skill.
    let mut with_skill = spec(cwd.clone());
    with_skill.plugin_roots = vec![root.clone()];
    with_skill.plugin_fingerprint = Some("fp-with-skill".to_owned());
    let (session, mut events) = open(&driver, with_skill).await;
    let first = run_turn(
        &session,
        &mut events,
        "What is the fleet codeword? Reply with only the codeword.",
    )
    .await;
    assert!(
        matches!(outcome(&first), TurnOutcome::Completed),
        "{first:#?}"
    );
    assert!(
        assistant_text(&first).contains(CODEWORD),
        "the skill's codeword was not available: {:?}",
        assistant_text(&first)
    );
    // Positive control for the question asked again after the transition.
    let listed = run_turn(&session, &mut events, COUNT_SKILLS).await;
    assert!(
        matches!(outcome(&listed), TurnOutcome::Completed),
        "{listed:#?}"
    );
    assert_eq!(
        assistant_text(&listed).trim().trim_matches('`'),
        "1",
        "the plugin's skill should be listed while its root is selected"
    );
    let before = session.native_ref();
    assert_eq!(before.extra, json!({"plugins": "fp-with-skill"}));
    let old_thread = before.id.clone().expect("thread id");
    session.close(CloseMode::Park).await.expect("park");
    wait_exit(&mut events).await;

    // 2. Resume with another selection (no plugins): the daemon-side marker
    //    differs, so the conversation moves to a new thread without the roots.
    let mut without = spec(cwd.clone());
    without.resume = Some(before.clone());
    without.plugin_fingerprint = None;
    let (session, mut events) = open(&driver, without).await;
    let after = session.native_ref();
    assert_ne!(after.id, before.id, "a rebuilt thread has a new id");
    assert_eq!(after.extra, serde_json::Value::Null);
    // The announcement came with the open.
    let mut saw_notice = false;
    while let Ok(Some(event)) =
        tokio::time::timeout(Duration::from_millis(200), events.recv()).await
    {
        saw_notice |= matches!(
            &event,
            HarnessEvent::Event(EventKind::Notice { notice }) if notice.code == "plugins_transition"
        );
    }
    assert!(saw_notice, "no plugins_transition notice");

    // 3. History survived; the skill is gone.
    let second = run_turn(
        &session,
        &mut events,
        "Earlier I asked you for the fleet codeword. Which codeword did you answer with? \
         Reply with only that word.",
    )
    .await;
    assert!(
        matches!(outcome(&second), TurnOutcome::Completed),
        "{second:#?}"
    );
    assert!(
        assistant_text(&second).contains(CODEWORD),
        "the earlier answer was not carried over: {:?}",
        assistant_text(&second)
    );
    // The history above mentions the skill (the model listed it in turn 1),
    // so ask for a fresh listing: it must no longer contain the plugin's skill.
    let third = run_turn(&session, &mut events, COUNT_SKILLS).await;
    assert!(
        matches!(outcome(&third), TurnOutcome::Completed),
        "{third:#?}"
    );
    let count = assistant_text(&third);
    assert_eq!(
        count.trim().trim_matches('`'),
        "0",
        "the removed plugin's skill is still listed"
    );
    session.close(CloseMode::Stop).await.expect("close");
    wait_exit(&mut events).await;

    // 4. The old thread was left alone and is still resumable (and a plain
    //    resume keeps its roots); stopping it archives it so the test leaves
    //    nothing behind.
    let mut again = spec(cwd);
    again.resume = Some(before);
    again.plugin_roots = vec![root];
    again.plugin_fingerprint = Some("fp-with-skill".to_owned());
    let (session, mut events) = open(&driver, again).await;
    assert_eq!(
        session.native_ref().id.as_deref(),
        Some(old_thread.as_str())
    );
    session.close(CloseMode::Stop).await.expect("close old");
    wait_exit(&mut events).await;
    driver.shutdown().await;
}

// ---- skills as `$` commands ------------------------------------------------------

/// Waits for the session's command report.
async fn wait_report(events: &mut EventStream) -> fleet_core::commands::CommandReport {
    loop {
        match recv(events).await {
            HarnessEvent::Commands(report) => return report,
            HarnessEvent::Exited { error } => {
                panic!("exited before reporting commands: {error:?}")
            }
            _ => {}
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: needs the codex binary; set FLEET_LIVE_TESTS=1"]
async fn live_a_thread_reports_its_skills_as_dollar_commands() {
    use fleet_core::commands::{CommandKind, CommandSyntax};
    if !live() {
        return;
    }
    let (_dir, cwd) = scratch_dir("skills");
    let driver = CodexDriver::new(locked_down());
    let (session, mut events) = open(&driver, spec(cwd)).await;
    let report = wait_report(&mut events).await;
    assert_eq!(report.syntax, CommandSyntax::Dollar);
    assert!(
        report
            .commands
            .iter()
            .all(|c| c.kind == CommandKind::Skill && !c.name.contains(char::is_whitespace)),
        "every entry is a typeable skill"
    );
    // Counts only: the names and descriptions are the user's.
    eprintln!(
        "live skills/list: {} skills reported, {} with a `:` namespace, truncated={}",
        report.commands.len(),
        report
            .commands
            .iter()
            .filter(|c| c.name.contains(':'))
            .count(),
        report.truncated
    );
    session.close(CloseMode::Stop).await.expect("close");
    wait_exit(&mut events).await;
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: needs authenticated codex; set FLEET_LIVE_TESTS=1"]
async fn live_plugin_skills_are_named_plugin_colon_skill_and_a_dollar_mention_is_accepted() {
    if !live() {
        return;
    }
    let (_dir, cwd) = scratch_dir("skills-plugin");
    let driver = CodexDriver::new(locked_down());
    let root = cwd
        .join("roots")
        .join(format!("skills{}", std::process::id()));
    write_codeword_plugin(&root);

    let mut with_skill = spec(cwd);
    with_skill.plugin_roots = vec![root];
    with_skill.plugin_fingerprint = Some("fp-skills".to_owned());
    let (session, mut events) = open(&driver, with_skill).await;
    let report = wait_report(&mut events).await;
    // `skills/list` is asked about the directory with the server's own
    // configuration, not the thread's: a selected plugin root is not in it
    // (verified against codex 0.164.0), so the daemon adds the selection's
    // skills itself, as `plugin:member`. This records what Codex says.
    let listed: Vec<&str> = report
        .commands
        .iter()
        .map(|c| c.name.as_str())
        .filter(|n| n.contains(SKILL))
        .collect();
    eprintln!(
        "live: `{SKILL}` in skills/list ({} skills): {listed:?}",
        report.commands.len()
    );
    // The model's own listing names the skill `plugin:skill`.
    let name = format!("fleet-live-probe:{SKILL}");

    // A `$name` mention in a turn is accepted (no error) and the turn runs.
    let turn = run_turn(
        &session,
        &mut events,
        &format!("${name} Reply with only the fleet codeword."),
    )
    .await;
    eprintln!("live `${name}` mention: outcome {:?}", outcome(&turn));
    eprintln!("live `${name}` mention: reply {:?}", assistant_text(&turn));
    assert!(
        matches!(outcome(&turn), TurnOutcome::Completed),
        "{turn:#?}"
    );
    assert!(
        !turn.iter().any(|e| matches!(
            e,
            EventKind::Notice { notice } if notice.severity == fleet_core::event::Severity::Error
        )),
        "{turn:#?}"
    );
    session.close(CloseMode::Stop).await.expect("close");
    wait_exit(&mut events).await;
    driver.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: needs authenticated codex; set FLEET_LIVE_TESTS=1"]
async fn live_skills_list_versus_what_a_plain_thread_can_use() {
    if !live() {
        return;
    }
    let (_dir, cwd) = scratch_dir("skills-plain");
    let driver = CodexDriver::new(locked_down());
    let (session, mut events) = open(&driver, spec(cwd)).await;
    let report = wait_report(&mut events).await;
    let listed = report
        .commands
        .iter()
        .filter(|c| c.name.contains(':'))
        .count();
    let turn = run_turn(
        &session,
        &mut events,
        "List the skills available to you right now by calling your skill listing tool \
         (do not rely on earlier results). Reply with only the number of skills whose name \
         contains a colon.",
    )
    .await;
    assert!(
        matches!(outcome(&turn), TurnOutcome::Completed),
        "{turn:#?}"
    );
    eprintln!(
        "live: skills/list has {listed} namespaced skills; the thread's own listing says {:?}",
        assistant_text(&turn).trim()
    );
    session.close(CloseMode::Stop).await.expect("close");
    wait_exit(&mut events).await;
    driver.shutdown().await;
}

/// `requestUserInput` through fleet's adapter (Codex asks in plan
/// collaboration mode only): every question arrives structured, the answers
/// go back in the response shape, and the model reads them.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: needs authenticated codex; set FLEET_LIVE_TESTS=1"]
async fn live_request_user_input_answers_reach_the_model() {
    use fleet_core::question::{Answer, Reply};
    if !live() {
        return;
    }
    let (_dir, cwd) = scratch_dir("questions");
    let driver = CodexDriver::new(locked_down());
    let mut spec = spec(cwd);
    spec.permission_mode = PermissionMode::Plan;
    let (session, mut events) = open(&driver, spec).await;
    let turn = TurnId::new();
    session
        .start_turn(
            turn,
            TurnInput::text(
                "Before anything else, ask me with your request_user_input tool: \
                 (1) id 'planet', header 'Planet', 'Which planet is closest to the Sun?' \
                 with options Venus and Mercury; (2) id 'name', header 'Name', \
                 'What should I call you?'. After the answers arrive, repeat them back \
                 verbatim, one per line, and stop.",
            ),
        )
        .await
        .expect("start_turn");
    let mut out = Vec::new();
    let mut asked = 0;
    loop {
        let HarnessEvent::Event(kind) = recv(&mut events).await else {
            continue;
        };
        if let EventKind::ApprovalRequested { request } = &kind {
            let (_, questions) = request
                .subject
                .questions()
                .expect("requestUserInput arrives as questions");
            asked += 1;
            let answers = questions
                .iter()
                .map(|q| Answer {
                    question: q.id.clone(),
                    reply: match q.option_label("Mercury") {
                        Some(label) => Reply::chosen(vec![label.to_owned()]),
                        None => Reply::text("Alex"),
                    },
                })
                .collect();
            session
                .respond(request.id, Decision::Answers { answers })
                .await
                .expect("respond");
        }
        let ended = matches!(&kind, EventKind::TurnEnded { turn: t, .. } if *t == turn);
        out.push(kind);
        if ended {
            break;
        }
    }
    assert!(asked >= 1, "codex asked nothing: {out:#?}");
    let text = assistant_text(&out);
    eprintln!("assistant: {text}");
    assert!(
        text.contains("Mercury"),
        "the model read the answer: {text:?}"
    );
    // The transcript keeps the exchange.
    let record = out.iter().rev().find_map(|e| match e {
        EventKind::ItemUpserted { item } => match &item.body {
            ItemBody::ToolCall(c) if c.name == "request_user_input" => Some(c.clone()),
            _ => None,
        },
        _ => None,
    });
    let record = record.expect("recorded in the transcript");
    assert_eq!(record.status, ToolStatus::Completed);
    eprintln!("record: {}", record.output.unwrap_or_default());
    session.close(CloseMode::Stop).await.expect("close");
    driver.shutdown().await;
}

/// Whether copying the auth file is allowed.
///
/// The copy is a risk to the person's own login: Codex may refresh the token
/// inside the throwaway home, and a refresh token that rotates there leaves
/// `~/.codex/auth.json` holding a spent one (the next `codex` run there must
/// sign in again). So it is taken only with `FLEET_LIVE_CODEX_AUTH_COPY=1`,
/// which says the person accepts that.
fn auth_copy_allowed() -> bool {
    std::env::var("FLEET_LIVE_CODEX_AUTH_COPY").as_deref() == Ok("1")
}

/// A throwaway `CODEX_HOME` holding only a copy of the auth file, so a live
/// run never writes to the person's own home. Removed (with the copy) when
/// dropped, also when the test fails.
struct IsolatedHome {
    _dir: tempfile::TempDir,
    path: PathBuf,
}

fn isolated_home(tag: &str) -> IsolatedHome {
    assert!(
        auth_copy_allowed(),
        "copying the auth file needs FLEET_LIVE_CODEX_AUTH_COPY=1"
    );
    let source = std::env::var_os("CODEX_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".codex")))
        .expect("locate the codex home")
        .join("auth.json");
    let (dir, path) = scratch_dir(&format!("home-{tag}"));
    std::fs::copy(&source, path.join("auth.json")).expect("copy the auth file");
    IsolatedHome { _dir: dir, path }
}

/// Plan mode as Canopy runs it, against the real app-server: the plan-mode
/// turn (Canopy's instructions, rebranded) ends with a proposed plan offered
/// for approval, and the next turn outside plan mode (default instructions)
/// completes. Runs in a throwaway `CODEX_HOME` holding only a copy of the
/// auth file, so it also needs `FLEET_LIVE_CODEX_AUTH_COPY=1` (see
/// [`auth_copy_allowed`]: a token refreshed in the copy can leave the
/// person's own `~/.codex` login stale):
///
/// ```text
/// FLEET_LIVE_TESTS=1 FLEET_LIVE_CODEX_AUTH_COPY=1 cargo test -p fleet-harness-codex --features live \
///   --test live live_plan_mode -- --ignored
/// ```
#[tokio::test(flavor = "multi_thread")]
#[ignore = "live: needs authenticated codex; set FLEET_LIVE_TESTS=1"]
async fn live_plan_mode_proposes_a_plan_and_leaving_it_completes_a_turn() {
    if !live() {
        return;
    }
    assert!(
        auth_copy_allowed(),
        "this test copies ~/.codex/auth.json into a throwaway CODEX_HOME, where Codex may \
         rotate the refresh token and leave your own login stale; set \
         FLEET_LIVE_CODEX_AUTH_COPY=1 to accept that"
    );
    let home = isolated_home("plan");
    let mut cfg = locked_down();
    cfg.extra_env.push((
        "CODEX_HOME".into(),
        Some(home.path.to_string_lossy().into_owned()),
    ));
    let (_dir, cwd) = scratch_dir("plan");
    let driver = CodexDriver::new(cfg);
    let mut spec = spec(cwd);
    spec.permission_mode = PermissionMode::Plan;
    let (session, mut events) = open(&driver, spec).await;
    let turn = run_turn(
        &session,
        &mut events,
        "Propose a short plan (three steps) to add a README.md describing this empty \
         directory. Do not ask me anything; present the plan now.",
    )
    .await;
    for e in &turn {
        if !matches!(e, EventKind::ItemDelta { .. }) {
            eprintln!("EVENT {}", serde_json::to_string(e).unwrap());
        }
    }
    assert!(
        matches!(outcome(&turn), TurnOutcome::Completed),
        "{turn:#?}"
    );
    let plan = turn.iter().find_map(|e| match e {
        EventKind::ApprovalRequested { request } => request.subject.plan().map(str::to_owned),
        _ => None,
    });
    let plan = plan.expect("the plan-mode turn offers its proposed plan");
    assert!(!plan.contains("<proposed_plan>"), "{plan}");
    session
        .set_permission_mode(PermissionMode::Ask)
        .await
        .expect("leave plan mode");
    let next = run_turn(&session, &mut events, "Reply with just the word pong").await;
    assert!(
        matches!(outcome(&next), TurnOutcome::Completed),
        "{next:#?}"
    );
    session.close(CloseMode::Stop).await.expect("close");
    driver.shutdown().await;
    drop(home);
}
