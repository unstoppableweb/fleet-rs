//! Live tests against the real `claude` CLI. They cost a few cents of tokens.
//!
//! Opt in with `FLEET_LIVE_TESTS=1 cargo test -p fleet-harness-claude --features live --test
//! live -- --ignored --nocapture`. No prompt here edits files: the tool test
//! disables Claude's built-in tools entirely.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test code asserts by panicking"
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use fleet_core::event::{
    ContentBlock, Decision, DecisionEffect, EventKind, ItemBody, Role, ToolStatus, TurnInput,
    TurnOutcome,
};
use fleet_core::model::{HarnessKind, PermissionMode};
use fleet_core::{SessionId, TurnId};
use fleet_harness::sink::{EventStream, channel};
use fleet_harness::{
    CloseMode, HarnessDriver, HarnessEvent, HarnessSession, InjectedTools, SessionSpec, ToolDef,
    ToolHost, ToolOutput,
};
use fleet_harness_claude::{ClaudeConfig, ClaudeDriver};
use fleet_proc::Supervisor;
use serde_json::{Value, json};

const TURN_TIMEOUT: Duration = Duration::from_secs(180);

fn live_enabled() -> bool {
    let on = std::env::var("FLEET_LIVE_TESTS").is_ok_and(|v| v == "1");
    if !on {
        eprintln!("FLEET_LIVE_TESTS=1 not set; skipping");
    }
    on
}

fn driver(extra: &[&str]) -> ClaudeDriver {
    // Keep test conversations out of the user's transcript directory.
    let mut extra_args: Vec<std::ffi::OsString> = extra.iter().map(Into::into).collect();
    extra_args.push("--no-session-persistence".into());
    let cfg = ClaudeConfig {
        extra_args,
        ..ClaudeConfig::default()
    };
    ClaudeDriver::new(cfg, Supervisor::new())
}

fn spec(cwd: &std::path::Path) -> SessionSpec {
    let mut spec = SessionSpec::new(SessionId::new(), HarnessKind::Claude, cwd.into());
    spec.model = Some("haiku".into());
    spec
}

/// Collects events until the turn ends; answers approvals with allow-once.
async fn run_turn(
    session: &Arc<dyn HarnessSession>,
    stream: &mut EventStream,
    prompt: &str,
) -> (Vec<EventKind>, usize) {
    session
        .start_turn(TurnId::new(), TurnInput::text(prompt))
        .await
        .unwrap();
    let mut events = Vec::new();
    let mut approvals = 0;
    loop {
        let ev = tokio::time::timeout(TURN_TIMEOUT, stream.recv())
            .await
            .expect("timed out waiting for the turn")
            .expect("event stream ended");
        match ev {
            HarnessEvent::Event(kind) => {
                if let EventKind::ApprovalRequested { request } = &kind {
                    approvals += 1;
                    session
                        .respond(
                            request.id,
                            Decision::Selected {
                                option: "allow_once".into(),
                                effect: DecisionEffect::AllowOnce,
                                message: None,
                            },
                        )
                        .await
                        .unwrap();
                }
                let done = matches!(kind, EventKind::TurnEnded { .. });
                events.push(kind);
                if done {
                    return (events, approvals);
                }
            }
            HarnessEvent::Exited { error } => panic!("claude exited mid-turn: {error:?}"),
            HarnessEvent::LocalTurnEnd {
                turn,
                outcome,
                usage,
            } => {
                events.push(EventKind::TurnEnded {
                    turn,
                    outcome,
                    usage,
                });
                return (events, approvals);
            }
            HarnessEvent::UnconfirmedExit { error } => {
                panic!("claude teardown unconfirmed: {error:?}")
            }
            HarnessEvent::NativeRef(_)
            | HarnessEvent::ToolApprovalDisplay(_)
            | HarnessEvent::ToolWithApprovalDisplay { .. }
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
            EventKind::ItemUpserted { item } => match &item.body {
                ItemBody::Message {
                    role: Role::Assistant,
                    content,
                } => Some(content),
                _ => None,
            },
            _ => None,
        })
        .flatten()
        .filter_map(|b| match b {
            ContentBlock::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
#[ignore = "runs the real claude CLI; set FLEET_LIVE_TESTS=1"]
async fn live_plain_turn_says_pong() {
    if !live_enabled() {
        return;
    }
    let cwd = tempfile::tempdir().unwrap();
    let driver = driver(&["--tools", ""]);
    let (sink, mut stream) = channel(1024);
    let session = driver.open(spec(cwd.path()), sink).await.unwrap();
    assert!(
        session.native_ref().id.is_some(),
        "id known before the first turn"
    );

    let (events, _) = run_turn(&session, &mut stream, "Reply with just the word pong").await;
    let Some(EventKind::TurnEnded { outcome, usage, .. }) = events.last() else {
        unreachable!()
    };
    assert_eq!(outcome, &TurnOutcome::Completed, "{events:#?}");
    let text = assistant_text(&events);
    assert!(
        text.to_lowercase().contains("pong"),
        "assistant said {text:?}"
    );
    let usage = usage.as_ref().expect("usage on the turn end");
    assert!(usage.output_tokens > 0);
    assert!(usage.cost_usd.is_some_and(|c| c > 0.0));
    assert!(
        events
            .iter()
            .any(|e| matches!(e, EventKind::ItemDelta { .. })),
        "partial messages stream deltas"
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, EventKind::TurnEnded { .. }))
            .count(),
        1
    );

    // A second turn on the same process keeps working.
    let (events, _) = run_turn(&session, &mut stream, "Reply with just the word ping").await;
    assert!(assistant_text(&events).to_lowercase().contains("ping"));

    // Control requests work against the real CLI.
    session
        .set_permission_mode(PermissionMode::AcceptEdits)
        .await
        .expect("set_permission_mode acknowledged");
    assert!(
        session
            .set_permission_mode(PermissionMode::FullAccess)
            .await
            .is_err(),
        "full access cannot be reached by escalation"
    );

    let native = session.close(CloseMode::Stop).await.unwrap();
    assert!(native.id.is_some());
    let exited = tokio::time::timeout(Duration::from_secs(30), confirmed_exit(&mut stream))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(exited, None);
}

async fn confirmed_exit(stream: &mut EventStream) -> Result<Option<String>, &'static str> {
    while let Some(event) = stream.recv().await {
        match event {
            HarnessEvent::Exited { error } => return Ok(error),
            HarnessEvent::UnconfirmedExit { .. } => return Err("the harness did not confirm exit"),
            _ => {}
        }
    }
    Err("the harness event stream closed before exit")
}

#[tokio::test]
#[ignore = "live target is opt-in"]
async fn the_live_exit_reader_reports_an_unconfirmed_exit() {
    let (sink, mut stream) = channel(1);
    sink.send(HarnessEvent::UnconfirmedExit { error: None })
        .await
        .unwrap();
    drop(sink);
    assert_eq!(
        confirmed_exit(&mut stream).await,
        Err("the harness did not confirm exit")
    );
}

#[tokio::test]
#[ignore = "live target is opt-in"]
async fn the_live_exit_reader_reports_stream_closure() {
    let (sink, mut stream) = channel(1);
    drop(sink);
    assert_eq!(
        confirmed_exit(&mut stream).await,
        Err("the harness event stream closed before exit")
    );
}

/// Text of the reasoning items a turn stored (last write per item wins).
fn reasoning_texts(events: &[EventKind]) -> Vec<String> {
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

/// Opus defaults to omitted thinking; fleet's `--thinking-display` makes the
/// summary arrive and be stored, and an effort change in place keeps it.
#[tokio::test]
#[ignore = "runs the real claude CLI; set FLEET_LIVE_TESTS=1"]
async fn live_opus_thinking_is_stored_as_text() {
    if !live_enabled() {
        return;
    }
    let cwd = tempfile::tempdir().unwrap();
    let driver = driver(&["--tools", ""]);
    let (sink, mut stream) = channel(1024);
    let mut s = spec(cwd.path());
    s.model = Some("opus".into());
    s.reasoning_effort = Some("high".into());
    let session = driver.open(s, sink).await.unwrap();
    let prompt = "How many positive integers below 200 are divisible by 3 or 5 but not by 15? \
                  Reply with just the number.";
    let (events, _) = run_turn(&session, &mut stream, prompt).await;
    let texts = reasoning_texts(&events);
    assert!(
        texts.iter().any(|t| !t.trim().is_empty()),
        "no reasoning text: {texts:?}"
    );

    session
        .set_reasoning_effort(Some("xhigh".into()))
        .await
        .unwrap();
    let (events, _) = run_turn(&session, &mut stream, "And below 300? Just the number.").await;
    let texts = reasoning_texts(&events);
    assert!(
        texts.iter().any(|t| !t.trim().is_empty()),
        "no reasoning text after the effort change: {texts:?}"
    );
    session.close(CloseMode::Stop).await.unwrap();
}

struct EchoHost {
    calls: AtomicUsize,
}

#[async_trait]
impl ToolHost for EchoHost {
    fn tools(&self) -> Vec<ToolDef> {
        vec![ToolDef {
            name: "echo".into(),
            description: "Echo back the given text".into(),
            input_schema: json!({
                "type": "object",
                "properties": {"text": {"type": "string"}},
                "required": ["text"]
            }),
        }]
    }

    async fn call(&self, _ctx: fleet_harness::ToolCallCtx, name: &str, args: Value) -> ToolOutput {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match name {
            "echo" => ToolOutput::ok(format!("echo:{}", args["text"].as_str().unwrap_or(""))),
            other => ToolOutput::error(format!("unknown tool {other}")),
        }
    }
}

#[tokio::test]
#[ignore = "runs the real claude CLI; set FLEET_LIVE_TESTS=1"]
async fn live_in_band_fleet_tool_round_trip() {
    if !live_enabled() {
        return;
    }
    let cwd = tempfile::tempdir().unwrap();
    // No built-in tools: the model can only reach the fleet `echo` tool.
    let driver = driver(&["--tools", ""]);
    let host = Arc::new(EchoHost {
        calls: AtomicUsize::new(0),
    });
    let mut spec = spec(cwd.path());
    spec.tools = Some(InjectedTools {
        host: Arc::clone(&host) as Arc<dyn ToolHost>,
        http: None,
    });
    let (sink, mut stream) = channel(1024);
    let session = driver.open(spec, sink).await.unwrap();

    let (events, approvals) = run_turn(
        &session,
        &mut stream,
        "Call the tool mcp__fleet__echo with text \"hello-fleet\", then reply with the \
         exact text it returned and nothing else.",
    )
    .await;
    let Some(EventKind::TurnEnded { outcome, .. }) = events.last() else {
        unreachable!()
    };
    assert_eq!(outcome, &TurnOutcome::Completed, "{events:#?}");
    assert_eq!(
        host.calls.load(Ordering::SeqCst),
        1,
        "tool ran exactly once"
    );
    let call = events
        .iter()
        .rev()
        .find_map(|e| match e {
            EventKind::ItemUpserted { item } => match &item.body {
                ItemBody::ToolCall(c) if c.name.as_str() == "mcp__fleet__echo" => Some(c.clone()),
                _ => None,
            },
            _ => None,
        })
        .expect("a tool call item");
    assert_eq!(call.status, ToolStatus::Completed, "{events:#?}");
    assert_eq!(call.kind, fleet_core::event::ToolKind::Fleet);
    assert!(
        call.output
            .as_deref()
            .unwrap_or("")
            .contains("echo:hello-fleet")
    );
    assert!(assistant_text(&events).contains("echo:hello-fleet"));
    eprintln!("approvals requested for the fleet tool: {approvals}");

    session.close(CloseMode::Stop).await.unwrap();
}

#[tokio::test]
#[ignore = "runs the real claude CLI; set FLEET_LIVE_TESTS=1"]
async fn live_interrupt_ends_the_turn_once_and_the_session_survives() {
    if !live_enabled() {
        return;
    }
    let cwd = tempfile::tempdir().unwrap();
    let driver = driver(&["--tools", ""]);
    let (sink, mut stream) = channel(1024);
    let session = driver.open(spec(cwd.path()), sink).await.unwrap();

    session
        .start_turn(
            TurnId::new(),
            TurnInput::text("Count from 1 to 300, one number per line, no commentary."),
        )
        .await
        .unwrap();
    // Wait for streaming to start, then interrupt.
    loop {
        let ev = tokio::time::timeout(TURN_TIMEOUT, stream.recv())
            .await
            .unwrap()
            .unwrap();
        if matches!(ev, HarnessEvent::Event(EventKind::ItemDelta { .. })) {
            break;
        }
    }
    session.interrupt().await.unwrap();
    let mut ends = Vec::new();
    loop {
        let ev = tokio::time::timeout(TURN_TIMEOUT, stream.recv())
            .await
            .unwrap()
            .unwrap();
        if let HarnessEvent::Event(EventKind::TurnEnded { outcome, .. }) = ev {
            ends.push(outcome);
            break;
        }
    }
    assert_eq!(ends, [TurnOutcome::Interrupted]);

    let (events, _) = run_turn(&session, &mut stream, "Reply with just the word pong").await;
    let Some(EventKind::TurnEnded { outcome, .. }) = events.last() else {
        unreachable!()
    };
    assert_eq!(outcome, &TurnOutcome::Completed);
    assert!(assistant_text(&events).to_lowercase().contains("pong"));
    session.close(CloseMode::Stop).await.unwrap();
}

#[tokio::test]
#[ignore = "runs the real claude CLI; set FLEET_LIVE_TESTS=1"]
async fn live_full_access_launch_runs_without_prompts() {
    if !live_enabled() {
        return;
    }
    let cwd = tempfile::tempdir().unwrap();
    let driver = driver(&["--tools", ""]);
    let mut spec = spec(cwd.path());
    spec.permission_mode = PermissionMode::FullAccess;
    let (sink, mut stream) = channel(1024);
    let session = driver.open(spec, sink).await.unwrap();
    let (events, approvals) =
        run_turn(&session, &mut stream, "Reply with just the word pong").await;
    assert_eq!(approvals, 0);
    assert!(assistant_text(&events).to_lowercase().contains("pong"));
    // Already at the top: allowed to (re)select it, and to step down.
    session
        .set_permission_mode(PermissionMode::FullAccess)
        .await
        .unwrap();
    session
        .set_permission_mode(PermissionMode::Ask)
        .await
        .unwrap();
    session.close(CloseMode::Stop).await.unwrap();
}

#[tokio::test]
#[ignore = "runs the real claude CLI; set FLEET_LIVE_TESTS=1"]
async fn live_the_command_list_arrives_at_open_and_a_turn_keeps_it() {
    use fleet_core::commands::{CommandKind, CommandReport, CommandSyntax};
    if !live_enabled() {
        return;
    }
    let cwd = tempfile::tempdir().unwrap();
    let driver = driver(&["--tools", ""]);
    let (sink, mut stream) = channel(1024);
    let session = driver.open(spec(cwd.path()), sink).await.unwrap();

    // The list comes with the open, before any turn.
    let first: CommandReport = loop {
        let ev = tokio::time::timeout(Duration::from_secs(30), stream.recv())
            .await
            .expect("no command report at open")
            .expect("event stream ended");
        match ev {
            HarnessEvent::Commands(report) => break report,
            HarnessEvent::Exited { error } => panic!("claude exited at open: {error:?}"),
            _ => {}
        }
    };
    let names: Vec<&str> = first.commands.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(first.syntax, CommandSyntax::Slash);
    assert!(first.commands.len() > 2, "{:?}", first.commands.len());
    assert!(names.contains(&"compact"), "{names:?}");
    assert!(names.contains(&"clear"), "{names:?}");
    assert!(
        first
            .commands
            .iter()
            .all(|c| c.kind == CommandKind::Command),
        "kinds are only known once a turn's init lists the skills"
    );
    let described = first
        .commands
        .iter()
        .filter(|c| !c.description.is_empty())
        .count();
    let hinted = first
        .commands
        .iter()
        .filter(|c| !c.argument_hint.is_empty())
        .count();
    eprintln!(
        "at open: {} entries ({described} described, {hinted} with a hint, truncated={}): {names:?}",
        first.commands.len(),
        first.truncated
    );

    // One word, no tools, no edits; the turn's init refines kinds at most once.
    session
        .start_turn(
            TurnId::new(),
            TurnInput::text("Reply with just the word pong"),
        )
        .await
        .unwrap();
    let mut later: Vec<CommandReport> = Vec::new();
    let mut said = String::new();
    let outcome = loop {
        let ev = tokio::time::timeout(TURN_TIMEOUT, stream.recv())
            .await
            .expect("timed out waiting for the turn")
            .expect("event stream ended");
        match ev {
            HarnessEvent::Commands(report) => later.push(report),
            HarnessEvent::Event(EventKind::TurnEnded { outcome, .. }) => break outcome,
            HarnessEvent::Event(EventKind::ItemUpserted { item }) => {
                if let ItemBody::Message {
                    role: Role::Assistant,
                    content,
                } = &item.body
                {
                    for block in content {
                        if let ContentBlock::Text { text } = block {
                            said.clone_from(text);
                        }
                    }
                }
            }
            HarnessEvent::Exited { error } => panic!("claude exited mid-turn: {error:?}"),
            _ => {}
        }
    };
    assert_eq!(outcome, TurnOutcome::Completed);
    assert!(
        said.to_lowercase().contains("pong"),
        "assistant said {said:?}"
    );
    assert!(
        later.len() <= 1,
        "kinds refine at most once, got {} reports",
        later.len()
    );
    if let Some(refined) = later.first() {
        let skills = refined
            .commands
            .iter()
            .filter(|c| c.kind == CommandKind::Skill)
            .count();
        let added: Vec<&str> = refined
            .commands
            .iter()
            .filter(|c| !names.contains(&c.name.as_str()))
            .map(|c| c.name.as_str())
            .collect();
        eprintln!(
            "after the first turn: {} entries, {skills} skills, names only `init` knew: {added:?}",
            refined.commands.len()
        );
    } else {
        eprintln!("after the first turn: no new report (no skills or new names)");
    }
    session.close(CloseMode::Stop).await.unwrap();
}

/// `AskUserQuestion` through fleet's permission path: the questions arrive
/// structured, and the answers fleet sends are what the model reads.
#[tokio::test]
#[ignore = "runs the real claude CLI; set FLEET_LIVE_TESTS=1"]
async fn live_ask_user_question_answers_reach_the_model() {
    use fleet_core::question::{Answer, Reply};
    if !live_enabled() {
        return;
    }
    let cwd = tempfile::tempdir().unwrap();
    let driver = driver(&["--tools", "AskUserQuestion"]);
    let (sink, mut stream) = channel(1024);
    let session = driver.open(spec(cwd.path()), sink).await.unwrap();
    session
        .start_turn(
            TurnId::new(),
            TurnInput::text(
                "Call the AskUserQuestion tool exactly once with two questions: \
                 'Which planet is closest to the Sun?' (header 'Planet'; options Venus, Mercury, Mars) \
                 and 'Which colors do you like?' (header 'Colors'; options Red, Green, Blue; multiSelect). \
                 Then reply with only the answers you received, one per line.",
            ),
        )
        .await
        .unwrap();
    let mut events = Vec::new();
    let mut asked = 0;
    loop {
        let ev = tokio::time::timeout(TURN_TIMEOUT, stream.recv())
            .await
            .expect("timed out waiting for the turn")
            .expect("event stream ended");
        let HarnessEvent::Event(kind) = ev else {
            if let HarnessEvent::Exited { error } = ev {
                panic!("claude exited mid-turn: {error:?}");
            }
            continue;
        };
        if let EventKind::ApprovalRequested { request } = &kind {
            let (_, questions) = request
                .subject
                .questions()
                .expect("AskUserQuestion arrives as questions");
            asked += 1;
            let planet = questions
                .iter()
                .find(|q| q.prompt.contains("planet"))
                .unwrap();
            let colors = questions.iter().find(|q| q.multi_select()).unwrap();
            session
                .respond(
                    request.id,
                    Decision::Answers {
                        answers: vec![
                            Answer {
                                question: planet.id.clone(),
                                reply: Reply::chosen(vec!["Mercury".into()]),
                            },
                            Answer {
                                question: colors.id.clone(),
                                reply: Reply::chosen(vec!["Red".into(), "Blue".into()]),
                            },
                        ],
                    },
                )
                .await
                .unwrap();
        }
        let done = matches!(kind, EventKind::TurnEnded { .. });
        events.push(kind);
        if done {
            break;
        }
    }
    assert_eq!(asked, 1, "{events:#?}");
    let text = assistant_text(&events);
    eprintln!("assistant: {text}");
    assert!(
        text.contains("Mercury") && text.contains("Red") && text.contains("Blue"),
        "the model read the answers: {text:?}"
    );
    session.close(CloseMode::Stop).await.unwrap();
}

/// `compact` sends `/compact` through stream-json; the CLI
/// summarizes the conversation in place (same session id) and reports a
/// `compact_boundary` with the context size. The output says which frame
/// ended the turn: the CLI's `result`, or the adapter's defensive end (notice
/// `compact_ended_without_result`).
#[tokio::test]
#[ignore = "runs the real claude CLI; set FLEET_LIVE_TESTS=1"]
async fn live_compact_summarizes_in_place_and_reports_the_counts() {
    if !live_enabled() {
        return;
    }
    let cwd = tempfile::tempdir().unwrap();
    let driver = driver(&["--tools", ""]);
    let (sink, mut stream) = channel(1024);
    let session = driver.open(spec(cwd.path()), sink).await.unwrap();
    let (events, _) = run_turn(&session, &mut stream, "Reply with just the word pong").await;
    assert!(
        matches!(
            events.last(),
            Some(EventKind::TurnEnded {
                outcome: TurnOutcome::Completed,
                ..
            })
        ),
        "{events:#?}"
    );
    let native = session.native_ref().id;

    session
        .compact(TurnId::new(), Some("keep the word pong".into()))
        .await
        .unwrap();
    let mut events = Vec::new();
    loop {
        let ev = tokio::time::timeout(TURN_TIMEOUT, stream.recv())
            .await
            .expect("timed out waiting for the compaction")
            .expect("event stream ended");
        if let HarnessEvent::Event(kind) = ev {
            let done = matches!(kind, EventKind::TurnEnded { .. });
            events.push(kind);
            if done {
                break;
            }
        }
    }
    let notices: Vec<_> = events
        .iter()
        .filter_map(|e| match e {
            EventKind::Notice { notice } => Some(notice.clone()),
            _ => None,
        })
        .collect();
    let defensive = notices
        .iter()
        .any(|n| n.code == "compact_ended_without_result");
    eprintln!(
        "compaction turn ended by {}; notices: {notices:#?}",
        if defensive {
            "the adapter (no result)"
        } else {
            "the CLI's result"
        }
    );
    let compaction = notices
        .iter()
        .find_map(|n| n.compaction)
        .expect("a compact_boundary with its counts");
    assert_eq!(
        compaction.trigger,
        fleet_core::event::CompactTrigger::Manual
    );
    assert!(
        compaction.tokens_before.is_some_and(|t| t > 0),
        "{compaction:?}"
    );
    assert!(
        matches!(
            events.last(),
            Some(EventKind::TurnEnded {
                outcome: TurnOutcome::Completed,
                ..
            })
        ),
        "{events:#?}"
    );
    assert_eq!(session.native_ref().id, native, "the same session id");
    session.close(CloseMode::Stop).await.unwrap();
}
