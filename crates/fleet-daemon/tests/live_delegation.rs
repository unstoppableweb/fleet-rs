//! Opt-in live tests: cross-provider delegation and Codex thread identity.
//!
//! Each test uses model tokens. Run only the approved test:
//!
//! ```text
//! FLEET_LIVE_TESTS=1 cargo test -p fleet-daemon --features live --test live_delegation -- --ignored --exact a_claude_parent_delegates_to_a_codex_child_and_hears_back --nocapture
//! FLEET_LIVE_TESTS=1 FLEET_LIVE_CODEX_MODEL=gpt-6-luna cargo test -p fleet-daemon --features live --test live_delegation -- --ignored --exact codex_two_thread_identity --test-threads=1
//! ```
//!
//! Nothing here can edit files: Claude runs with its built-in tools disabled
//! (`--tools ""`, so the only tools it has are the fleet ones), Codex with an
//! approval policy of `never` and a read-only sandbox, both in a scratch
//! directory. Only the identity test enables network access for the local
//! daemon socket. `FLEET_LIVE_CODEX_MODEL` overrides the Codex model (default:
//! the cheapest one on the author's account; empty = codex's own default).

#![expect(clippy::print_stderr, reason = "live test: report what happened")]

use crate::test_tempdir as tempfile;

use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_core::event::{ContentBlock, ItemBody, Provenance, Role, ToolKind, TurnInput};
use fleet_core::model::{DelegationStatus, HarnessKind, HarnessRef, PermissionMode, SessionState};
use fleet_daemon::bus::Delivery;
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Paths};
use fleet_harness_claude::{ClaudeConfig, ClaudeDriver};
use fleet_harness_codex::{CodexConfig, CodexDriver, ModePolicies, ModePolicy};
use fleet_proc::Supervisor;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::CreateSession;
use parking_lot::Mutex;

const WAIT: Duration = Duration::from_secs(240);

fn live() -> bool {
    std::env::var("FLEET_LIVE_TESTS").as_deref() == Ok("1")
}

fn codex_model() -> Option<String> {
    match std::env::var("FLEET_LIVE_CODEX_MODEL") {
        Ok(m) if m.is_empty() => None,
        Ok(m) => Some(m),
        Err(_) => Some("gpt-6-luna".to_owned()),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "runs the real claude and codex CLIs; set FLEET_LIVE_TESTS=1"]
async fn a_claude_parent_delegates_to_a_codex_child_and_hears_back() {
    if !live() {
        eprintln!("FLEET_LIVE_TESTS=1 not set; skipping");
        return;
    }
    let supervisor = Supervisor::new();
    let read_only = ModePolicy {
        approval: fleet_harness_codex::protocol::ApprovalPolicy::Never,
        sandbox: fleet_harness_codex::protocol::SandboxMode::ReadOnly,
        network_access: false,
    };
    let claude = ClaudeDriver::new(
        ClaudeConfig {
            // No built-in tools at all, and no transcript left behind.
            extra_args: vec![
                "--tools".into(),
                "".into(),
                "--no-session-persistence".into(),
            ],
            ..ClaudeConfig::default()
        },
        supervisor.clone(),
    );
    let codex = CodexDriver::with_supervisor(
        CodexConfig {
            mode_policies: ModePolicies {
                ask: read_only,
                accept_edits: read_only,
                plan: read_only,
                full_access: read_only,
            },
            ..CodexConfig::default()
        },
        supervisor.clone(),
    );
    let home = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    let kernel = fleet_daemon::test_support::open(
        Paths::new(home.path().join("fleet")),
        DaemonConfig {
            limits: Limits {
                idle_park_after: Duration::from_hours(1),
                notice_quiet: Duration::from_millis(500),
                ..Limits::default()
            }
            .into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new()
            .with(Arc::new(claude))
            .with(Arc::new(codex)),
        supervisor,
    )
    .await
    .unwrap();

    let mut sub = kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let events = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&events);
    tokio::spawn(async move {
        while let Some(d) = sub.next().await {
            if let Delivery::Event(e) = d {
                sink.lock().push((*e.body).clone());
            }
        }
    });

    // Full access so the fleet tool runs unattended; there is nothing else
    // for it to touch (no built-in tools).
    let model = codex_model().map_or_else(String::new, |m| format!(", \"model\": \"{m}\""));
    let parent = kernel
        .sessions
        .create(
            &RequestCtx::internal(),
            CreateSession {
                labels: fleet_core::session_labels::SessionLabels::default(),
                select: None,
                speed: None,
                mcp_servers: None,
                harness: HarnessRef::new(HarnessKind::Claude),
                worktree: None,
                cwd: Some(work.path().to_owned()),
                model: Some("haiku".into()),
                permission_mode: Some(PermissionMode::FullAccess),
                endpoint: None,
                title: Some("live parent".into()),
                no_endpoint: false,
                reasoning_effort: None,
                plugins: None,
                disabled_skills: Vec::new(),
                initial_prompt: Some(TurnInput::text(format!(
                    "Call the tool mcp__fleet__fleet_delegate exactly once with these arguments: \
                     {{\"harness\": \"codex\", \"permission_mode\": \"plan\", \"description\": \"pong\"{model}, \
                     \"prompt\": \"Reply with just the word PONG and nothing else. Do not use any tools.\"}}. \
                     Then reply with one short sentence saying you started a delegate, and end your \
                     turn. Do not call any other tool. When a message later tells you the delegate \
                     finished, just acknowledge it in one short sentence."
                ))),
            },
        )
        .await
        .unwrap();
    eprintln!("parent session {}", parent.id);

    // The delegation appears, runs on codex, completes, and the parent hears.
    let start = Instant::now();
    let done = loop {
        let ds = kernel
            .broker
            .list(parent.id, PageRequest::default())
            .await
            .unwrap()
            .items;
        if let Some(d) = ds
            .into_iter()
            .find(|d| d.status.is_terminal() && d.notified)
        {
            break d;
        }
        assert!(
            start.elapsed() < WAIT,
            "no completed + notified delegation in time"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    eprintln!(
        "delegation {} {:?} in {:?}; excerpt {:?}",
        done.child,
        done.status,
        start.elapsed(),
        done.results.last().map(|r| r.excerpt.clone())
    );
    assert_eq!(done.status, DelegationStatus::Completed, "{done:#?}");
    assert_eq!(done.depth, 1);
    let child = kernel.sessions.get(done.child).await.unwrap();
    assert_eq!(child.harness.kind, HarnessKind::Codex);
    assert_eq!(child.parent, Some(parent.id));
    let answer = &done.results.last().unwrap().excerpt;
    assert!(
        answer.to_uppercase().contains("PONG"),
        "codex answered {answer:?}"
    );

    // The parent called the tool (as a fleet tool item) and got one notice.
    let parent_items = kernel
        .sessions
        .transcript(
            parent.id,
            PageRequest {
                limit: 200,
                after: None,
            },
        )
        .await
        .unwrap();
    let tool_calls: Vec<_> = parent_items
        .items
        .iter()
        .filter_map(|i| match &i.body {
            ItemBody::ToolCall(c) if c.kind == ToolKind::Fleet => Some(c),
            _ => None,
        })
        .collect();
    assert!(
        tool_calls.iter().any(|c| c.name.contains("fleet_delegate")),
        "{tool_calls:#?}"
    );
    let notices: Vec<_> = events
        .lock()
        .iter()
        .filter_map(|e| match e {
            EventBody::Session { event, .. } if event.session == parent.id => match &event.kind {
                fleet_core::event::EventKind::TurnStarted {
                    provenance: Provenance::DelegateNotice { child },
                    ..
                } => Some(*child),
                _ => None,
            },
            _ => None,
        })
        .collect();
    assert_eq!(
        notices,
        [done.child],
        "exactly one notice turn, naming the child"
    );
    let notice_text = parent_items
        .items
        .iter()
        .find_map(|i| match &i.body {
            ItemBody::Message {
                role: Role::User,
                content,
            } => content.iter().find_map(|b| match b {
                ContentBlock::Text { text } if text.contains("finished: completed") => {
                    Some(text.clone())
                }
                _ => None,
            }),
            _ => None,
        })
        .expect("the notice is in the parent's transcript");
    eprintln!("notice the parent received: {notice_text}");

    // Let the parent's notice turn end, then clean up.
    let end = Instant::now();
    while !matches!(
        kernel.sessions.get(parent.id).await.unwrap().state,
        SessionState::Idle
    ) && end.elapsed() < Duration::from_secs(120)
    {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    kernel.shutdown().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs authenticated Codex, fleet, jq and FLEET_LIVE_TESTS=1"]
async fn codex_two_thread_identity() {
    use fleet_core::event::ToolStatus;
    use fleet_daemon::server::{Server, ServerOptions};
    use fleet_protocol::StopScope;

    if !live() {
        return;
    }
    let supervisor = Supervisor::new();
    let read_only = ModePolicy {
        approval: fleet_harness_codex::protocol::ApprovalPolicy::Never,
        sandbox: fleet_harness_codex::protocol::SandboxMode::ReadOnly,
        network_access: true,
    };
    let driver = Arc::new(CodexDriver::with_supervisor(
        CodexConfig {
            mode_policies: ModePolicies {
                ask: read_only,
                accept_edits: read_only,
                plan: read_only,
                full_access: read_only,
            },
            ..CodexConfig::default()
        },
        supervisor.clone(),
    ));
    let root = tempfile::tempdir().unwrap();
    let home = root.path().canonicalize().unwrap().join("fleet");
    let kernel = fleet_daemon::test_support::open(
        Paths::new(home.clone()),
        DaemonConfig {
            limits: Limits {
                idle_park_after: Duration::from_hours(1),
                ..Limits::default()
            }
            .into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(driver.clone()),
        supervisor,
    )
    .await
    .unwrap();
    let server = Server::bind(Arc::clone(&kernel), ServerOptions::default())
        .await
        .unwrap();
    let stop = server.stop_token().drop_guard();
    let task = tokio::spawn(server.run());
    let sessions = &kernel.sessions;
    let ctx = RequestCtx::internal();
    let open = async |name: &str| {
        let cwd = root.path().join(name);
        std::fs::create_dir(&cwd).unwrap();
        let request = serde_json::from_value(serde_json::json!({
            "harness":{"kind":"codex"}, "cwd":cwd.canonicalize().unwrap(),
            "model":codex_model(), "permission_mode":"plan", "no_endpoint":true
        }))
        .unwrap();
        sessions.create(&ctx, request).await.unwrap().id
    };
    let first = open("first").await;
    let second = open("second").await;
    let command = format!(
        "FLEET_NO_START=1 fleet --home '{}' --json status | jq -er '.caller.session'",
        home.to_str().unwrap().replace('\'', "'\\''")
    );
    let prompt = format!(
        "Run this exact command once in the shell: {command}\nDo nothing else. Reply only with OK."
    );
    let check_pair = async |peer| {
        let process = sessions.harness_identities(peer);
        assert!(!process.unresolved);
        assert_eq!(process.identities.len(), 1);
        assert_ne!(peer, second);
        let check_process = || {
            assert_eq!(driver.pool().stats().leased, 2);
            for id in [peer, second] {
                let current = sessions.harness_identities(id);
                assert!(!current.unresolved);
                assert_eq!(current.identities, process.identities);
            }
        };
        for id in [peer, second] {
            check_process();
            let turn = sessions
                .send_turn(&ctx, id, TurnInput::text(prompt.clone()))
                .await
                .unwrap();
            tokio::time::timeout(WAIT, async {
                loop {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    if sessions.get(id).await.unwrap().state == SessionState::Idle {
                        break;
                    }
                }
            })
            .await
            .unwrap();
            check_process();
            let page = sessions
                .transcript(
                    id,
                    PageRequest {
                        limit: 200,
                        after: None,
                    },
                )
                .await
                .unwrap();
            let mut calls = page.items.iter().filter_map(|item| match &item.body {
                ItemBody::ToolCall(call) if item.turn == Some(turn) => Some(call),
                _ => None,
            });
            let call = calls.next().expect("expected a fresh shell call");
            assert!(calls.next().is_none());
            assert_eq!(call.kind, ToolKind::Execute);
            assert_eq!(call.status, ToolStatus::Completed);
            assert!(call.title.contains("fleet --home") && call.title.contains(".caller.session"));
            let observed = call
                .output
                .as_deref()
                .and_then(|text| text.trim().parse::<fleet_core::SessionId>().ok());
            assert_eq!(observed, Some(id));
        }
    };
    check_pair(first).await;
    let second_thread = sessions.get(second).await.unwrap().native.id.unwrap();
    let park_pair = async || {
        sessions.park(second).await.unwrap();
        sessions.park(first).await.unwrap();
    };
    let rejoin = async |peer| {
        sessions
            .resume(&ctx, second, StopScope::Session)
            .await
            .unwrap();
        let resumed = sessions.get(second).await.unwrap();
        assert!(resumed.native.id.is_some_and(|id| id == second_thread));
        check_pair(peer).await;
    };
    park_pair().await;
    sessions
        .resume(&ctx, first, StopScope::Session)
        .await
        .unwrap();
    rejoin(first).await;
    park_pair().await;
    let fork = sessions.fork(&ctx, first).await.unwrap();
    assert_ne!(fork.id, first);
    rejoin(fork.id).await;
    drop(stop);
    task.await.unwrap().unwrap();
}

use ::tempfile as test_tempdir;
