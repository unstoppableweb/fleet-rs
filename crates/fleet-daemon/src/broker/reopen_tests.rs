//! A report missed while the parent was away is shown once, with the
//! person's next turn, and a report that arrives while the parent is back
//! wakes it (ARCHITECTURE, "Missed delegate reports"): each race that broke
//! this, forced step by step instead of left to timing.
//!
//! The levers: keyed pause points ([`crate::test_gate::Gate`]) on a reopen's
//! cold open (after admission, the row still as it was), on the broker's
//! reopen load, on a notice send (entries taken, turn not sent) and on the
//! event task around a session end; and [`Inner::deliver_now`], which does
//! what the batching timer does at the moment the test picks (the timer
//! itself is an hour away).

use crate::test_tempdir as tempfile;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use fleet_core::event::{ContentBlock, ItemBody, Role, TurnInput};
use fleet_core::model::{
    DelegationPhase, DelegationStatus, HarnessKind, HarnessRef, PermissionMode, ProjectSource,
    SessionState,
};
use fleet_core::{SessionId, Timestamp, TurnId, WorktreeId};
use fleet_harness::fake::FakeDriver;
use fleet_harness::{
    EventSink, HarnessDriver, HarnessError, HarnessEvent, HarnessSession, SessionSpec, ToolCallCtx,
};
use fleet_proc::Supervisor;
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::{CreateSession, StopScope};
use fleet_protocol::{RequestBody, ResponseBody};
use fleet_store::slot_reservation::SlotReservation;
use parking_lot::Mutex;
use serde_json::{Value, json};
use tempfile::TempDir;

use super::Inner;
use super::notice::Delivery;
use super::settle::Outcome;
use super::state::{Away, ReportTiming};
use crate::config::Limits;
use crate::ctx::RequestCtx;
use crate::sessions::{Reopen, ReopenId, SessionEnd};
use crate::test_support::ManualClock;
use crate::{DaemonConfig, DriverRegistry, Kernel, Paths};

/// A delegate that runs until it is interrupted (about 15 minutes otherwise).
const LONG: &str = "fake:chunks=9000,interval_ms=100";
const WAIT: Duration = Duration::from_secs(30);

async fn run_tool_refusal(case: &str) {
    use crate::ctx::{Caller, Evidence, ProcessIdentity, SessionCaller};
    use fleet_core::model::PermissionMode::Ask;
    use fleet_protocol::ErrorCode;

    let rig = Rig::new().await;
    let mcp = matches!(case, "mcp_contention" | "mcp_revoke_on_retry");
    let session = if mcp {
        rig.root_with_mode(
            HarnessKind::Claude,
            "fake:chunks=1",
            Some(PermissionMode::FullAccess),
        )
        .await
    } else {
        rig.root().await
    };
    let credentials = &rig.kernel.deps.credentials;
    let mut root = (case == "root_exit").then(|| {
        #[cfg(not(windows))]
        let mut child = tokio::process::Command::new("sh");
        #[cfg(not(windows))]
        child.args(["-c", "read -r ignored"]);
        #[cfg(windows)]
        let mut child = tokio::process::Command::new("cmd.exe");
        #[cfg(windows)]
        child
            .args(["/D", "/C", "set /P fleet_test_root="])
            .creation_flags(0x0800_0000);
        child
            .stdin(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    });
    let pid = root
        .as_ref()
        .map_or_else(std::process::id, |child| child.id().unwrap());
    let start_time = fleet_proc::process_start_time(pid).unwrap();
    let identity = ProcessIdentity { pid, start_time };
    let binding = (!mcp).then(|| credentials.bind_process(pid, start_time, session, Ask));
    let generation = rig.kernel.sessions.run_tool_generation(session).unwrap();
    let ctx = |evidence, session| RequestCtx {
        tool_credential_generation: (evidence != Evidence::Tree).then_some(generation),
        caller: Caller::Session(SessionCaller {
            evidence,
            session,
            harness: (evidence != Evidence::Credential).then_some(identity),
        }),
        ..RequestCtx::internal()
    };
    let both = ctx(Evidence::Both, Some(session));
    let call = async |ctx: &RequestCtx, name: &str| {
        let request = RequestBody::RunTool {
            name: name.into(),
            args: json!({"scope":"tree"}),
        };
        rig.kernel.handle(ctx, request).await
    };
    let accepted = call(&both, "fleet_sessions").await.unwrap();
    assert!(matches!(
        accepted,
        ResponseBody::ToolResult {
            is_error: false,
            ..
        }
    ));
    let refuse = async |ctx: &RequestCtx| {
        let error = call(ctx, "fleet_sessions").await.unwrap_err();
        assert_eq!(error.code, ErrorCode::Unauthorized);
    };
    match case {
        "send_write" | "send_commit" => Box::pin(tokio::time::timeout(WAIT, async {
            use fleet_protocol::request::{RequestMeta, SendOptions, SendTurnIfBusy};
            enable_cutover(&rig).await;
            let target = rig.root().await;
            let send = async |key: &str| {
                let mut ctx = both.clone();
                ctx.meta = RequestMeta::idempotent(key);
                let body = RequestBody::SendTurn {
                    session: target,
                    input: TurnInput::text(key),
                    options: SendOptions::default(),
                    source_label: None,
                    if_busy: SendTurnIfBusy::default(),
                };
                rig.kernel.handle(&ctx, body).await
            };
            let sessions = &rig.kernel.sessions;
            let writer = case == "send_write";
            let (paused, release) = if writer {
                sessions.before_owned_input_commit().arm(target)
            } else {
                sessions.dispatch_pause().arm(target)
            };
            let revoke = async {
                paused.await.unwrap();
                drop(binding);
                release.send(()).unwrap();
            };
            assert!(tokio::join!(send("probe"), revoke).0.is_err());
            let count = delivery_input_count(rig.inner(), target).await;
            assert_eq!(count, u32::from(!writer));
            assert!(send("probe").await.is_err());
            let _bound = credentials.register_process(identity, session, Ask);
            let _issued = credentials.issue(session);
            let stale = send("probe").await.unwrap_err();
            assert_eq!(stale, send("unused").await.unwrap_err());
        }))
        .await
        .unwrap(),
        "contention"
        | "mcp_contention"
        | "exit_on_retry"
        | "revoke_on_retry"
        | "mcp_revoke_on_retry"
        | "replace_on_retry" => {
            use crate::credentials::{DURING_LIVENESS, Liveness, TOOL_BUSY_BUDGET, ToolRetry};
            let sessions = Arc::clone(&rig.kernel.sessions);
            let (ready, held) = std::sync::mpsc::channel();
            let (release, wait) = std::sync::mpsc::channel();
            let holder = std::thread::spawn(move || {
                sessions.hold_tool_row_for_test(session, || {
                    ready.send(()).unwrap();
                    let _ = wait.recv_timeout(WAIT);
                });
            });
            held.recv_timeout(WAIT).unwrap();
            let entries = &rig.inner().gates.run_tool_entries;
            let before = entries.load(Ordering::Relaxed);
            let callbacks = AtomicUsize::new(0);
            let list = async || {
                let epoch = credentials.authority_generation();
                let mut retry = ToolRetry::default();
                std::future::poll_fn(|cx| {
                    retry.poll(
                        cx,
                        crate::error::ServiceError::run_tool_unauthorized,
                        |retry, _| {
                            rig.kernel.sessions.with_mcp_caller(
                                retry,
                                &both.caller,
                                Some(generation),
                                epoch,
                                |_, _| callbacks.fetch_add(1, Ordering::Relaxed),
                            )
                        },
                    )
                })
                .await
            };
            tokio::time::pause();
            let started = tokio::time::Instant::now();
            let probes = Arc::new(AtomicUsize::new(0));
            let calls = Arc::clone(&probes);
            let exit = case == "exit_on_retry";
            let probe = move || {
                if calls.fetch_add(1, Ordering::Relaxed) == 0 || !exit {
                    Liveness::Current
                } else {
                    Liveness::Gone
                }
            };
            let mut request = Box::pin(DURING_LIVENESS.scope(Box::new(probe), async {
                if mcp {
                    list().await.unwrap_err()
                } else {
                    call(&both, "fleet_sessions").await.unwrap_err()
                }
            }));
            assert!(futures::poll!(&mut request).is_pending());
            let revoke = matches!(case, "revoke_on_retry" | "mcp_revoke_on_retry");
            let replace = case == "replace_on_retry";
            if revoke {
                credentials.try_revoke_for_test(session).unwrap();
            }
            let _replacement = if replace {
                let newer = credentials.register_process(identity, session, Ask);
                drop(binding);
                Some(newer)
            } else {
                None
            };
            let error = request.await;
            if revoke || replace {
                assert_eq!(error.code, ErrorCode::Unauthorized);
                assert_eq!(probes.load(Ordering::Relaxed), 1);
                assert!(started.elapsed() < TOOL_BUSY_BUDGET);
            } else if exit {
                assert_eq!(error.code, ErrorCode::Unauthorized);
                assert_eq!(probes.load(Ordering::Relaxed), 2);
            } else {
                assert_eq!(error.code, ErrorCode::Unavailable);
                assert_eq!(error.message, "tool caller check is busy");
                assert!(started.elapsed() >= TOOL_BUSY_BUDGET);
                assert!(probes.load(Ordering::Relaxed) > 1);
            }
            assert!(started.elapsed() > Duration::ZERO);
            assert_eq!(callbacks.load(Ordering::Relaxed), 0);
            assert_eq!(entries.load(Ordering::Relaxed), before);
            let unlock = || {
                release.send(()).unwrap();
                holder.join().unwrap();
            };
            if revoke || replace {
                unlock();
            } else if mcp {
                let mut stale = std::pin::pin!(list());
                assert!(futures::poll!(&mut stale).is_pending());
                credentials.floor_lowered();
                let mut recovery = std::pin::pin!(list());
                assert!(futures::poll!(&mut recovery).is_pending());
                unlock();
                assert_eq!(stale.await.unwrap_err().code, ErrorCode::Unauthorized);
                assert_eq!(recovery.await.unwrap(), 0);
                assert_eq!(callbacks.load(Ordering::Relaxed), 1);
            } else {
                let mut recovery = std::pin::pin!(call(&both, "fleet_sessions"));
                assert!(futures::poll!(&mut recovery).is_pending());
                unlock();
                assert_eq!(recovery.await.unwrap(), accepted);
                assert_eq!(entries.load(Ordering::Relaxed), before + 1);
            }
            tokio::time::resume();
        }
        "revoke_during_probe" => {
            let sessions = Arc::clone(&rig.kernel.sessions);
            let registry = Arc::clone(credentials);
            let revoked = std::sync::Once::new();
            let probe = move || {
                revoked.call_once(|| {
                    registry
                        .try_revoke_for_test(session)
                        .expect("the liveness probe must not hold the credential lock");
                    sessions.check_tool_locks_free(session);
                });
                crate::credentials::Liveness::Current
            };
            let entries = &rig.inner().gates.run_tool_entries;
            let before = entries.load(Ordering::Relaxed);
            crate::credentials::DURING_LIVENESS
                .scope(Box::new(probe), refuse(&both))
                .await;
            assert_eq!(entries.load(Ordering::Relaxed), before);
            refuse(&both).await;
        }
        "cross" | "ambiguous" => {
            let other = rig.root().await;
            let _other = credentials.bind_process(pid, start_time, other, Ask);
            if case == "cross" {
                drop(binding);
                refuse(&both).await;
            } else {
                refuse(&ctx(Evidence::Tree, None)).await;
            }
        }
        "stale" => {
            let _reopened = credentials.issue(session);
            refuse(&both).await;
        }
        "reopen_at_dispatch" | "reopen_after_dispatch" | "unbind" | "root_exit" => {
            let gates = &rig.inner().gates;
            let gate = match case {
                "reopen_after_dispatch" => &gates.run_tool_response,
                _ => &gates.run_tool_dispatch,
            };
            let (reached, release) = gate.arm(session);
            let entries = gates.run_tool_entries.load(Ordering::Relaxed);
            let (result, ()) = tokio::join!(call(&both, "fleet_sessions"), async {
                tokio::time::timeout(WAIT, reached).await.unwrap().unwrap();
                match case {
                    "unbind" => drop(binding),
                    "root_exit" => {
                        let root = root.as_mut().unwrap();
                        drop(root.stdin.take());
                        tokio::time::timeout(WAIT, async {
                            while fleet_proc::process_is_zombie(pid) != Some(true) {
                                tokio::time::sleep(Duration::from_millis(5)).await;
                            }
                        })
                        .await
                        .expect("root must exit before dispatch");
                        assert_eq!(fleet_proc::process_start_time(pid), Some(start_time));
                    }
                    _ => {
                        rig.kernel.sessions.park(session).await.unwrap();
                        rig.resume(session).await;
                    }
                }
                assert_eq!(rig.kernel.sessions.fleet_tools(session), Some(true));
                release.send(()).unwrap();
            });
            if let Some(root) = root.as_mut() {
                tokio::time::timeout(WAIT, root.wait())
                    .await
                    .unwrap()
                    .unwrap();
            }
            assert_eq!(
                gates.run_tool_entries.load(Ordering::Relaxed) - entries,
                usize::from(case == "reopen_after_dispatch"),
                "read tool entries for {case}",
            );
            assert_eq!(result.unwrap_err().code, ErrorCode::Unauthorized);
        }
        "single" => {
            for evidence in [Evidence::Tree, Evidence::Credential] {
                refuse(&ctx(evidence, Some(session))).await;
            }
        }
        #[cfg(unix)]
        "queued" | "goodbye" | "queued_valid" => {
            let revoke = case != "queued_valid";
            let reply = Box::pin(crate::server::queued_run_tool_response_for_test(
                Arc::clone(&rig.kernel),
                both,
                revoke,
                case == "goodbye",
            ))
            .await
            .expect("receive the queued RunTool reply");
            assert_eq!(reply.id, 42);
            if revoke {
                assert_eq!(reply.result.unwrap_err().code, ErrorCode::Unauthorized);
            } else {
                assert_eq!(reply.result.unwrap(), accepted);
            }
        }
        "approval" => {
            let reply = call(&both, "respond_approval").await.unwrap();
            assert!(
                matches!(reply, ResponseBody::ToolResult { is_error: true, text } if text.contains("not available through run tool yet"))
            );
            let request = RequestBody::RespondApproval {
                session,
                request: fleet_core::RequestId::new(),
                decision: fleet_core::event::Decision::Cancelled,
            };
            assert_eq!(
                rig.kernel.handle(&both, request).await.unwrap_err().code,
                ErrorCode::Unauthorized
            );
        }
        _ => unreachable!(),
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn keyed_send_checks_writer_adapter_and_revoked_connection() {
    run_tool_refusal("send_write").await;
    run_tool_refusal("send_commit").await;
}

#[tokio::test]
async fn run_tool_refuses_cross_session_evidence() {
    run_tool_refusal("cross").await;
}

#[tokio::test]
async fn run_tool_refuses_ambiguous_caller() {
    run_tool_refusal("ambiguous").await;
}

#[tokio::test]
async fn run_tool_refuses_tree_only_and_credential_only() {
    run_tool_refusal("single").await;
}

#[tokio::test]
async fn run_tool_refuses_stale_authority_after_reopen() {
    run_tool_refusal("stale").await;
}

#[tokio::test]
async fn run_tool_refuses_reopen_at_dispatch() {
    run_tool_refusal("reopen_at_dispatch").await;
}

#[tokio::test]
async fn run_tool_refuses_lost_process_at_dispatch() {
    run_tool_refusal("unbind").await;
}

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
#[tokio::test]
async fn run_tool_refuses_exited_root_at_dispatch() {
    run_tool_refusal("root_exit").await;
}

#[tokio::test]
async fn run_tool_refuses_reopen_before_response() {
    run_tool_refusal("reopen_after_dispatch").await;
}

#[tokio::test]
async fn run_tool_contention_exhausts_then_recovers() {
    run_tool_refusal("contention").await;
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[tokio::test]
async fn mcp_caller_contention_exhausts_then_recovers() {
    run_tool_refusal("mcp_contention").await;
}

#[tokio::test]
async fn run_tool_contention_refuses_revocation() {
    run_tool_refusal("revoke_on_retry").await;
}

#[tokio::test]
async fn run_tool_contention_refuses_replacement_binding() {
    run_tool_refusal("replace_on_retry").await;
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[tokio::test]
async fn mcp_caller_contention_refuses_revocation() {
    run_tool_refusal("mcp_revoke_on_retry").await;
}

#[tokio::test]
async fn run_tool_checks_for_process_exit_after_contention() {
    run_tool_refusal("exit_on_retry").await;
}

#[tokio::test]
async fn run_tool_refuses_revocation_during_unlocked_probe() {
    run_tool_refusal("revoke_during_probe").await;
}

#[cfg(unix)]
#[tokio::test]
async fn run_tool_refuses_revoked_queued_reply() {
    run_tool_refusal("queued").await;
}

#[cfg(unix)]
#[tokio::test]
async fn run_tool_refuses_revoked_goodbye_reply() {
    run_tool_refusal("goodbye").await;
}

#[cfg(unix)]
#[tokio::test]
async fn run_tool_delivers_valid_queued_reply() {
    run_tool_refusal("queued_valid").await;
}

#[tokio::test]
async fn run_tool_caller_cannot_approve_its_own_session() {
    run_tool_refusal("approval").await;
}

#[tokio::test]
async fn run_tool_requires_the_broker_grant_on_an_older_codex_thread() {
    use crate::ctx::{Caller, Evidence, ProcessIdentity, SessionCaller};
    use fleet_protocol::ErrorCode;

    let rig = Rig::new().await;
    let kernel = &rig.kernel;
    let store = &kernel.deps.store;
    let session = rig
        .root_with_harness(HarnessKind::Codex, "fake:chunks=1")
        .await;
    let pid = std::process::id();
    let start_time = fleet_proc::process_start_time(pid).unwrap();
    for granted in [true, false] {
        kernel.sessions.park(session).await.unwrap();
        let mut row = kernel.sessions.get(session).await.unwrap();
        row.native.extra = json!({"dynamic_tools": ["fleet_delegate"]});
        store
            .write(fleet_store::WriteCmd::UpsertSession(row))
            .await
            .unwrap();
        *rig.probe.without_tool_grant.lock() = !granted;
        rig.resume(session).await;
        assert_eq!(kernel.sessions.fleet_tools(session), Some(false));
        let credentials = &kernel.deps.credentials;
        let _binding = credentials.bind_process(pid, start_time, session, PermissionMode::Ask);
        let ctx = RequestCtx {
            caller: Caller::Session(SessionCaller {
                session: Some(session),
                evidence: Evidence::Both,
                harness: Some(ProcessIdentity { pid, start_time }),
            }),
            tool_credential_generation: kernel.sessions.run_tool_generation(session),
            ..RequestCtx::internal()
        };
        let request = RequestBody::RunTool {
            name: "fleet_sessions".into(),
            args: json!({"scope": "tree"}),
        };
        let result = Box::pin(kernel.handle(&ctx, request)).await;
        if granted {
            match result.expect("admit the granted Codex thread") {
                ResponseBody::ToolResult { is_error, .. } => assert!(!is_error),
                other => panic!("expected tool result, got {other:?}"),
            }
        } else {
            assert_eq!(result.unwrap_err().code, ErrorCode::Unauthorized);
        }
    }
    kernel.shutdown().await;
}

#[tokio::test]
async fn run_tool_dispatches_every_allowed_read_tool() {
    use crate::ctx::{Caller, Evidence, ProcessIdentity, SessionCaller};
    use fleet_core::model::PermissionMode::Ask;

    let rig = Rig::new().await;
    let session = rig.root().await;
    let pid = std::process::id();
    let start_time = fleet_proc::process_start_time(pid).unwrap();
    let _binding = rig
        .kernel
        .deps
        .credentials
        .bind_process(pid, start_time, session, Ask);
    let ctx = RequestCtx {
        caller: Caller::Session(SessionCaller {
            evidence: Evidence::Both,
            session: Some(session),
            harness: Some(ProcessIdentity { pid, start_time }),
        }),
        tool_credential_generation: rig.kernel.sessions.run_tool_generation(session),
        ..RequestCtx::internal()
    };
    let child = rig.delegate(session, "fake:chunks=1", "!wait").await;
    for (name, args, field) in [
        ("fleet_sessions", json!({"scope": "tree"}), "sessions"),
        ("fleet_delegates", json!({}), "delegates"),
        (
            "fleet_delegate_output",
            json!({"delegate": child}),
            "delegate",
        ),
        ("fleet_session_usage", json!({}), "recorded_turns"),
        ("fleet_get_base_branch", json!({}), "worktree"),
    ] {
        let request = RequestBody::RunTool {
            name: name.into(),
            args,
        };
        let result = Box::pin(rig.kernel.handle(&ctx, request)).await.unwrap();
        let ResponseBody::ToolResult { is_error, text } = result else {
            panic!("expected a tool result for {name}");
        };
        assert!(!is_error, "{name}: {text}");
        let output: Value = serde_json::from_str(&text).unwrap();
        assert!(output.get(field).is_some(), "{name} did not return {field}");
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_provider_start_is_fenced_until_its_exact_end() {
    use fleet_core::event::{EventKind, Provenance, TurnOutcome};
    use fleet_store::broker_delivery::owner_snapshot;

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let session = rig.root().await;
        let sink = rig.probe.sink(session);
        let provider_turn = TurnId::new();
        sink.emit(EventKind::TurnStarted {
            turn: provider_turn,
            provenance: Provenance::Human,
        })
        .await
        .unwrap();
        rig.wait_state(
            session,
            &SessionState::Running {
                turn: provider_turn,
            },
        )
        .await;
        let inner = rig.inner();
        let read_owner = || async {
            inner
                .deps
                .store
                .read(move |conn| owner_snapshot(conn, session))
                .await
                .unwrap()
                .unwrap()
        };
        let fenced = read_owner().await;
        assert_eq!(fenced.provider_fence, Some(provider_turn.as_uuid()));
        assert!(!fenced.slot_held);
        sink.emit(EventKind::TurnEnded {
            turn: TurnId::new(),
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
        let barrier = rig.kernel.sessions.queue_active_turn_read(session).await;
        assert_eq!(barrier.await.unwrap(), Some(provider_turn));
        assert_eq!(read_owner().await, fenced);

        sink.emit(EventKind::TurnEnded {
            turn: provider_turn,
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
        rig.wait_state(session, &SessionState::Idle).await;
        rig.actor_idle(session).await;
        assert_eq!(read_owner().await.provider_fence, None);
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn provider_turn_end_wakes_queued_peer_mail() {
    use super::state::{Caps, Mail};

    tokio::time::timeout(Duration::from_secs(10), async {
        let rig = Rig::with_policy(quiet(), None, false).await;
        enable_cutover(&rig).await;
        let root = rig
            .root_with_harness(HarnessKind::Acp, "fake:chunks=1")
            .await;
        let peer = rig.root().await;
        let turn = native_start(&rig, root).await;
        let inner = rig.inner();
        let message = "queued peer mail";
        {
            let mut state = inner.state.lock();
            let caps = Caps {
                mail: 1,
                ..Caps::UNBOUNDED
            };
            let mail = || Mail {
                from: peer,
                text: message.into(),
                authority: None,
            };
            state.push_mail(root, mail(), caps).unwrap();
            let blocked = state.push_mail(root, mail(), caps).unwrap_err();
            assert_eq!(blocked.code, "capacity_exceeded");
            inner.interest_changed(&state, root);
        }

        let (mut wake, _release) = inner.gates.mail_spawned.arm(root);
        native_end(&rig, root, turn).await;
        let barrier = rig.kernel.sessions.queue_active_turn_read(root).await;
        barrier.await.unwrap();
        assert!(
            wake.try_recv().is_ok(),
            "provider turn end did not wake queued peer mail"
        );
        wait_for("the queued peer mail arrives", || async {
            rig.user_texts(root)
                .await
                .iter()
                .any(|text| text.contains(message))
                .then_some(())
        })
        .await;
        rig.kernel.shutdown().await;
    })
    .await
    .expect("provider turn and mail delivery exceeded the test bound");
}

fn queue_peer_mail(rig: &Rig, to: SessionId, text: &str) {
    use super::state::Mail;
    let mut state = rig.inner().state.lock();
    state.restore_mail(
        to,
        vec![Mail {
            from: SessionId::new(),
            text: text.into(),
            authority: None,
        }],
    );
    rig.inner().interest_changed(&state, to);
}

async fn mail_step<T>(check: &str, event: impl Future<Output = T>) -> T {
    let result = tokio::time::timeout(Duration::from_secs(120), event).await;
    assert!(result.is_ok(), "{check} within the test bound");
    result.unwrap()
}

#[tokio::test]
async fn a_carrier_leaves_mail_behind_an_open_claim() {
    let rig = Box::pin(mail_step("the mail rig opens", Rig::new())).await;
    let root = mail_step("the recipient opens", rig.root()).await;
    let inner = rig.inner();
    let (taken, _release) = inner.gates.mail_taken.arm(root);
    queue_peer_mail(&rig, root, "first head");
    inner.spawn_mail(root, false);
    mail_step("the head is claimed", taken).await.unwrap();
    queue_peer_mail(&rig, root, "second head");
    Box::pin(mail_step(
        "the carrier turn ends",
        rig.person_writes(root, "carrier"),
    ))
    .await;
    let texts = mail_step("the transcript is available", rig.user_texts(root)).await;
    let has_rider = texts.concat().contains("second head");
    assert!(!has_rider, "the carrier takes no riders");
    mail_step("the mail rig shuts down", rig.kernel.shutdown()).await;
}

#[tokio::test]
async fn admission_keeps_work_when_the_mail_worker_exits() {
    let rig = Box::pin(mail_step("the mail rig opens", Rig::new())).await;
    let (dispatch, mut attempts) = tokio::sync::mpsc::unbounded_channel();
    *rig.probe.dispatch.lock() = Some(dispatch);
    let root = rig.root_with("fake:chunks=1,dispatch_gate=1");
    let root = mail_step("the recipient opens", root).await;
    let inner = rig.inner();
    let (exiting, release) = inner.gates.mail_exiting.arm(root);
    queue_peer_mail(&rig, root, "first head");
    inner.spawn_mail(root, false);
    let first = mail_step("the first head reaches dispatch", attempts.recv()).await;
    let refused = Err(HarnessError::Unsupported("mail"));
    first.unwrap().reply.send(refused).unwrap();
    mail_step("the worker reaches exit", exiting).await.unwrap();
    let (mut spawned, _signal) = inner.gates.mail_spawned.arm(root);
    queue_peer_mail(&rig, root, "admitted head");
    inner.after_idle(root);
    let early = spawned.try_recv().is_ok();
    if !early {
        release.send(()).unwrap();
    }
    let next = tokio::time::timeout(Duration::from_secs(10), attempts.recv()).await;
    let next = next.ok().flatten();
    let admitted = next.as_ref().is_some_and(|attempt| {
        matches!(attempt.input.content.as_slice(), [ContentBlock::Text { text }] if text.contains("admitted head"))
    });
    assert!(!early, "the worker keeps its claim through exit");
    assert!(admitted, "the admitted head dispatches after release");
    next.unwrap().reply.send(Ok(())).unwrap();
    mail_step("the mail rig shuts down", rig.kernel.shutdown()).await;
}

#[tokio::test]
async fn a_busy_refusal_delivers_the_mail_when_the_turn_ends_first() {
    let rig = Box::pin(Rig::with_policy(quiet(), None, false)).await;
    Box::pin(enable_cutover(&rig)).await;
    let (dispatch, mut attempts) = tokio::sync::mpsc::unbounded_channel();
    *rig.probe.dispatch.lock() = Some(dispatch);
    let root =
        Box::pin(rig.root_with_harness(HarnessKind::Acp, "fake:chunks=1,dispatch_gate=1")).await;
    let inner = rig.inner();
    let (taken, send) = inner.gates.mail_taken.arm(root);
    let (exiting, finish) = inner.gates.mail_exiting.arm(root);
    queue_peer_mail(&rig, root, "mail head");
    inner.after_idle(root);
    mail_step("the worker took the head", taken).await.unwrap();
    queue_peer_mail(&rig, root, "mail tail");
    let turn = Box::pin(mail_step(
        "the competing turn starts",
        native_start(&rig, root),
    ))
    .await;
    send.send(()).unwrap();
    let error = mail_step("the first attempt returns", exiting)
        .await
        .unwrap();
    assert_eq!(error, Some(fleet_protocol::error::ErrorCode::Conflict));
    Box::pin(mail_step(
        "the competing turn ends",
        native_end(&rig, root, turn),
    ))
    .await;
    rig.actor_idle(root).await;
    finish.send(()).unwrap();

    for expected in ["mail head", "mail tail"] {
        let attempt = tokio::time::timeout(Duration::from_secs(10), attempts.recv())
            .await
            .ok()
            .flatten();
        assert!(attempt.as_ref().is_some_and(|attempt| {
            matches!(attempt.input.content.as_slice(), [ContentBlock::Text { text }] if text.ends_with(expected))
        }), "expected dispatch of {expected}");
        attempt.unwrap().reply.send(Ok(())).unwrap();
    }
    Box::pin(mail_step("the mail rig shuts down", rig.kernel.shutdown())).await;
}

#[tokio::test]
async fn a_dispatch_refused_before_it_starts_delivers_queued_mail() {
    use crate::sessions::Activity;

    let rig = Box::pin(Rig::new()).await;
    Box::pin(enable_cutover(&rig)).await;
    let (dispatch, mut attempts) = tokio::sync::mpsc::unbounded_channel();
    *rig.probe.dispatch.lock() = Some(dispatch);
    let root = Box::pin(rig.root_with("fake:chunks=1,dispatch_gate=1")).await;
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    let start = Box::pin(sessions.send_turn(&ctx, root, TurnInput::text("starter")));
    let (result, ()) = tokio::join!(start, async {
        let attempt = mail_step("the starter reaches dispatch", attempts.recv())
            .await
            .unwrap();
        assert_eq!(Box::pin(rig.state(root)).await, SessionState::Idle);
        assert_eq!(sessions.activity(root), Activity::Busy);
        queue_peer_mail(&rig, root, "queued mail");
        rig.inner().after_idle(root);
        attempt
            .reply
            .send(Err(HarnessError::Unsupported("start")))
            .unwrap();
    });
    assert!(result.is_err(), "the starter is refused");

    let mail = tokio::time::timeout(Duration::from_secs(10), attempts.recv())
        .await
        .ok()
        .flatten();
    assert!(mail.as_ref().is_some_and(|mail| {
        matches!(mail.input.content.as_slice(), [ContentBlock::Text { text }] if text.ends_with("queued mail"))
    }), "queued mail reaches dispatch");
    mail.unwrap().reply.send(Ok(())).unwrap();
    Box::pin(mail_step("the mail rig shuts down", rig.kernel.shutdown())).await;
}

#[tokio::test]
async fn a_wake_recorded_before_a_dispatch_does_not_resend_at_once_after_an_ambiguous_timeout() {
    for restart in [None, Some(true), Some(false)] {
        Box::pin(check_mail_receipt(restart)).await;
    }
}

async fn check_mail_receipt(restart: Option<bool>) {
    use fleet_protocol::error::ErrorCode::Timeout;
    let (rig, root, mut attempts) = if restart.is_some() {
        let (rig, attempts) = Box::pin(retry_rig(1)).await;
        let root = rig.root_with("fake:dispatch_gate=1").await;
        (rig, root, attempts)
    } else {
        gated_mail_rig().await
    };
    let inner = rig.inner();
    let sample = || inner.state.lock().mail_submission(root);
    let (taken, send) = inner.gates.mail_taken.arm(root);
    let (exiting, finish) = inner.gates.mail_exiting.arm(root);
    queue_peer_mail(&rig, root, "queued mail");
    inner.after_idle(root);
    mail_step("the head is claimed", taken).await.unwrap();
    inner.after_idle(root);
    if restart == Some(true) {
        rig.kernel.sessions.park(root).await.unwrap();
        Box::pin(rig.resume(root)).await;
    }
    drain_broker_events(inner).await;
    let (dispatching, dispatch) = rig.kernel.sessions.dispatch_pause().arm(root);
    send.send(()).unwrap();
    mail_step("the input is ready", dispatching).await.unwrap();
    let committed = inner.state.lock().mail_input_committed(root);
    assert_eq!(committed, restart.is_some());
    dispatch.send(()).unwrap();

    let mut attempt = retry_dispatch(&mut attempts).await;
    if restart == Some(false) {
        let first = sample().unwrap().1;
        let echo = attempt.input.echo_id();
        let refused = Err(HarnessError::AuthorityChanged);
        attempt.reply.send(refused).unwrap();
        attempt = retry_dispatch(&mut attempts).await;
        assert_eq!(attempt.input.echo_id(), echo);
        assert_ne!(sample().unwrap().1, first);
    }
    let pending = sample();
    assert!(pending.is_some());
    assert!(
        matches!(attempt.input.content.as_slice(), [ContentBlock::Text { text }] if text.ends_with("queued mail"))
    );
    Box::pin(accept_mail_input(&rig, root, attempt.input.echo_id())).await;
    let timeout = Err(HarnessError::Timeout("dispatch"));
    attempt.reply.send(timeout).unwrap();
    let verdict = mail_step("mail verdict", exiting).await.unwrap();
    if restart.is_some() {
        let (id, submission, _) = pending.unwrap();
        let sent = Some(super::MailVerdict::Sent);
        assert_eq!(sample(), Some((id, submission, sent)));
        finish.send(()).unwrap();
        Box::pin(rig.kernel.shutdown()).await;
        return;
    }
    assert_eq!(verdict, Some(Timeout));

    let (mut next, _signal) = inner.gates.mail_spawned.arm(root);
    let (finished, _signal) = inner.gates.mail_finished.arm(root);
    finish.send(()).unwrap();
    mail_step("the worker exits", finished).await.unwrap();
    assert!(next.try_recv().is_err(), "the mail waits for a new wake");
    assert_eq!(inner.state.lock().mail[&root].len(), 1);
    Box::pin(rig.kernel.shutdown()).await;
}

async fn gated_mail_rig() -> (
    Rig,
    SessionId,
    tokio::sync::mpsc::UnboundedReceiver<DispatchAttempt>,
) {
    let rig = Box::pin(Rig::new()).await;
    let (dispatch, attempts) = tokio::sync::mpsc::unbounded_channel();
    *rig.probe.dispatch.lock() = Some(dispatch);
    let root = Box::pin(rig.root_with("fake:dispatch_gate=1")).await;
    (rig, root, attempts)
}

async fn accept_mail_input(rig: &Rig, root: SessionId, echo: fleet_core::ItemId) {
    let receipt = HarnessEvent::InputSettled {
        echo,
        item: Some(echo),
    };
    rig.probe.sink(root).send(receipt).await.unwrap();
    let accepted =
        move |db: &rusqlite::Connection| fleet_store::items::input_recorded(db, root, echo);
    let store = &rig.kernel.deps.store;
    Box::pin(wait_for("the recipient accepts the input", || async {
        store.read(accepted).await.unwrap().then_some(())
    }))
    .await;
}

#[tokio::test]
async fn acp_queued_mail_is_consumed_on_provider_acceptance() {
    Box::pin(acp_queued_mail_receipt(true)).await;
}

#[tokio::test]
async fn acp_queued_mail_returns_in_order_on_provider_refusal() {
    Box::pin(acp_queued_mail_receipt(false)).await;
}

async fn acp_queued_mail_receipt(accepted: bool) {
    let (rig, root, mut attempts) = Box::pin(acp_mail_fixture(false)).await;
    let inner = rig.inner();
    let (finished, _signal) = inner.gates.mail_finished.arm(root);
    queue_peer_mail(&rig, root, "head");
    inner.spawn_mail(root, false);
    let attempt = retry_dispatch(&mut attempts).await;
    queue_peer_mail(&rig, root, "tail");
    queue_peer_mail(&rig, root, "middle");
    let echo = attempt.input.echo_id();
    attempt.reply.send(Ok(())).unwrap();
    mail_step("the local enqueue call returns", finished)
        .await
        .unwrap();
    assert_eq!(mail_queue(&rig, root), ["head", "middle", "tail"]);
    assert_eq!(inner.state.lock().mail_submission(root).unwrap().2, None);

    acp_mail_event(&rig, root, mail_receipt(echo, accepted)).await;
    assert!(inner.state.lock().mail_submission(root).is_none());
    assert_eq!(
        mail_queue(&rig, root),
        &["head", "middle", "tail"][usize::from(accepted)..]
    );
    Box::pin(rig.kernel.shutdown()).await;
}

async fn acp_mail_fixture(
    cutover: bool,
) -> (
    Rig,
    SessionId,
    tokio::sync::mpsc::UnboundedReceiver<DispatchAttempt>,
) {
    Box::pin(acp_mail_fixture_with_agent(
        cutover,
        "fake:dispatch_gate=1,local_ack=1",
    ))
    .await
}

async fn acp_mail_fixture_with_agent(
    cutover: bool,
    agent: &str,
) -> (
    Rig,
    SessionId,
    tokio::sync::mpsc::UnboundedReceiver<DispatchAttempt>,
) {
    let rig = Box::pin(Rig::with_policy(
        Limits {
            idle_park_after: Duration::from_hours(1),
            ..quiet()
        },
        None,
        false,
    ))
    .await;
    if cutover {
        Box::pin(enable_cutover(&rig)).await;
    }
    let (dispatch, attempts) = tokio::sync::mpsc::unbounded_channel();
    *rig.probe.dispatch.lock() = Some(dispatch);
    let root = Box::pin(rig.root_with_harness(HarnessKind::Acp, agent)).await;
    (rig, root, attempts)
}

fn mail_receipt(echo: fleet_core::ItemId, accepted: bool) -> HarnessEvent {
    HarnessEvent::InputSettled {
        echo,
        item: accepted.then_some(echo),
    }
}

async fn acp_mail_event(rig: &Rig, root: SessionId, event: HarnessEvent) -> usize {
    use fleet_protocol::event::SubscriptionFilter;

    let events = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    rig.probe.sink(root).send(event).await.unwrap();
    acp_mail_warnings(rig, root, events).await
}

async fn acp_mail_warnings(
    rig: &Rig,
    root: SessionId,
    mut events: crate::bus::Subscription,
) -> usize {
    use fleet_core::event::{EventKind, Notice, Severity};
    use fleet_protocol::event::EventBody;

    rig.probe
        .sink(root)
        .emit(EventKind::Notice {
            notice: Notice {
                severity: Severity::Info,
                code: "after_mail_receipt".into(),
                message: "mail receipt processed".into(),
                limit: None,
                compaction: None,
            },
        })
        .await
        .unwrap();
    let warnings = std::cell::Cell::new(0);
    restart_event(&mut events, |body| {
        if let EventBody::Session { event, .. } = body
            && event.session == root
            && let EventKind::Notice { notice } = &event.kind
        {
            if notice.code == "delivery_unknown" {
                warnings.set(warnings.get() + 1);
            }
            return notice.code == "after_mail_receipt";
        }
        false
    })
    .await;
    warnings.get()
}

async fn enqueue_acp_worker(rig: &Rig, root: SessionId, attempt: DispatchAttempt) -> TurnId {
    let (finished, _signal) = rig.inner().gates.mail_finished.arm(root);
    attempt.reply.send(Ok(())).unwrap();
    mail_step("the mail worker returns", finished)
        .await
        .unwrap();
    acp_mail_event(
        rig,
        root,
        HarnessEvent::Event(fleet_core::EventKind::TurnStarted {
            turn: attempt.turn,
            provenance: fleet_core::event::Provenance::System,
        }),
    )
    .await;
    attempt.turn
}

async fn end_acp_mail_turn(
    rig: &Rig,
    root: SessionId,
    turn: TurnId,
    outcome: fleet_core::event::TurnOutcome,
) {
    acp_mail_event(
        rig,
        root,
        HarnessEvent::Event(fleet_core::EventKind::TurnEnded {
            turn,
            outcome,
            usage: None,
        }),
    )
    .await;
    mail_step(
        "the broker handles the idle wake",
        drain_broker_events(rig.inner()),
    )
    .await;
}

#[tokio::test]
async fn acp_refused_mail_waits_through_its_own_turn_end() {
    use super::state::{Caps, Mail};
    use fleet_core::event::TurnOutcome;

    let (rig, root, mut attempts) = Box::pin(acp_mail_fixture(true)).await;
    let inner = rig.inner();
    queue_peer_mail(&rig, root, "head");
    inner.after_idle(root);
    for retry in [false, true] {
        let attempt = retry_dispatch(&mut attempts).await;
        assert_acp_mail(&attempt, "head");
        let echo = attempt.input.echo_id();
        let turn = enqueue_acp_worker(&rig, root, attempt).await;
        let (mut spawned, _release) = inner.gates.mail_spawned.arm(root);
        assert_eq!(
            acp_mail_event(&rig, root, mail_receipt(echo, false)).await,
            0
        );
        end_acp_mail_turn(
            &rig,
            root,
            turn,
            TurnOutcome::Failed {
                message: "provider refused".into(),
                retryable: false,
            },
        )
        .await;
        assert!(spawned.try_recv().is_err());
        assert!(attempts.try_recv().is_err());
        assert!(inner.state.lock().mail_submission(root).is_none());
        if !retry {
            inner
                .state
                .lock()
                .push_mail(
                    root,
                    Mail {
                        from: SessionId::new(),
                        text: "tail".into(),
                        authority: None,
                    },
                    Caps::UNBOUNDED,
                )
                .unwrap();
            inner.after_idle(root);
        }
    }
    assert_eq!(mail_queue(&rig, root), ["head", "tail"]);
    Box::pin(rig.kernel.shutdown()).await;
}

#[tokio::test]
async fn acp_cancelled_mail_retires_once_and_leaves_the_tail() {
    let (rig, root, mut attempts) = Box::pin(acp_mail_fixture(false)).await;
    queue_peer_mail(&rig, root, "head");
    rig.inner().after_idle(root);
    let first = retry_dispatch(&mut attempts).await;
    let echo = first.input.echo_id();
    queue_peer_mail(&rig, root, "tail");
    let turn = enqueue_acp_worker(&rig, root, first).await;
    Box::pin(rig.kernel.sessions.interrupt(root)).await.unwrap();
    assert_eq!(
        acp_mail_event(
            &rig,
            root,
            HarnessEvent::InputDeliveryUnknown {
                echo,
                cancelled: true
            }
        )
        .await,
        1
    );
    assert_eq!(
        acp_mail_event(
            &rig,
            root,
            HarnessEvent::InputDeliveryUnknown {
                echo,
                cancelled: true
            }
        )
        .await,
        0
    );
    assert_eq!(mail_queue(&rig, root), ["tail"]);
    end_acp_mail_turn(
        &rig,
        root,
        turn,
        fleet_core::event::TurnOutcome::Interrupted,
    )
    .await;
    let attempt = retry_dispatch(&mut attempts).await;
    assert_acp_mail(&attempt, "tail");
    let tail_echo = attempt.input.echo_id();
    enqueue_acp_worker(&rig, root, attempt).await;
    acp_mail_event(&rig, root, mail_receipt(echo, false)).await;
    assert_eq!(
        rig.inner().state.lock().mail_submission(root).unwrap().2,
        None
    );
    acp_mail_event(&rig, root, mail_receipt(tail_echo, true)).await;
    Box::pin(rig.kernel.shutdown()).await;
}

#[tokio::test]
async fn acp_late_worker_cancellation_wakes_the_unsent_tail() {
    Box::pin(acp_late_mail_cancellation(false)).await;
}

#[tokio::test]
async fn acp_late_report_carrier_cancellation_wakes_the_unsent_tail() {
    Box::pin(acp_late_mail_cancellation(true)).await;
}

async fn acp_late_mail_cancellation(carrier: bool) {
    use fleet_core::event::{EventKind, Provenance, TurnOutcome};

    let (rig, root, mut attempts) = Box::pin(acp_mail_fixture(false)).await;
    queue_peer_mail(&rig, root, "head");
    let (turn, echo) = if carrier {
        rig.report(root, SessionId::new());
        let (turn, echo) = tokio::join!(Box::pin(rig.send(root, "read the report")), async {
            let attempt = retry_dispatch(&mut attempts).await;
            assert_eq!(attempt.input.content.len(), 3);
            assert!(
                matches!(&attempt.input.content[1], ContentBlock::Text { text } if text.contains("head"))
            );
            queue_peer_mail(&rig, root, "tail");
            attempt.reply.send(Ok(())).unwrap();
            attempt.input.echo_id()
        });
        acp_mail_event(
            &rig,
            root,
            HarnessEvent::Event(EventKind::TurnStarted {
                turn,
                provenance: Provenance::Human,
            }),
        )
        .await;
        (turn, echo)
    } else {
        rig.inner().after_idle(root);
        let attempt = retry_dispatch(&mut attempts).await;
        assert_acp_mail(&attempt, "head");
        let echo = attempt.input.echo_id();
        queue_peer_mail(&rig, root, "tail");
        (enqueue_acp_worker(&rig, root, attempt).await, echo)
    };
    Box::pin(rig.kernel.sessions.interrupt(root)).await.unwrap();
    assert_eq!(
        acp_mail_event(
            &rig,
            root,
            HarnessEvent::LocalTurnEnd {
                turn,
                outcome: TurnOutcome::Interrupted,
                usage: None,
            },
        )
        .await,
        0
    );
    mail_step(
        "the idle wake reaches the claim",
        drain_broker_events(rig.inner()),
    )
    .await;
    assert!(rig.inner().state.lock().mail_idle_pending(root));
    assert_eq!(mail_queue(&rig, root), ["head", "tail"]);
    assert!(attempts.try_recv().is_err());
    let cancelled = || HarnessEvent::InputDeliveryUnknown {
        echo,
        cancelled: true,
    };
    assert_eq!(acp_mail_event(&rig, root, cancelled()).await, 1);
    assert_eq!(acp_mail_event(&rig, root, cancelled()).await, 0);
    let tail = retry_dispatch(&mut attempts).await;
    assert_acp_mail(&tail, "tail");
    let tail_echo = tail.input.echo_id();
    enqueue_acp_worker(&rig, root, tail).await;
    assert_eq!(
        acp_mail_event(&rig, root, mail_receipt(tail_echo, true)).await,
        0
    );
    assert_eq!(mail_queue(&rig, root), Vec::<String>::new());
    assert!(attempts.try_recv().is_err());
    Box::pin(rig.kernel.shutdown()).await;
}

#[tokio::test]
async fn acp_stop_after_cancelled_mail_invalidates_the_next_worker() {
    for scope in [StopScope::Session, StopScope::Tree] {
        Box::pin(acp_end_after_mail_cancellation(Some(scope))).await;
    }
}

#[tokio::test]
async fn acp_failure_after_cancelled_mail_clears_unrelated_mail() {
    Box::pin(acp_end_after_mail_cancellation(None)).await;
}

async fn acp_end_after_mail_cancellation(stop: Option<StopScope>) {
    use fleet_core::event::TurnOutcome;

    let agent = if stop.is_some() {
        "fake:dispatch_gate=1,local_ack=1"
    } else {
        "fake:dispatch_gate=1,local_ack=1,resume=0"
    };
    let (rig, root, mut attempts) = Box::pin(acp_mail_fixture_with_agent(false, agent)).await;
    let inner = rig.inner();
    let sessions = &rig.kernel.sessions;
    queue_peer_mail(&rig, root, "cancelled head");
    inner.after_idle(root);
    let attempt = retry_dispatch(&mut attempts).await;
    let echo = attempt.input.echo_id();
    let turn = enqueue_acp_worker(&rig, root, attempt).await;
    assert_eq!(
        acp_mail_event(
            &rig,
            root,
            HarnessEvent::InputDeliveryUnknown {
                echo,
                cancelled: true
            }
        )
        .await,
        1
    );
    end_acp_mail_turn(&rig, root, turn, TurnOutcome::Interrupted).await;

    queue_peer_mail(&rig, root, "unrelated mail");
    let (taken, release) = inner.gates.mail_taken.arm(root);
    let (token, worker) = inner.claim_mail_worker(root);
    let mut worker = Box::pin(worker);
    assert!(futures::poll!(worker.as_mut()).is_pending());
    taken.await.unwrap();

    let life = sessions.mail_actor(root).unwrap();
    if let Some(scope) = stop {
        Box::pin(sessions.stop_scoped(root, scope)).await.unwrap();
        assert_eq!(rig.state(root).await, SessionState::Stopped);
    } else {
        rig.probe
            .sink(root)
            .send(HarnessEvent::Exited {
                error: Some("provider failed".into()),
            })
            .await
            .unwrap();
        mail_step(
            "the failed actor exits",
            sessions.mail_actor_ended(root, &life),
        )
        .await;
        assert!(matches!(rig.state(root).await, SessionState::Failed { .. }));
    }
    assert_eq!(mail_queue(&rig, root), Vec::<String>::new());
    assert!(!inner.state.lock().mail_claim_is_current(root, token));
    assert!(!inner.state.lock().mail_waits.contains_key(&root));
    if stop.is_some() {
        Box::pin(rig.resume(root)).await;
    }
    release.send(()).unwrap();
    mail_step("the old worker returns", worker).await;
    assert!(attempts.try_recv().is_err());
    Box::pin(rig.kernel.shutdown()).await;
}

#[tokio::test]
async fn acp_actor_drop_retires_pending_mail_and_preserves_the_tail() {
    use fleet_core::event::TurnOutcome;
    use fleet_protocol::event::{EventBody, SubscriptionFilter};

    let (rig, root, mut attempts) = Box::pin(acp_mail_fixture_with_agent(
        false,
        "fake:dispatch_gate=1,local_ack=1,panic_on_park=1",
    ))
    .await;
    let sessions = &rig.kernel.sessions;
    queue_peer_mail(&rig, root, "head");
    rig.inner().after_idle(root);
    let attempt = retry_dispatch(&mut attempts).await;
    queue_peer_mail(&rig, root, "tail");
    let turn = enqueue_acp_worker(&rig, root, attempt).await;
    acp_mail_event(
        &rig,
        root,
        HarnessEvent::LocalTurnEnd {
            turn,
            outcome: TurnOutcome::Interrupted,
            usage: None,
        },
    )
    .await;
    assert!(rig.inner().state.lock().mail_submission(root).is_some());
    let life = sessions.mail_actor(root).unwrap();
    let mut events = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    mail_step("the actor exits during park", async {
        tokio::select! {
            () = sessions.mail_actor_ended(root, &life) => {},
            result = Box::pin(sessions.park(root)) => assert!(result.is_err()),
        }
    })
    .await;
    restart_event(&mut events, |body| {
        matches!(body, EventBody::Session { event, .. } if event.session == root
            && matches!(&event.kind, fleet_core::EventKind::Notice { notice } if notice.code == "delivery_unknown"))
    }).await;
    mail_step("the actor drops", sessions.mail_actor_ended(root, &life)).await;
    assert!(rig.inner().state.lock().mail_submission(root).is_none());
    assert_eq!(mail_queue(&rig, root), ["tail"]);
    Box::pin(rig.kernel.shutdown()).await;
}

#[tokio::test]
async fn acp_person_send_reopens_after_preflight_or_dispatch_close() {
    Box::pin(acp_send_across_close(false)).await;
}

#[tokio::test]
async fn acp_scheduled_send_reopens_after_preflight_or_dispatch_close() {
    Box::pin(acp_send_across_close(true)).await;
}

async fn acp_send_across_close(scheduled: bool) {
    for preflight in [true, false] {
        let agent = if preflight {
            "fake:dispatch_gate=1,close_at_preflight=1"
        } else {
            "fake:dispatch_gate=1"
        };
        let (rig, root, mut attempts) = Box::pin(acp_mail_fixture_with_agent(false, agent)).await;
        let sessions = &rig.kernel.sessions;
        let previous = sessions.mail_actor(root).unwrap();
        let send = async {
            if !scheduled {
                return Box::pin(rig.send(root, "person input")).await;
            }
            let reserved = TurnId::new();
            let sent = Box::pin(sessions.send_turn_scheduled(
                &RequestCtx::internal(),
                root,
                TurnInput::text("person input"),
                &fleet_protocol::request::SendOptions::default(),
                fleet_core::event::Provenance::Human,
                reserved,
                None,
            ))
            .await
            .unwrap();
            assert_eq!(sent, reserved);
            sent
        };
        let (turn, reopened) = tokio::join!(send, async {
            if !preflight {
                let first = retry_dispatch(&mut attempts).await;
                first
                    .reply
                    .send(Err(HarnessError::Closed.not_dispatched()))
                    .unwrap();
                let sink = rig.probe.sink(root);
                assert!(sink.try_send(HarnessEvent::Exited { error: None }));
            }
            let retry = retry_dispatch(&mut attempts).await;
            assert_ne!(sessions.mail_actor(root).unwrap(), previous);
            assert_acp_mail(&retry, "person input");
            retry.reply.send(Ok(())).unwrap();
            retry.turn
        });
        assert_eq!(turn, reopened);
        rig.turn_ended(root, turn).await;
        assert!(attempts.try_recv().is_err());
        Box::pin(rig.kernel.shutdown()).await;
    }
}

#[tokio::test]
async fn acp_pre_enqueue_close_keeps_unsent_mail_without_a_warning() {
    use fleet_protocol::event::SubscriptionFilter;

    let (rig, root, mut attempts) = Box::pin(acp_mail_fixture(false)).await;
    queue_peer_mail(&rig, root, "head");
    rig.inner().after_idle(root);
    let attempt = retry_dispatch(&mut attempts).await;
    let (exiting, release) = rig.inner().gates.mail_exiting.arm(root);
    let (finished, _signal) = rig.inner().gates.mail_finished.arm(root);
    let events = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    attempt
        .reply
        .send(Err(HarnessError::Closed.not_dispatched()))
        .unwrap();
    assert_eq!(
        mail_step("the adapter refuses before enqueue", exiting)
            .await
            .unwrap(),
        Some(fleet_protocol::ErrorCode::Unavailable)
    );
    release.send(()).unwrap();
    mail_step("the mail worker returns", finished)
        .await
        .unwrap();
    assert_eq!(acp_mail_warnings(&rig, root, events).await, 0);
    assert_eq!(mail_queue(&rig, root), ["head"]);
    assert!(rig.inner().state.lock().mail_submission(root).is_none());

    rig.inner().after_idle(root);
    let attempt = retry_dispatch(&mut attempts).await;
    assert_acp_mail(&attempt, "head");
    let echo = attempt.input.echo_id();
    enqueue_acp_worker(&rig, root, attempt).await;
    acp_mail_event(&rig, root, mail_receipt(echo, true)).await;
    Box::pin(rig.kernel.shutdown()).await;
}

#[tokio::test]
async fn acp_mail_receipt_before_enqueue_return_is_latched_once() {
    let (rig, root, mut attempts) = Box::pin(acp_mail_fixture(false)).await;
    queue_peer_mail(&rig, root, "head");
    rig.inner().after_idle(root);
    let attempt = retry_dispatch(&mut attempts).await;
    let echo = attempt.input.echo_id();
    acp_mail_event(&rig, root, mail_receipt(fleet_core::ItemId::new(), false)).await;
    assert_eq!(
        rig.inner().state.lock().mail_submission(root).unwrap().2,
        None
    );
    acp_mail_event(&rig, root, mail_receipt(echo, true)).await;
    acp_mail_event(&rig, root, mail_receipt(echo, false)).await;
    assert_eq!(mail_queue(&rig, root), ["head"]);
    enqueue_acp_worker(&rig, root, attempt).await;
    acp_mail_event(&rig, root, mail_receipt(echo, false)).await;
    assert_eq!(mail_queue(&rig, root), Vec::<String>::new());
    Box::pin(rig.kernel.shutdown()).await;
}

fn assert_acp_mail(attempt: &DispatchAttempt, expected: &str) {
    assert!(
        matches!(attempt.input.content.as_slice(), [ContentBlock::Text { text }] if text.ends_with(expected))
    );
}

#[tokio::test]
async fn acp_mail_exit_reopens_with_only_the_unsent_tail() {
    for transport_loss in [false, true] {
        Box::pin(acp_mail_worker_exit(transport_loss)).await;
    }
}

async fn acp_mail_worker_exit(transport_loss: bool) {
    let (rig, root, mut attempts) = Box::pin(acp_mail_fixture(false)).await;
    queue_peer_mail(&rig, root, "head");
    rig.inner().after_idle(root);
    let attempt = retry_dispatch(&mut attempts).await;
    let echo = attempt.input.echo_id();
    queue_peer_mail(&rig, root, "tail");
    enqueue_acp_worker(&rig, root, attempt).await;
    Box::pin(reopen_after_acp_mail_exit(
        &rig,
        root,
        &mut attempts,
        transport_loss.then_some(echo),
    ))
    .await;
    Box::pin(rig.kernel.shutdown()).await;
}

async fn reopen_after_acp_mail_exit(
    rig: &Rig,
    root: SessionId,
    attempts: &mut tokio::sync::mpsc::UnboundedReceiver<DispatchAttempt>,
    transport_loss: Option<fleet_core::ItemId>,
) {
    use fleet_core::EventKind;
    use fleet_protocol::event::{EventBody, SubscriptionFilter};

    let sessions = &rig.kernel.sessions;
    let life = sessions.mail_actor(root).unwrap();
    let mut events = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let sink = rig.probe.sink(root);
    if let Some(echo) = transport_loss {
        sink.send(HarnessEvent::InputDeliveryUnknown {
            echo,
            cancelled: false,
        })
        .await
        .unwrap();
    }
    sink.send(HarnessEvent::Exited {
        error: Some("transport lost".into()),
    })
    .await
    .unwrap();
    let warnings = std::cell::Cell::new(0);
    restart_event(&mut events, |body| {
        if let EventBody::Session { event, .. } = body && event.session == root {
            if matches!(&event.kind, EventKind::Notice { notice } if notice.code == "delivery_unknown") {
                warnings.set(warnings.get() + 1);
            }
            return matches!(event.kind, EventKind::State { state: SessionState::Parked });
        }
        false
    }).await;
    assert_eq!(warnings.get(), 1);
    mail_step(
        "the old actor exits",
        sessions.mail_actor_ended(root, &life),
    )
    .await;
    assert_eq!(rig.state(root).await, SessionState::Parked);
    assert_eq!(mail_queue(rig, root), ["tail"]);
    assert!(rig.inner().state.lock().mail_submission(root).is_none());

    Box::pin(rig.resume(root)).await;
    rig.inner().after_idle(root);
    let attempt = retry_dispatch(attempts).await;
    assert_acp_mail(&attempt, "tail");
    let echo = attempt.input.echo_id();
    enqueue_acp_worker(rig, root, attempt).await;
    acp_mail_event(rig, root, mail_receipt(echo, true)).await;
    assert_eq!(mail_queue(rig, root), Vec::<String>::new());
}

#[tokio::test]
async fn acp_report_carrier_settles_mail_independently_of_the_report() {
    for receipt in [Some(true), Some(false), None] {
        Box::pin(acp_report_carrier_receipt(receipt)).await;
    }
}

async fn acp_report_carrier_receipt(receipt: Option<bool>) {
    use fleet_core::event::{EventKind, Provenance};
    use fleet_store::broker_delivery::generation;

    let (rig, parent, mut attempts) = Box::pin(acp_mail_fixture(true)).await;
    let child = rig.root().await;
    let report = commit_test_report(rig.inner(), parent, child).await;
    rig.report(parent, child);
    queue_peer_mail(&rig, parent, "rider");
    let (turn, echo) = tokio::join!(Box::pin(rig.send(parent, "read the report")), async {
        let attempt = retry_dispatch(&mut attempts).await;
        assert!(attempt.input.content.iter().any(|block| {
            matches!(block, ContentBlock::Text { text } if text.contains("rider"))
        }));
        queue_peer_mail(&rig, parent, "tail");
        attempt.reply.send(Ok(())).unwrap();
        attempt.input.echo_id()
    });

    let store = &rig.kernel.deps.store;
    let accepted_by =
        move |conn: &rusqlite::Connection| Ok(generation(conn, report)?.unwrap().accepted_by);
    let operation = store.read(accepted_by).await.unwrap().unwrap();
    let accepted = accepted_test_report(store, report).await.unwrap();
    assert_eq!(accepted.reports, [report]);
    assert_eq!(accepted.target.turn, turn);
    assert_eq!(mail_queue(&rig, parent), ["rider", "tail"]);
    assert_eq!(
        rig.inner().state.lock().mail_submission(parent).unwrap().2,
        None
    );
    acp_mail_event(
        &rig,
        parent,
        HarnessEvent::Event(EventKind::TurnStarted {
            turn,
            provenance: Provenance::Human,
        }),
    )
    .await;

    if let Some(accepted) = receipt {
        assert_eq!(
            acp_mail_event(&rig, parent, mail_receipt(echo, accepted)).await,
            0
        );
        assert_eq!(
            mail_queue(&rig, parent),
            &["rider", "tail"][usize::from(accepted)..]
        );
        assert!(rig.inner().state.lock().mail_submission(parent).is_none());
    } else {
        Box::pin(reopen_after_acp_mail_exit(
            &rig,
            parent,
            &mut attempts,
            None,
        ))
        .await;
    }
    assert_eq!(store.read(accepted_by).await.unwrap(), Some(operation));
    assert!(!rig.queued(parent).contains(&child));
    Box::pin(rig.kernel.shutdown()).await;
}

#[tokio::test]
async fn a_carrier_with_an_ambiguous_dispatch_keeps_the_head_unsent_wake() {
    let (rig, root, mut attempts) = gated_mail_rig().await;
    let inner = rig.inner();
    queue_peer_mail(&rig, root, "rider");
    let (mut worker, _signal) = inner.gates.mail_spawned.arm(root);
    let ctx = RequestCtx::internal();
    let sessions = &rig.kernel.sessions;
    let send = sessions.send_turn(&ctx, root, TurnInput::text("carrier"));
    let (result, ()) = tokio::join!(Box::pin(send), async {
        let attempt = retry_dispatch(&mut attempts).await;
        assert_eq!(attempt.input.content.len(), 2);
        assert_eq!(Box::pin(rig.state(root)).await, SessionState::Idle);
        inner.after_idle(root);
        Box::pin(accept_mail_input(&rig, root, attempt.input.echo_id())).await;
        attempt
            .reply
            .send(Err(HarnessError::Timeout("dispatch")))
            .unwrap();
    });
    assert_eq!(
        result.unwrap_err().code,
        fleet_protocol::error::ErrorCode::Timeout
    );
    assert!(worker.try_recv().is_err(), "the rider waits for a new wake");
    assert_eq!(inner.state.lock().mail[&root][0].text, "rider");
    Box::pin(rig.kernel.shutdown()).await;
}

#[tokio::test]
async fn a_store_write_failure_after_a_carrier_ack_consumes_the_claim() {
    let (rig, mut attempts) = Box::pin(retry_rig(1)).await;
    let root = Box::pin(rig.root_with("fake:chunks=1,dispatch_gate=1")).await;
    let db = rusqlite::Connection::open(&rig.kernel.deps.paths.db).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_dispatch_phase BEFORE UPDATE ON broker_delivery_turn_owners
         WHEN NEW.phase = 'running' AND OLD.phase <> NEW.phase
         BEGIN SELECT RAISE(ABORT, 'synthetic dispatch write failure'); END;",
    )
    .unwrap();
    let sessions = &rig.kernel.sessions;
    let ctx = RequestCtx::internal();
    queue_peer_mail(&rig, root, "rider");
    let (_taken, _hold) = rig.inner().gates.mail_taken.arm(root);
    let send = sessions.send_turn(&ctx, root, TurnInput::text("carrier"));
    let (result, ()) = tokio::join!(Box::pin(send), async {
        let attempt = retry_dispatch(&mut attempts).await;
        assert_eq!(attempt.input.content.len(), 2);
        attempt.reply.send(Ok(())).unwrap();
    });
    assert!(result.is_err(), "the store write failed");
    let queue = mail_queue(&rig, root);
    assert!(queue.is_empty(), "the acknowledged rider left the queue");
    Box::pin(rig.kernel.shutdown()).await;
}

#[tokio::test]
async fn an_abandoned_cold_turn_restores_mail_by_its_own_token() {
    let rig = Box::pin(Rig::new()).await;
    let root = Box::pin(rig.root()).await;
    let sessions = &rig.kernel.sessions;
    let inner = rig.inner();
    Box::pin(sessions.park(root)).await.unwrap();
    let child = SessionId::new();
    rig.report(root, child);
    queue_peer_mail(&rig, root, "first");
    sessions.reopen_first_turn().arm(root);
    let (parked, retry) = sessions.reopen_gate().arm(root);
    let ctx = RequestCtx::internal();
    let send = sessions.send_turn(&ctx, root, TurnInput::text("abandoned"));
    let (result, ()) = tokio::join!(Box::pin(send), async {
        mail_step("the retry parks", parked).await.unwrap();
        let report_life = || {
            let st = inner.state.lock();
            st.notices.get(&root).map(|batch| batch.life)
        };
        let life = report_life();
        assert!(inner.state.lock().notices[&root].delivering);
        queue_peer_mail(&rig, root, "second");
        Box::pin(rig.resume(root)).await;
        assert_ne!(report_life(), life);
        retry.send(()).unwrap();
    });
    assert!(result.is_err(), "the competing reopen wins");
    let queue = mail_queue(&rig, root);
    assert_eq!(queue, ["first", "second"], "mail returns in order");
    assert!(!rig.queued(root).contains(&child));
    Box::pin(rig.kernel.shutdown()).await;
}

fn mail_queue(rig: &Rig, root: SessionId) -> Vec<String> {
    let st = rig.inner().state.lock();
    st.mail.get(&root).map_or_else(Vec::new, |queue| {
        queue.iter().map(|mail| mail.text.clone()).collect()
    })
}

async fn worker_dispatch(
    worker: std::pin::Pin<&mut impl Future<Output = ()>>,
    attempts: &mut tokio::sync::mpsc::UnboundedReceiver<DispatchAttempt>,
) -> DispatchAttempt {
    tokio::select! {
        attempt = retry_dispatch(attempts) => attempt,
        () = worker => panic!("the worker reaches dispatch"),
    }
}

fn prepare_mail_carrier(rig: &Rig, root: SessionId) -> crate::sessions::PreparedTurn {
    let input = TurnInput::text("carrier");
    let from = crate::sessions::TurnFrom::Person;
    rig.inner()
        .prepare_turn(root, input, from, PermissionMode::Ask)
}

#[tokio::test]
async fn the_caps_hold_with_a_worker_claim_and_a_carrier_claim() {
    use super::state::{Caps, Mail};
    let (rig, worker_root, mut attempts) = gated_mail_rig().await;
    let inner = rig.inner();
    let caps = Caps {
        mail: 3,
        budget: 3,
        ..Caps::UNBOUNDED
    };
    for root in [worker_root, Box::pin(rig.root()).await] {
        let mail = |text: &str| Mail {
            from: root,
            text: text.into(),
            authority: None,
        };
        let uses_worker = root == worker_root;
        let claimed = 1 + usize::from(!uses_worker);
        if !uses_worker {
            queue_peer_mail(&rig, root, "b");
        }
        queue_peer_mail(&rig, root, "a");
        let carrier = (!uses_worker).then(|| prepare_mail_carrier(&rig, root).claim.unwrap());
        let mut worker = uses_worker.then(|| Box::pin(inner.claim_mail_worker(root).1));
        let attempt = match &mut worker {
            Some(worker) => Some(worker_dispatch(worker.as_mut(), &mut attempts).await),
            None => None,
        };
        let count = Caps {
            mail: claimed + 2,
            ..Caps::UNBOUNDED
        };
        let bytes = Caps {
            budget: count.mail as u64,
            ..Caps::UNBOUNDED
        };
        {
            let mut st = inner.state.lock();
            st.push_mail(root, mail("c"), caps).unwrap();
            let before = st.mail[&root].iter().map(|mail| mail.text.as_str());
            assert!(before.eq(["a", "b"][..claimed].iter().copied().chain(["c"])));
            st.restore_mail(root, vec![mail("x")]);
            for limit in [count, bytes] {
                let error = st.push_mail(root, mail("x"), limit).err();
                assert_eq!(error.map(|error| error.code), Some("capacity_exceeded"));
            }
        }
        let queue = mail_queue(&rig, root);
        let expected = [&["a", "b"][..claimed], &["x", "c"]].concat();
        assert_eq!(queue, expected, "put-back follows the prefix");
        drop(worker);
        if let Some(carrier) = carrier {
            carrier.commit();
        }
        assert_eq!(mail_queue(&rig, root), ["x", "c"]);
        inner.state.lock().push_mail(root, mail("x"), caps).unwrap();
        finish_gated_mail(&rig, root, attempt).await;
    }
    Box::pin(rig.kernel.shutdown()).await;
}

#[tokio::test]
async fn a_dropped_worker_on_each_side_of_may_send_settles_the_claim() {
    let (rig, after_send, mut attempts) = gated_mail_rig().await;
    let inner = rig.inner();
    for root in [Box::pin(rig.root()).await, after_send] {
        let may_send = root == after_send;
        queue_peer_mail(&rig, root, "tail");
        queue_peer_mail(&rig, root, "head");
        let (token, worker) = inner.claim_mail_worker(root);
        let mut worker = Box::pin(worker);
        let attempt = if may_send {
            Some(worker_dispatch(worker.as_mut(), &mut attempts).await)
        } else {
            let (mut taken, _hold) = inner.gates.mail_taken.arm(root);
            assert!(futures::poll!(worker.as_mut()).is_pending());
            assert!(taken.try_recv().is_ok());
            None
        };
        inner.after_idle(root);
        let (mut spawned, _signal) = inner.gates.mail_spawned.arm(root);
        let (_taken, release) = inner.gates.mail_taken.arm(root);
        let output = rig.home.join(format!("worker-drop-{may_send}"));
        let subscriber = tracing_subscriber::fmt()
            .with_writer(std::fs::File::create(&output).unwrap())
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(subscriber, || drop(worker));

        assert!(!inner.state.lock().mail_claim_is_current(root, token));
        let queue = mail_queue(&rig, root);
        let expected = &["head", "tail"][usize::from(may_send)..];
        assert_eq!(queue, expected, "the queue reflects the send boundary");
        assert!(spawned.try_recv().is_ok());
        let warnings = std::fs::read_to_string(output).unwrap();
        let count = warnings.matches("queued mail delivery is unknown").count();
        assert_eq!(count, usize::from(may_send));
        finish_gated_mail(&rig, root, attempt).await;
        drop(release);
    }
    Box::pin(rig.kernel.shutdown()).await;
}

async fn finish_gated_mail(rig: &Rig, root: SessionId, attempt: Option<DispatchAttempt>) {
    if let Some(attempt) = attempt {
        let refusal = Err(HarnessError::Unsupported("mail"));
        attempt.reply.send(refusal).unwrap();
    }
    Box::pin(rig.kernel.sessions.stop(root)).await.unwrap();
}

#[tokio::test]
async fn a_mail_enqueued_during_a_turnless_open_is_delivered() {
    let (rig, mut attempts) = Box::pin(retry_rig(1)).await;
    let root = Box::pin(rig.root_with("fake:dispatch_gate=1")).await;
    let sessions = &rig.kernel.sessions;
    Box::pin(sessions.stop(root)).await.unwrap();
    let gate = sessions.starting_gate();
    let (starting, start) = gate.arm(root);
    let (mut spawned, _signal) = rig.inner().gates.mail_spawned.arm(root);
    tokio::join!(Box::pin(rig.resume(root)), async {
        mail_step("the open starts", starting).await.unwrap();
        let (written, publish) = gate.arm(root);
        start.send(()).unwrap();
        mail_step("the Idle row is visible", written).await.unwrap();
        assert_eq!(Box::pin(rig.state(root)).await, SessionState::Idle);
        assert_eq!(sessions.activity(root), crate::sessions::Activity::Settling);
        queue_peer_mail(&rig, root, "queued mail");
        rig.inner().after_idle(root);
        publish.send(()).unwrap();
    });
    assert!(spawned.try_recv().is_ok(), "the open admits queued mail");
    let attempt = retry_dispatch(&mut attempts).await;
    assert!(
        matches!(attempt.input.content.as_slice(), [ContentBlock::Text { text }] if text.ends_with("queued mail"))
    );
    attempt.reply.send(Ok(())).unwrap();
    Box::pin(rig.kernel.shutdown()).await;
}

#[tokio::test]
async fn a_stop_and_resume_before_the_worker_runs_sends_nothing() {
    let rig = Box::pin(mail_step("the mail rig opens", Rig::new())).await;
    let (dispatch, mut attempts) = tokio::sync::mpsc::unbounded_channel();
    *rig.probe.dispatch.lock() = Some(dispatch);
    let root = Box::pin(rig.root_with("fake:chunks=1,dispatch_gate=1")).await;
    let inner = rig.inner();
    let (checked, release) = inner.gates.mail_taken.arm(root);
    let (finished, _signal) = inner.gates.mail_finished.arm(root);
    queue_peer_mail(&rig, root, "mail before stop");
    inner.after_idle(root);
    mail_step("the worker checked its claim", checked)
        .await
        .unwrap();
    Box::pin(rig.kernel.sessions.stop(root)).await.unwrap();
    Box::pin(rig.resume(root)).await;
    release.send(()).unwrap();

    let dispatched = mail_step("the worker exits or dispatches", async {
        tokio::select! {
            biased;
            attempt = attempts.recv() => attempt.is_some(),
            result = finished => {
                result.unwrap();
                false
            }
        }
    })
    .await;
    assert!(!dispatched, "stopped mail reached dispatch");
    Box::pin(mail_step("the mail rig shuts down", rig.kernel.shutdown())).await;
}

#[tokio::test]
async fn a_turn_after_shutdown_opens_no_mail_claim() {
    use crate::sessions::TurnFrom;

    let rig = Box::pin(mail_step("the mail rig opens", Rig::new())).await;
    let root = Box::pin(rig.root()).await;
    queue_peer_mail(&rig, root, "held mail");
    rig.kernel.deps.shutdown.cancel();

    let prepared = rig.inner().prepare_turn(
        root,
        TurnInput::text("carrier"),
        TurnFrom::Agent { top_level: true },
        PermissionMode::Ask,
    );
    assert!(
        prepared.claim.is_none(),
        "the carrier acquired a mail claim"
    );
    assert!(
        matches!(prepared.input.content.as_slice(), [ContentBlock::Text { text }] if text == "carrier")
    );
    assert_eq!(rig.inner().state.lock().mail[&root].len(), 1);
    Box::pin(mail_step("the mail rig shuts down", rig.kernel.shutdown())).await;
}

#[tokio::test]
async fn a_carrier_claim_cancels_the_mail_timer() {
    for carrier in [true, false] {
        let (rig, root, mut attempts) = Box::pin(gated_mail_rig()).await;
        let inner = rig.inner();
        let (finished, _signal) = inner.gates.mail_finished.arm(root);
        let (timer_exited, _signal) = inner.gates.mail_timer_exited.arm(root);
        queue_peer_mail(&rig, root, "!wait");
        inner.spawn_mail(root, false);
        let attempt = retry_dispatch(&mut attempts).await;
        queue_peer_mail(&rig, root, "rider");
        attempt.reply.send(Ok(())).unwrap();
        mail_step("the worker exits", finished).await.unwrap();
        assert!(
            has_mail_timer(&rig, root),
            "a waiting message arms the mail timer"
        );
        let claim = if carrier {
            prepare_mail_carrier(&rig, root).claim
        } else {
            queue_peer_mail(&rig, root, "restored rider");
            None
        };
        let exited = tokio::time::timeout(Duration::from_secs(5), timer_exited).await;
        assert!(matches!(exited, Ok(Ok(()))), "the mail timer exits");
        if carrier {
            claim.unwrap().restore_after_unknown_dispatch();
        }
        Box::pin(rig.kernel.shutdown()).await;
    }
}

#[tokio::test]
async fn an_empty_mail_queue_releases_broker_interest() {
    let (rig, root, mut attempts) = Box::pin(mail_timer_rig()).await;
    let inner = rig.inner();
    let (finished, _signal) = inner.gates.mail_finished.arm(root);
    queue_peer_mail(&rig, root, "!wait");
    inner.spawn_mail(root, false);
    let first = retry_dispatch(&mut attempts).await;
    queue_peer_mail(&rig, root, "!wait");
    first.reply.send(Ok(())).unwrap();
    mail_step("the worker exits", finished).await.unwrap();
    assert!(
        has_mail_timer(&rig, root),
        "a waiting message arms the mail timer"
    );

    let (finished, _signal) = inner.gates.mail_finished.arm(root);
    inner.gates.skip_mail_turn_end.arm(root);
    let end = rig.end_person_send_turn(root, first.turn);
    Box::pin(mail_step("the sent turn ends", end)).await;
    let last = retry_dispatch(&mut attempts).await;
    last.reply.send(Ok(())).unwrap();
    mail_step("the worker exits", finished).await.unwrap();
    assert!(
        !has_mail_timer(&rig, root),
        "an empty mail queue clears the timer"
    );
    assert!(
        !inner.interest.contains(root),
        "an empty mail queue releases broker interest"
    );
    Box::pin(rig.kernel.shutdown()).await;
}

#[tokio::test]
async fn queued_mail_moves_after_a_sent_turn_ends_without_a_wake() {
    Box::pin(mail_moves_without_wake(false, false)).await;
}

#[tokio::test]
async fn the_mail_timer_starts_on_the_actor_that_sent_the_head() {
    Box::pin(mail_moves_without_wake(true, true)).await;
}

#[tokio::test]
async fn the_mail_timer_keeps_its_actor_during_a_refused_close() {
    let rig = Box::pin(Rig::new()).await;
    let refusal = rig.probe.close_refusal.get_or_init(Arc::default);
    let root = Box::pin(rig.root()).await;
    let sessions = &rig.kernel.sessions;
    let actor = sessions.mail_actor(root).unwrap();
    let (closing, release) = rig.probe.close_without_exit.arm(root);
    *refusal.lock() = Some(root);
    let check = async {
        mail_step("the close starts", closing).await.unwrap();
        let same = sessions.mail_actor(root).as_ref() == Some(&actor);
        release.send(()).unwrap();
        same
    };
    let (park, same) = tokio::join!(Box::pin(sessions.park(root)), check);
    assert!(park.is_err(), "the harness refuses the close");
    assert!(same, "a closing actor keeps its generation");
    Box::pin(rig.kernel.shutdown()).await;
}

#[tokio::test]
async fn the_mail_timer_exits_when_its_actor_parks_during_a_read() {
    let (rig, root, mut attempts) = Box::pin(mail_timer_rig()).await;
    let inner = rig.inner();
    let (reading, _hold) = inner.gates.mail_timer_read.arm(root);
    let (exited, _signal) = inner.gates.mail_timer_exited.arm(root);
    let (finished, _signal) = inner.gates.mail_finished.arm(root);
    queue_peer_mail(&rig, root, "!wait");
    inner.spawn_mail(root, false);
    let first = retry_dispatch(&mut attempts).await;
    queue_peer_mail(&rig, root, "next head");
    first.reply.send(Ok(())).unwrap();
    mail_step("the worker exits", finished).await.unwrap();
    inner.gates.skip_mail_turn_end.arm(root);
    let end = rig.end_person_send_turn(root, first.turn);
    Box::pin(mail_step("the sent turn ends", end)).await;
    mail_step("the timer checks the fence", reading)
        .await
        .unwrap();
    assert!(has_mail_timer(&rig, root), "the mail timer is active");
    let sessions = &rig.kernel.sessions;
    let actor = sessions.mail_actor(root).unwrap();
    let wakes = Arc::new(TimerWakes(AtomicUsize::new(0)));
    let waker = std::task::Waker::from(Arc::clone(&wakes));
    let mut ended = std::pin::pin!(sessions.mail_actor_ended(root, &actor));
    let status = ended
        .as_mut()
        .poll(&mut std::task::Context::from_waker(&waker));
    assert!(status.is_pending(), "the timer waits for its actor");
    let other = Box::pin(mail_step("another actor opens", rig.root())).await;
    assert!(sessions.is_live(other), "the other actor is live");
    let count = wakes.0.load(Ordering::Relaxed);
    assert_eq!(count, 0, "another actor does not wake the mail timer");
    let park = rig.kernel.sessions.park(root);
    Box::pin(mail_step("the actor parks", park)).await.unwrap();
    let exit = tokio::time::timeout(Duration::from_secs(5), exited).await;
    assert!(matches!(exit, Ok(Ok(()))), "the mail timer exits on park");
    assert!(!has_mail_timer(&rig, root), "park clears the mail wait");
    assert_eq!(mail_queue(&rig, root), ["next head"]);
    let count = wakes.0.load(Ordering::Relaxed);
    assert_eq!(count, 1, "the actor park wakes its mail timer once");
    Box::pin(mail_step("the mail rig shuts down", rig.kernel.shutdown())).await;
}

struct TimerWakes(AtomicUsize);

impl std::task::Wake for TimerWakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn has_mail_timer(rig: &Rig, root: SessionId) -> bool {
    rig.inner().state.lock().mail_waits.contains_key(&root)
}

async fn mail_timer_rig() -> (
    Rig,
    SessionId,
    tokio::sync::mpsc::UnboundedReceiver<DispatchAttempt>,
) {
    let rig = Box::pin(mail_step("the mail rig opens", Rig::new())).await;
    let (dispatch, attempts) = tokio::sync::mpsc::unbounded_channel();
    *rig.probe.dispatch.lock() = Some(dispatch);
    mail_step("cutover starts", enable_cutover(&rig)).await;
    let root = rig.root_with("fake:chunks=1,steer=1,dispatch_gate=1");
    let root = mail_step("the recipient opens", root).await;
    (rig, root, attempts)
}

#[tokio::test]
async fn next_turn_rechecks_the_senders_guard_before_dispatch() {
    for writer in [false, true] {
        Box::pin(recheck_held_sender(writer)).await;
    }
}

async fn recheck_held_sender(writer: bool) {
    use crate::ctx::{Caller, Evidence, HoldPolicy, SessionCaller};
    use fleet_core::event::EventKind;
    use fleet_protocol::event::{EventBody, SubscriptionFilter};
    use std::sync::atomic::AtomicBool;

    let rig = Box::pin(Rig::new()).await;
    if writer {
        enable_cutover(&rig).await;
    }
    let (dispatch, mut attempts) = tokio::sync::mpsc::unbounded_channel();
    *rig.probe.dispatch.lock() = Some(dispatch);
    let root = rig.root_with("fake:chunks=1,steer=1,dispatch_gate=1").await;
    let mut events = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let mut sender = RequestCtx::internal();
    sender.caller = Caller::Session(SessionCaller {
        session: Some(rig.root().await),
        harness: None,
        evidence: Evidence::Credential,
    });
    let allowed = Arc::new(AtomicBool::new(true));
    let check = Arc::clone(&allowed);
    let sessions = &rig.kernel.sessions;
    let (active, ()) = tokio::join!(rig.send(root, "!wait"), async {
        let start = retry_dispatch(&mut attempts).await;
        start.reply.send(Ok(())).unwrap();
    });
    restart_event(&mut events, |body| {
        matches!(body, EventBody::Session { event, .. }
            if matches!(event.kind, EventKind::TurnStarted { turn, .. } if turn == active))
    })
    .await;
    let (turn, held) = sessions
        .submit_send(
            &sender,
            root,
            TurnInput::text("must not run"),
            fleet_protocol::request::SendOptions::default(),
            Some(Arc::new(move || {
                let allowed = check.load(Ordering::Acquire);
                Box::pin(async move {
                    if allowed {
                        Ok(())
                    } else {
                        Err(crate::ServiceError::new(
                            fleet_protocol::ErrorCode::Unauthorized,
                            "sender narrowed",
                        ))
                    }
                })
            })),
            (HoldPolicy::NextTurn, None),
        )
        .await
        .unwrap();
    assert!(held);
    let mut person = RequestCtx::internal();
    person.caller = Caller::Person;
    let (later, held) = sessions
        .submit_send(
            &person,
            root,
            TurnInput::text("continue"),
            fleet_protocol::request::SendOptions::default(),
            None,
            (HoldPolicy::NextTurn, None),
        )
        .await
        .unwrap();
    assert!(held);
    sessions
        .steer(root, TurnInput::text("finish"))
        .await
        .unwrap();
    let attempt = retry_dispatch(&mut attempts).await;
    assert_eq!(attempt.turn, turn);
    allowed.store(false, Ordering::Release);
    let refused = Err(HarnessError::AuthorityChanged);
    attempt.reply.send(refused).unwrap();
    let next = retry_dispatch(&mut attempts).await;
    assert_eq!(next.turn, later);
    next.reply.send(Ok(())).unwrap();
    restart_event(&mut events, |body| {
        matches!(body, EventBody::Session { event, .. }
            if matches!(&event.kind, EventKind::ItemUpserted { item }
                if item.turn == Some(turn) && matches!(&item.body, ItemBody::Notice(notice) if notice.code == "held_turn_not_sent")))
    }).await;
    restart_event(&mut events, |body| {
        matches!(body, EventBody::Session { event, .. } if match &event.kind {
            EventKind::TurnStarted { turn, .. } => *turn == later,
            EventKind::ItemUpserted { item } if item.turn == Some(later) => {
                assert!(!matches!(&item.body, ItemBody::Notice(notice) if notice.code == "held_turn_not_sent"));
                false
            }
            _ => false,
        })
    }).await;
    assert!(!rig.user_texts(root).await.concat().contains("must not run"));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn next_turn_peer_mail_skips_steering_and_dispatches_after_completion() {
    for with_carrier in [false, true] {
        Box::pin(check_next_turn_mail(with_carrier)).await;
    }
}

async fn check_next_turn_mail(with_carrier: bool) {
    use crate::ctx::{Caller, HoldPolicy};
    use fleet_core::event::EventKind;
    use fleet_protocol::event::{EventBody, SubscriptionFilter};

    let (rig, root, mut attempts) = Box::pin(mail_timer_rig()).await;
    let peer = rig.root().await;
    let mut events = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let (active, ()) = tokio::join!(rig.send(root, "!wait"), async {
        retry_dispatch(&mut attempts)
            .await
            .reply
            .send(Ok(()))
            .unwrap();
    });
    restart_event(&mut events, |body| {
        matches!(body, EventBody::Session { event, .. }
            if matches!(event.kind, EventKind::TurnStarted { turn, .. } if turn == active))
    })
    .await;
    let receipt = rig
        .tool(
            peer,
            "fleet_send_message",
            json!({
                "to": root, "message": "later", "next_turn": true
            }),
        )
        .await;
    assert_eq!(receipt["delivery"], "queued");
    assert_eq!(mail_queue(&rig, root), ["later"]);
    assert!(attempts.try_recv().is_err());
    let carrier = if with_carrier {
        rig.inner().gates.skip_mail_turn_end.arm(root);
        let mut person = RequestCtx::internal();
        person.caller = Caller::Person;
        let (turn, held) = rig
            .kernel
            .sessions
            .submit_send(
                &person,
                root,
                TurnInput::text("carrier"),
                fleet_protocol::request::SendOptions::default(),
                None,
                (HoldPolicy::NextTurn, None),
            )
            .await
            .unwrap();
        assert!(held);
        Some(turn)
    } else {
        None
    };
    let finish = rig
        .tool(
            peer,
            "fleet_send_message",
            json!({
                "to": root, "message": "finish"
            }),
        )
        .await;
    assert_eq!(finish["delivery"], "steered");
    let next = retry_dispatch(&mut attempts).await;
    assert_ne!(next.turn, active);
    let message = format!("[message from agent session {peer}]\nlater");
    if let Some(turn) = carrier {
        assert_eq!(next.turn, turn);
        assert!(matches!(next.input.content.as_slice(),
            [ContentBlock::Text { text }, ContentBlock::Text { text: own }]
                if text.trim_end() == message && own == "carrier"));
    } else {
        assert_eq!(next.input, TurnInput::text(message));
    }
    next.reply.send(Ok(())).unwrap();
    rig.kernel.shutdown().await;
}

async fn mail_moves_without_wake(skip_event: bool, restart: bool) {
    let (rig, root, mut attempts) = Box::pin(mail_timer_rig()).await;
    let sessions = &rig.kernel.sessions;
    let previous = sessions.mail_actor(root);
    if restart {
        use fleet_core::Change::{Keep, Set};
        let settings = sessions.update_settings(root, Set("fake-deep".into()), Keep, None, None);
        Box::pin(settings).await.unwrap();
    }
    let inner = rig.inner();
    queue_peer_mail(&rig, root, "!wait");
    inner.spawn_mail(root, false);
    let first = retry_dispatch(&mut attempts).await;
    queue_peer_mail(&rig, root, "next head");
    first.reply.send(Ok(())).unwrap();
    wait_for("the first head is consumed", || async {
        let state = inner.state.lock();
        (state.mail.get(&root)?.front()?.text == "next head").then_some(())
    })
    .await;
    if restart {
        let actor = sessions.mail_actor(root);
        let state = inner.state.lock();
        let timer_actor = state.mail_waits.get(&root).map(|(life, _)| life);
        assert!(
            actor != previous && timer_actor == actor.as_ref(),
            "the replacement actor owns the mail timer"
        );
    }
    let check = if skip_event {
        inner.gates.skip_mail_turn_end.arm(root);
        "the timer starts the next head"
    } else {
        inner.gates.skip_mail_end_wake.arm(root);
        "the next head dispatches"
    };
    let end = rig.end_person_send_turn(root, first.turn);
    Box::pin(mail_step("the sent turn ends", end)).await;
    let next = tokio::time::timeout(Duration::from_secs(10), attempts.recv()).await;
    assert!(matches!(next, Ok(Some(_))), "{check}");
    next.unwrap().unwrap().reply.send(Ok(())).unwrap();
    mail_step("the mail rig shuts down", rig.kernel.shutdown()).await;
}

#[tokio::test]
async fn cutover_restart_clears_only_the_provider_turn_with_cessation_proof() {
    use fleet_core::event::{EventKind, Provenance};
    use fleet_store::broker_delivery::{DispatchTransport, TransportProcess, owner_snapshot};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let ended = rig.root().await;
        let missing = rig.root().await;
        let surviving = rig.root().await;
        let ended_turn = TurnId::new();
        let missing_turn = TurnId::new();
        let surviving_turn = TurnId::new();
        let process = TransportProcess { pid: 51, start_time: 12 };
        for (session, turn) in [(ended, ended_turn), (missing, missing_turn), (surviving, surviving_turn)] {
            rig.probe
                .sink(session)
                .emit(EventKind::TurnStarted {
                    turn,
                    provenance: Provenance::Human,
                })
                .await
                .unwrap();
            rig.wait_state(session, &SessionState::Running { turn })
                .await;
        }
        let crash = TempDir::new().unwrap();
        let paths = Paths::new(crash.path());
        {
            let db = rusqlite::Connection::open_with_flags(
                Paths::new(&rig.home).db,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            db.execute("VACUUM INTO ?1", [paths.db.to_str().unwrap()])
                .unwrap();
            let copy = rusqlite::Connection::open(&paths.db).unwrap();
            assert_eq!(
                copy.execute(
                    "UPDATE broker_delivery_owner_operations SET outcome = 'provider_started'
                 WHERE session_id = ?1 AND kind = 'provider_fence'",
                    [missing.as_bytes()],
                )
                .unwrap(),
                1
            );
            assert_eq!(copy.execute(
                "UPDATE broker_delivery_owner_operations SET outcome = json_set(outcome, '$.transport', json(?2))
                 WHERE session_id = ?1 AND kind = 'provider_fence' AND json_valid(outcome)",
                rusqlite::params![surviving.as_uuid(), serde_json::to_string(&DispatchTransport::Process(process)).unwrap()],
            ).unwrap(), 1);
        }
        let sweep = fleet_proc::SweepReport {
            survivors: vec![fleet_proc::OrphanRecord {
                pid: process.pid, pgid: process.pid, start_time: Some(process.start_time),
                label: "test provider".into(), program: String::new(), spawned_at: 0,
            }],
            gone: [(process.pid, process.start_time + 1)].into_iter().collect(),
            ..fleet_proc::SweepReport::default()
        };
        let instance = crate::server::InstanceLock::acquire(&paths).await.unwrap();
        let kernel = Kernel::open_after_sweep(
            paths,
            DaemonConfig {
                vault_keys: crate::secrets::sealed::VaultKeys::Ephemeral,
                limits: rig.limits.into(),
                ..DaemonConfig::default()
            },
            DriverRegistry::new().with(Arc::new(ControlledFake::default())),
            Supervisor::new(),
            crate::endpoints::RoutingConfig::default(),
            &sweep,
            &instance,
        )
        .await
        .unwrap();
        let (proved, unproved, survivor) = kernel
            .deps
            .store
            .read(move |conn| {
                Ok((
                    owner_snapshot(conn, ended)?.unwrap(),
                    owner_snapshot(conn, missing)?.unwrap(),
                    owner_snapshot(conn, surviving)?.unwrap(),
                ))
            })
            .await
            .unwrap();
        assert_eq!(unproved.provider_fence, Some(missing_turn.as_uuid()));
        assert_eq!(survivor.provider_fence, Some(surviving_turn.as_uuid()));
        assert_eq!(
            proved.provider_fence, None,
            "the instance fence proves the recorded in-process turn ended"
        );
        assert!(proved.turn.is_none() && unproved.turn.is_none() && survivor.turn.is_none());
        assert!(!proved.slot_held && !unproved.slot_held && !survivor.slot_held);
        kernel.shutdown().await;
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_report_steer_waits_for_the_exact_provider_end() {
    use fleet_core::ItemId;
    use fleet_core::event::{
        EventKind, Item, Provenance, ToolCall, ToolKind, ToolStatus, TurnOutcome,
    };
    use fleet_store::broker_delivery::steer;

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let mut steers = rig.probe.gate_report_steers();
        let (transport, mut sends) = tokio::sync::mpsc::unbounded_channel();
        *rig.probe.dispatch.lock() = Some(transport);
        let parent = rig
            .root_with("fake:chunks=1,steer=1,dispatch_gate=1,report_steer_gate=1")
            .await;
        let child = rig.root().await;
        let sink = rig.probe.sink(parent);
        let provider = TurnId::new();
        sink.emit(EventKind::TurnStarted {
            turn: provider,
            provenance: Provenance::Human,
        })
        .await
        .unwrap();
        rig.wait_state(parent, &SessionState::Running { turn: provider })
            .await;
        sink.emit(EventKind::ItemUpserted {
            item: Item {
                created_at: None,
                source: None,
                id: ItemId::new(),
                turn: Some(provider),
                body: ItemBody::ToolCall(ToolCall {
                    name: fleet_core::event::NATIVE_WAIT_TOOL.into(),
                    kind: ToolKind::Other,
                    title: "wait".into(),
                    input: Value::Null,
                    status: ToolStatus::Running,
                    output: None,
                    output_blob: None,
                }),
                native_id: None,
                parent: None,
                order: None,
            },
        })
        .await
        .unwrap();
        wait_for("the provider turn's native wait", || async {
            rig.kernel.sessions.in_native_wait(parent).then_some(())
        })
        .await;

        let inner = rig.inner();
        let store = &inner.deps.store;
        let report = commit_test_report(inner, parent, child).await;
        rig.report(parent, child);
        let emit_end = |turn| sink.emit(EventKind::TurnEnded {
            turn,
            outcome: TurnOutcome::Completed,
            usage: None,
        });
        for wrong_end in [None, Some(TurnId::new())] {
            if let Some(wrong_end) = wrong_end {
                emit_end(wrong_end).await.unwrap();
                let barrier = rig.kernel.sessions.queue_active_turn_read(parent).await;
                assert_eq!(barrier.await.unwrap(), Some(provider));
            }
            let outcome = tokio::select! {
                attempt = steers.recv() => panic!("provider turn received a report steer: {}", attempt.unwrap().turn),
                outcome = inner.deliver_now(parent) => outcome,
            };
            assert_eq!(outcome, Some(Delivery::Later));
            assert_eq!(rig.queued(parent), [child]);
            assert_eq!(accepted_test_report(store, report).await, None);
            assert_eq!(
                store.read(|conn| steer::pending(conn, None, 10)).await.unwrap(),
                [] as [(steer::Identity, steer::Pending); 0]
            );
            assert!(sends.try_recv().is_err());
        }

        rig.set_notice_quiet(0).await;
        emit_end(provider).await.unwrap();
        let dispatched = tokio::time::timeout(Duration::from_secs(5), sends.recv())
            .await
            .expect("the exact provider End wakes the due report without another trigger")
            .unwrap();
        let acceptance = accepted_test_report(store, report).await.unwrap();
        assert_eq!(acceptance.target.turn, dispatched.turn);
        assert_ne!(acceptance.target.turn, provider);
        assert_eq!(acceptance.target.steer, None);
        assert_eq!(acceptance.reports, [report]);
        dispatched.reply.send(Ok(())).unwrap();
        rig.turn_ended(parent, dispatched.turn).await;
        rig.actor_idle(parent).await;
        assert_eq!(inner.deliver_now(parent).await, None);
        assert_eq!(rig.user_texts(parent).await.len(), 1);
        assert!(sends.try_recv().is_err());
        assert!(steers.try_recv().is_err());
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_provider_start_after_submission_claim_blocks_transport() {
    use fleet_core::event::{EventKind, Provenance, TurnOutcome};
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let (transport, mut sends) = tokio::sync::mpsc::unbounded_channel();
        *rig.probe.dispatch.lock() = Some(transport);
        let session = rig.root_with("fake:dispatch_gate=1").await;
        let kernel = Arc::clone(&rig.kernel);
        let send = tokio::spawn(async move {
            kernel
                .sessions
                .send_turn(
                    &RequestCtx::internal(),
                    session,
                    TurnInput::text("fenced input"),
                )
                .await
        });
        let attempt = sends.recv().await.unwrap();
        let provider = TurnId::new();
        let inner = rig.inner();
        let read_owner = || async {
            inner
                .deps
                .store
                .read(move |conn| owner_snapshot(conn, session))
                .await
                .unwrap()
                .unwrap()
        };
        let submitting = read_owner().await;
        assert_eq!(submitting.phase, OwnerPhase::Submitting);
        assert_eq!(submitting.turn.unwrap().turn, attempt.turn);
        let sink = rig.probe.sink(session);
        sink.emit(EventKind::TurnStarted {
            turn: provider,
            provenance: Provenance::Human,
        })
        .await
        .unwrap();
        wait_for("the provider collision is fenced", || async {
            (read_owner().await.provider_fence == Some(provider.as_uuid())).then_some(())
        })
        .await;
        assert_eq!(read_owner().await.turn, submitting.turn);
        attempt.reply.send(Ok(())).unwrap();
        let error = send.await.unwrap().unwrap_err();
        assert!(error.not_sent, "{error}");
        assert_eq!(read_owner().await.phase, OwnerPhase::Idle);
        assert_eq!(rig.user_texts(session).await, [] as [String; 0]);
        assert!(sends.try_recv().is_err());
        sink.emit(EventKind::TurnEnded {
            turn: provider,
            outcome: TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
        wait_for("the exact provider fence is cleared", || async {
            read_owner().await.provider_fence.is_none().then_some(())
        })
        .await;
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_charged_send_timeout_holds_the_slot_until_confirmed_end() {
    use fleet_core::event::{EventKind, TurnOutcome};
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        enable_cutover(&rig).await;
        let inner = rig.inner();
        let (transport, mut sends) = tokio::sync::mpsc::unbounded_channel();
        *rig.probe.dispatch.lock() = Some(transport);
        let host = rig.kernel.broker.tool_host(parent);
        let launched = tokio::spawn(async move {
            host.call(
                ToolCallCtx::default(),
                "fleet_delegate",
                json!({"agent": "fake:dispatch_gate=1", "prompt": "charged input"}),
            )
            .await
        });
        let first = sends.recv().await.unwrap();
        let child = *inner.state.lock().runs.keys().next().unwrap();
        first
            .reply
            .send(Err(HarnessError::Timeout("dispatch")))
            .unwrap();
        let launched = launched.await.unwrap();
        assert!(
            !launched.is_error,
            "the committed delegate remains available for stop"
        );
        let snapshot = inner
            .deps
            .store
            .read(move |conn| owner_snapshot(conn, child))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.phase, OwnerPhase::Unresolved);
        assert_eq!(snapshot.turn.unwrap().turn, first.turn);
        assert!(snapshot.slot_held);
        assert_eq!(rig.kernel.broker.tree_stats(parent).active, 1);

        let error = rig
            .kernel
            .sessions
            .send_turn(&RequestCtx::internal(), child, TurnInput::text("too soon"))
            .await
            .unwrap_err();
        assert_eq!(error.code, fleet_protocol::error::ErrorCode::Conflict);
        assert!(error.message.contains("receiver_busy"), "{error}");
        assert!(error.message.contains("delivery is unknown"), "{error}");
        assert!(
            error.message.contains("stop") && error.message.contains("confirmed end"),
            "{error}"
        );
        assert!(
            sends.try_recv().is_err(),
            "the refusal reached no transport"
        );

        let (settled, release) = inner.gates.settlement_published.arm(child);
        rig.probe
            .sink(child)
            .emit(EventKind::TurnEnded {
                turn: first.turn,
                outcome: TurnOutcome::Completed,
                usage: None,
            })
            .await
            .unwrap();
        settled.await.unwrap();
        assert_eq!(rig.kernel.broker.tree_stats(parent).active, 0);
        release.send(()).unwrap();
        rig.actor_idle(child).await;
        let ctx = RequestCtx::internal();
        let send = rig
            .kernel
            .sessions
            .send_turn(&ctx, child, TurnInput::text("after proof"));
        let (sent, attempt) = tokio::join!(send, async {
            let attempt = sends.recv().await.unwrap();
            attempt.reply.send(Ok(())).unwrap();
            attempt.turn
        });
        assert_eq!(sent.unwrap(), attempt);
        assert!(
            sends.try_recv().is_err(),
            "there is exactly one successor send"
        );
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

async fn time_out_person_send(
    rig: &Rig,
    child: SessionId,
    sends: &mut tokio::sync::mpsc::UnboundedReceiver<DispatchAttempt>,
) -> TurnId {
    let ctx = RequestCtx::internal();
    let (result, turn) = tokio::join!(
        rig.kernel
            .sessions
            .send_turn(&ctx, child, TurnInput::text("person input")),
        async {
            let attempt = sends.recv().await.unwrap();
            attempt
                .reply
                .send(Err(HarnessError::Timeout("dispatch")))
                .unwrap();
            attempt.turn
        },
    );
    assert_eq!(
        result.unwrap_err().code,
        fleet_protocol::error::ErrorCode::Timeout
    );
    rig.actor_idle(child).await;
    turn
}

async fn drain_broker_events(inner: &Inner) {
    let (ack, drained) = tokio::sync::oneshot::channel();
    inner.events.send(super::HookEvent::Barrier(ack)).unwrap();
    drained.await.unwrap();
}

#[tokio::test]
async fn cutover_followup_waits_for_the_exact_uncharged_delegate_end_or_stop() {
    use fleet_core::event::{EventKind, TurnOutcome};
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    for stop in [false, true] {
        Box::pin(tokio::time::timeout(WAIT, async {
            let rig = Rig::new().await;
            let (root, child, mut sends) = live_followup_fixture(&rig).await;
            let timed_out = time_out_person_send(&rig, child, &mut sends).await;
            let inner = rig.inner();
            let snapshot = || {
                inner
                    .deps
                    .store
                    .read(move |conn| owner_snapshot(conn, child))
            };
            let held = snapshot().await.unwrap().unwrap();
            assert_eq!(held.phase, OwnerPhase::Unresolved);
            assert_eq!(held.turn.unwrap().turn, timed_out);
            assert!(!held.slot_held);
            let queued = rig
                .tool(
                    root,
                    "fleet_delegate_message",
                    json!({
                        "delegate": child, "message": "wait for the person",
                    }),
                )
                .await;
            assert_eq!(queued["generation"], 2);
            assert_eq!(queued["status"], "queued");
            assert_eq!(rig.kernel.broker.tree_stats(root).running, 0);
            assert!(sends.try_recv().is_err());

            if stop {
                rig.kernel.sessions.stop(child).await.unwrap();
                rig.wait_state(child, &SessionState::Stopped).await;
                drain_broker_events(inner).await;
                assert!(snapshot().await.unwrap().unwrap().turn.is_none());
                wait_for("stop cancels the held follow-up", || async {
                    (rig.kernel.broker.tree_stats(root).active == 0).then_some(())
                })
                .await;
            } else {
                let sink = rig.probe.sink(child);
                sink.emit(EventKind::TurnStarted {
                    turn: timed_out,
                    provenance: fleet_core::event::Provenance::Human,
                })
                .await
                .unwrap();
                rig.wait_state(child, &SessionState::Running { turn: timed_out })
                    .await;
                assert_eq!(rig.kernel.broker.tree_stats(root).running, 0);
                sink.emit(EventKind::TurnEnded {
                    turn: timed_out,
                    outcome: TurnOutcome::Completed,
                    usage: None,
                })
                .await
                .unwrap();
                let sent = sends.recv().await.unwrap();
                assert_ne!(sent.turn, timed_out);
                assert!(
                    matches!(sent.input.content.as_slice(), [ContentBlock::Text { text }]
                    if text == "wait for the person")
                );
                sent.reply.send(Ok(())).unwrap();
                rig.turn_ended(child, sent.turn).await;
                wait_for("the follow-up's settlement", || async {
                    let rec = record(&rig, root, child).await;
                    (rec.generation == 2 && rec.status == DelegationStatus::Completed).then_some(())
                })
                .await;
            }
            assert!(sends.try_recv().is_err(), "no duplicate follow-up");
            rig.kernel.shutdown().await;
        }))
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn cutover_checkpointed_uncharged_end_without_start_releases_held_followup() {
    use fleet_core::event::{EventKind, TurnOutcome};
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let (root, child, mut sends) = live_followup_fixture(&rig).await;
        let timed_out = time_out_person_send(&rig, child, &mut sends).await;
        let inner = rig.inner();
        let snapshot = || {
            inner
                .deps
                .store
                .read(move |conn| owner_snapshot(conn, child))
        };
        let held = snapshot().await.unwrap().unwrap();
        assert_eq!(held.phase, OwnerPhase::Unresolved);
        assert_eq!(held.turn.unwrap().turn, timed_out);
        assert!(!held.slot_held);
        let checkpoint = inner
            .deps
            .store
            .read(move |conn| {
                Ok(conn.query_row(
                    "SELECT turn_id = ?2 FROM session_history_pending WHERE session_id = ?1",
                    rusqlite::params![child.as_uuid(), timed_out.as_uuid()],
                    |row| row.get::<_, bool>(0),
                )?)
            })
            .await
            .unwrap();
        assert!(
            checkpoint,
            "the timed-out send owns the native history checkpoint"
        );
        let queued = rig
            .tool(
                root,
                "fleet_delegate_message",
                json!({
                    "delegate": child, "message": "follow only the exact end",
                }),
            )
            .await;
        assert_eq!(queued["generation"], 2);
        assert_eq!(queued["status"], "queued");
        assert_eq!(rig.kernel.broker.tree_stats(root).running, 0);
        assert!(sends.try_recv().is_err());
        rig.probe
            .sink(child)
            .emit(EventKind::TurnEnded {
                turn: timed_out,
                outcome: TurnOutcome::Completed,
                usage: None,
            })
            .await
            .unwrap();
        let sent = sends
            .recv()
            .await
            .expect("the exact End wakes the follow-up");
        assert_ne!(sent.turn, timed_out);
        assert!(
            matches!(sent.input.content.as_slice(), [ContentBlock::Text { text }]
            if text == "follow only the exact end")
        );
        sent.reply.send(Ok(())).unwrap();
        rig.turn_ended(child, sent.turn).await;
        wait_for("the exact follow-up settles", || async {
            let rec = record(&rig, root, child).await;
            (rec.generation == 2 && rec.status == DelegationStatus::Completed).then_some(())
        })
        .await;
        assert!(sends.try_recv().is_err());
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_ordinary_start_protocol_error_does_not_block_the_next_send() {
    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let (transport, mut sends) = tokio::sync::mpsc::unbounded_channel();
        *rig.probe.dispatch.lock() = Some(transport);
        let session = rig.root_with("fake:dispatch_gate=1").await;
        let ctx = RequestCtx::internal();
        let (failed, old) = tokio::join!(
            rig.kernel
                .sessions
                .send_turn(&ctx, session, TurnInput::text("an ambiguous error")),
            async {
                let sent = sends.recv().await.unwrap();
                sent.reply
                    .send(Err(HarnessError::Protocol("synthetic start error".into())))
                    .unwrap();
                sent.turn
            },
        );
        assert!(
            failed
                .unwrap_err()
                .message
                .contains("synthetic start error")
        );
        rig.actor_idle(session).await;
        let send = rig
            .kernel
            .sessions
            .send_turn(&ctx, session, TurnInput::text("the next input"));
        tokio::pin!(send);
        let delivered = tokio::select! {
            sent = sends.recv() => sent.unwrap(),
            early = &mut send => panic!("the next send never reached the transport: {early:?}"),
        };
        assert_ne!(delivered.turn, old);
        assert!(
            matches!(delivered.input.content.as_slice(), [ContentBlock::Text { text }]
            if text == "the next input")
        );
        delivered.reply.send(Ok(())).unwrap();
        assert_eq!(send.await.unwrap(), delivered.turn);
        rig.turn_ended(session, delivered.turn).await;
        assert!(sends.try_recv().is_err());
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_restart_notifies_the_sender_once_for_a_held_followup() {
    use fleet_core::event::ItemBody;
    use fleet_store::broker_delivery::{GenerationId, GenerationState, generation};

    Box::pin(tokio::time::timeout(WAIT, async {
        let mut rig = Rig::new().await;
        let (root, child, mut sends) = live_followup_fixture(&rig).await;
        time_out_person_send(&rig, child, &mut sends).await;
        let queued = rig
            .tool(
                root,
                "fleet_delegate_message",
                json!({"delegate": child, "message": "never replay this follow-up"}),
            )
            .await;
        assert_eq!(queued["status"], "queued");
        assert_eq!(rig.kernel.broker.tree_stats(root).running, 0);
        let key = GenerationId {
            parent: root,
            child,
            generation: 2,
        };
        let mut notice_id = None;
        for _ in 0..2 {
            rig.restart().await;
            let (notices, generation) = rig
                .kernel
                .deps
                .store
                .read(move |conn| {
                    let notices =
                        fleet_store::items::page(conn, root, &fleet_store::Page::default())?
                            .rows
                            .into_iter()
                            .filter_map(|row| match row.item.body {
                                ItemBody::Notice(notice)
                                    if notice.code == "followup_requires_new_request" =>
                                {
                                    Some((row.item.id, notice.message))
                                }
                                _ => None,
                            })
                            .collect::<Vec<_>>();
                    Ok((notices, generation(conn, key)?))
                })
                .await
                .unwrap();
            assert_eq!(
                notices.len(),
                1,
                "the sender needs exactly one durable notice"
            );
            let (id, message) = &notices[0];
            assert_eq!(queued["followup_id"], json!(id.as_uuid()));
            assert!(message.contains(&child.to_string()));
            assert!(message.contains(&id.as_uuid().to_string()));
            assert!(!message.contains("never replay this follow-up"));
            assert_eq!(*notice_id.get_or_insert(*id), *id);
            assert!(
                generation.as_ref().is_none_or(|row| {
                    row.reservation.is_none() && !row.report && row.state != GenerationState::Active
                }),
                "the held follow-up cannot leave an admission or a report: {generation:?}"
            );
            assert_eq!(rig.kernel.broker.tree_stats(root).running, 0);
            assert!(
                sends.try_recv().is_err(),
                "the held prompt was not dispatched"
            );
        }
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_parked_unknown_send_requires_an_exact_end_or_person_stop() {
    use fleet_protocol::error::ErrorCode;
    use fleet_protocol::request::{RequestBody, SendOptions, SendTurnIfBusy};
    use fleet_protocol::response::ResponseBody;
    use fleet_store::broker_delivery::{Acceptance, InputConditions, InputTarget, cutover};
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    tokio::time::timeout(WAIT, Box::pin(async {
        let rig = Rig::new().await;
        let (root, child, mut sends) = live_followup_fixture(&rig).await;
        let turn = time_out_person_send(&rig, child, &mut sends).await;
        let store = &rig.kernel.deps.store;
        let snapshot = || store.read(move |conn| owner_snapshot(conn, child));
        let unresolved = snapshot().await.unwrap().unwrap();
        assert_eq!(unresolved.phase, OwnerPhase::Unresolved);
        assert_eq!(unresolved.turn.unwrap().turn, turn);
        assert!(!unresolved.slot_held);
        rig.probe.sink(child).send(HarnessEvent::UnconfirmedExit { error: None }).await.unwrap();
        rig.wait_state(child, &SessionState::Parked).await;
        wait_for("the parked actor to unregister", || async {
            (!rig.kernel.sessions.is_live(child)).then_some(())
        }).await;
        let mut ctx = RequestCtx::internal();
        ctx.caller = crate::ctx::Caller::Person;
        let resume = |id| rig.kernel.handle(&ctx, RequestBody::ResumeSession {
            id, scope: StopScope::Session,
        });
        let fenced = resume(child).await.unwrap_err();
        assert_eq!(fenced.code, ErrorCode::Conflict);
        assert!(fenced.not_sent);
        assert!(fenced.message.contains("whether the last message in this session was delivered"));
        assert!(fenced.message.contains("Check the transcript before sending it again"));
        assert!(fenced.message.contains("stop this session, then resume it"));
        // A delivered turn without a confirmed end says nothing about a second send.
        let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
        let phase = "UPDATE broker_delivery_turn_owners SET phase = ?1 WHERE session_id = ?2";
        assert_eq!(db.execute(phase, rusqlite::params!["running", child.as_uuid()]).unwrap(), 1);
        let running = resume(child).await.unwrap_err();
        assert_eq!(running.code, ErrorCode::Conflict);
        assert!(running.message.contains("can't confirm that the previous turn"));
        assert!(running.message.contains("stop this session, then resume it"));
        assert!(!running.message.contains("sending it again"));
        assert_eq!(db.execute(phase, rusqlite::params!["unresolved", child.as_uuid()]).unwrap(), 1);
        let send = || RequestBody::SendTurn {
            session: child,
            input: TurnInput::text("first input after clearing the stale turn"),
            options: SendOptions::default(),
            if_busy: SendTurnIfBusy::Queue,
            source_label: None,
        };
        let rejected = tokio::select! {
            result = rig.kernel.handle(&ctx, send()) => result.unwrap_err(),
            dispatched = sends.recv() => panic!("put a prompt into an unresolved native route: {dispatched:?}"),
        };
        assert_eq!(rejected.code, ErrorCode::Conflict);
        assert_eq!(rejected.message, "receiver_busy");
        assert_eq!(snapshot().await.unwrap(), Some(unresolved));
        assert_eq!(rig.kernel.broker.tree_stats(root).active, 0);
        assert!(matches!(rig.kernel.handle(&ctx, RequestBody::StopSession { id: child, scope: StopScope::Session }).await.unwrap(), ResponseBody::Ok));
        let released = snapshot().await.unwrap().unwrap();
        assert_eq!(released.phase, OwnerPhase::Idle);
        assert!(released.turn.is_none() && !released.slot_held);
        let (result, sent) = tokio::join!(rig.kernel.handle(&ctx, send()), async {
            let sent = sends.recv().await.unwrap();
            assert!(matches!(sent.input.content.as_slice(), [ContentBlock::Text { text }]
                if text == "first input after clearing the stale turn"));
            sent.reply.send(Ok(())).unwrap();
            sent.turn
        });
        assert_ne!(sent, turn);
        assert!(matches!(result.unwrap(), ResponseBody::TurnStarted { turn } if turn == sent));
        rig.turn_ended(child, sent).await;
        assert!(sends.try_recv().is_err());

        let parked = rig.root().await;
        rig.kernel.sessions.park(parked).await.unwrap();
        let input = Acceptance {
            parent: parked,
            target: InputTarget { turn: TurnId::new(), steer: None },
            input: TurnInput::text("accepted but not submitted"),
            reports: Vec::new(),
        };
        assert_eq!(cutover::commit_owned_input(
            store, uuid::Uuid::now_v7(), input, retry_owner(&rig, parked).await.key,
            InputConditions::default(), || true,
        ).await, cutover::InputCommit::Committed);
        let unsent = resume(parked).await.unwrap_err();
        assert_eq!(unsent.code, ErrorCode::Conflict);
        assert!(unsent.not_sent);
        assert!(unsent.message.contains("Try resuming this session again shortly"));
        assert!(unsent.message.contains("restart the Fleet daemon"));
        assert!(!unsent.message.contains("stop this session"));
        rig.kernel.shutdown().await;
    })).await.unwrap();
}

#[tokio::test]
async fn cutover_person_can_supersede_an_uncharged_delegate_timeout() {
    use fleet_core::event::{EventKind, TurnOutcome};
    use fleet_protocol::event::{EventBody, SubscriptionFilter};
    use fleet_store::broker_delivery::owner_snapshot;

    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let (root, child, mut sends) = live_followup_fixture(&rig).await;
        let mut events = rig.kernel.bus().subscribe(SubscriptionFilter::default(), None).unwrap();
        let first = time_out_person_send(&rig, child, &mut sends).await;
        restart_event(&mut events, |body| matches!(body, EventBody::Session { event, .. }
            if event.session == child && matches!(&event.kind, EventKind::Notice { notice }
                if notice.code == "delivery_unknown" && notice.message.contains("delivery is unknown")))).await;
        let queued = rig.tool(root, "fleet_delegate_message", json!({
            "delegate": child, "message": "follow the newest person turn",
        })).await;
        assert_eq!(queued["generation"], 2);
        assert_eq!(queued["status"], "queued");
        assert_eq!(rig.kernel.broker.tree_stats(root).running, 0);

        let sink = rig.probe.sink(child);
        let gate = rig.kernel.sessions.turn_settlement_gate();
        let (old_end, release_old) = gate.arm(child);
        let (second, (attempted, release_new)) = tokio::join!(rig.send(child, "new person input"), async {
            let next = sends.recv().await.unwrap();
            assert!(matches!(next.input.content.as_slice(), [ContentBlock::Text { text }]
                if text == "new person input"));
            sink.emit(EventKind::TurnEnded { turn: first, outcome: TurnOutcome::Completed, usage: None })
                .await.unwrap();
            next.reply.send(Ok(())).unwrap();
            old_end.await.unwrap();
            let (new_end, release_new) = gate.arm(child);
            release_old.send(()).unwrap();
            new_end.await.unwrap();
            (next.turn, release_new)
        });
        assert_eq!(second, attempted);
        assert_ne!(second, first);
        let inner = rig.inner();
        drain_broker_events(inner).await;
        let still_held = inner.deps.store.read(move |conn| owner_snapshot(conn, child))
            .await.unwrap().unwrap();
        assert_eq!(still_held.turn.unwrap().turn, second);
        assert!(!still_held.slot_held);
        assert_eq!(rig.kernel.broker.tree_stats(root).running, 0);
        assert!(sends.try_recv().is_err(), "the superseded end does not release the follow-up");

        release_new.send(()).unwrap();
        let followup = sends.recv().await.unwrap();
        assert_ne!(followup.turn, second);
        followup.reply.send(Ok(())).unwrap();
        rig.turn_ended(child, followup.turn).await;
        wait_for("the follow-up's settlement", || async {
            let rec = record(&rig, root, child).await;
            (rec.generation == 2 && rec.status == DelegationStatus::Completed).then_some(())
        }).await;
        assert!(sends.try_recv().is_err(), "no duplicate follow-up");
        rig.kernel.shutdown().await;
    })).await.unwrap();
}

#[tokio::test]
async fn cutover_launch_commits_the_granted_reservation() {
    use fleet_store::broker_delivery::{
        GenerationId, GenerationState, OwnerPhase, cutover, generation, owner_snapshot,
    };

    let rig = Rig::new().await;
    let parent = rig.root().await;
    let inner = rig.inner();
    let import = cutover::activate_store(&inner.deps.store).await.unwrap();
    inner.delivery.set(import).unwrap();
    let (transport, mut sends) = tokio::sync::mpsc::unbounded_channel();
    *rig.probe.dispatch.lock() = Some(transport);
    let (opening, open) = rig.kernel.sessions.starting_gate().arm_any();
    let host = rig.kernel.broker.tool_host(parent);
    let launched = tokio::spawn(async move {
        host.call(
            ToolCallCtx::default(),
            "fleet_delegate",
            json!({"agent": "fake:dispatch_gate=1", "prompt": "run a reserved turn"}),
        )
        .await
    });
    tokio::time::timeout(WAIT, opening).await.unwrap().unwrap();
    let (child, grant) = {
        let state = inner.state.lock();
        let (&child, run) = state.runs.iter().next().unwrap();
        (child, run.reservation.as_ref().unwrap().id())
    };
    let transferred = inner
        .deps
        .store
        .read(move |conn| {
            Ok(conn.query_row(
                "SELECT EXISTS (
                    SELECT 1 FROM broker_delivery_owner_operations AS launch
                    JOIN broker_delivery_turn_owners AS owner USING (session_id, session_incarnation)
                    JOIN broker_delivery_turn_owners AS parent ON parent.session_id = launch.parent_id
                      AND parent.session_incarnation = launch.parent_incarnation
                    WHERE launch.session_id = ?1 AND launch.reservation_id = ?2
                      AND launch.kind = 'launch_grant' AND launch.outcome = 'materialized'
                      AND owner.reservation_id = launch.reservation_id
                      AND owner.generation = launch.generation AND owner.slot_held = 1
                      AND owner.phase = 'reserved'
                )",
                rusqlite::params![child.as_uuid(), grant.as_uuid()],
                |row| row.get::<_, bool>(0),
            )?)
        })
        .await
        .unwrap();
    let (dispatching, dispatch) = rig.kernel.sessions.dispatch_pause().arm(child);
    open.send(()).unwrap();
    tokio::time::timeout(WAIT, dispatching)
        .await
        .unwrap()
        .unwrap();
    let (snapshot, owner) = tokio::time::timeout(
        WAIT,
        inner.deps.store.read(move |conn| {
            let generation = generation(
                conn,
                GenerationId {
                    parent,
                    child,
                    generation: 1,
                },
            )?;
            Ok((generation, owner_snapshot(conn, child)?))
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(snapshot.as_ref().unwrap().state, GenerationState::Active);
    let committed = owner.unwrap();
    assert_eq!(committed.phase, OwnerPhase::InputCommitted);
    assert!(committed.slot_held);
    dispatch.send(()).unwrap();
    let send = tokio::time::timeout(WAIT, sends.recv())
        .await
        .unwrap()
        .unwrap();
    let submitting = inner
        .deps
        .store
        .read(move |conn| owner_snapshot(conn, child))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(submitting.phase, OwnerPhase::Submitting);
    assert_eq!(submitting.key, committed.key);
    assert_eq!(submitting.turn, committed.turn);
    assert_eq!(submitting.turn.unwrap().turn, send.turn);
    assert_eq!(submitting.dispatch_attempt, Some(1));
    let (settling, settle) = inner.persist.before_settle.arm(child);
    let (published, finish) = inner.gates.settlement_published.arm(child);
    send.reply.send(Ok(())).unwrap();
    let result = tokio::time::timeout(WAIT, launched).await.unwrap().unwrap();
    tokio::time::timeout(WAIT, settling).await.unwrap().unwrap();
    assert_eq!(rig.kernel.broker.tree_stats(parent).active, 1);
    settle.send(()).unwrap();
    tokio::time::timeout(WAIT, published)
        .await
        .unwrap()
        .unwrap();
    let settled = inner
        .deps
        .store
        .read(move |conn| owner_snapshot(conn, child))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(settled.phase, OwnerPhase::Idle);
    assert!(!settled.slot_held);
    assert_eq!(rig.kernel.broker.tree_stats(parent).active, 0);
    finish.send(()).unwrap();
    rig.kernel.shutdown().await;
    assert!(!result.is_error);
    assert!(
        transferred,
        "the child opened before the journaled charge transferred"
    );
    let snapshot = snapshot.expect("the generation committed before dispatch");
    assert_eq!(snapshot.state, GenerationState::Active);
    assert_eq!(snapshot.reservation, Some(grant));
    let owner = committed;
    assert_eq!(owner.key.reservation, Some(grant));
    assert_eq!(owner.key.generation, Some(1));
    assert_eq!(
        owner.key.life,
        Some(owner.key.revision),
        "the actor reached dispatch without a committed life",
    );
}

#[tokio::test]
async fn cutover_followup_commits_the_exact_owner_before_transport() {
    assert_followup_commits_the_exact_owner_before_transport(false).await;
}

#[tokio::test]
async fn cutover_parked_followup_commits_the_exact_owner_before_transport() {
    assert_followup_commits_the_exact_owner_before_transport(true).await;
}

async fn assert_followup_commits_the_exact_owner_before_transport(parked: bool) {
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let (root, child, mut attempts) = live_followup_fixture(&rig).await;
        if parked {
            rig.kernel.sessions.park(child).await.unwrap();
            wait_for("the parked actor to retire", || async {
                (!rig.kernel.sessions.has_slot(child)).then_some(())
            })
            .await;
            rig.wait_state(child, &SessionState::Parked).await;
        }

        let result = rig
            .tool(
                root,
                "fleet_delegate_message",
                json!({
                    "delegate": child, "message": "follow-up input",
                }),
            )
            .await;
        assert_eq!(result["generation"], 2);
        let send = attempts.recv().await.unwrap();
        let inner = rig.inner();
        let reservation = inner.state.lock().runs[&child]
            .reservation
            .as_ref()
            .unwrap()
            .id();
        let owner = inner
            .deps
            .store
            .read(move |conn| owner_snapshot(conn, child))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(owner.phase, OwnerPhase::Submitting);
        assert_eq!(owner.key.reservation, Some(reservation));
        assert_eq!(owner.key.generation, Some(2));
        assert_eq!(owner.turn.unwrap().turn, send.turn);
        assert_eq!(owner.dispatch_attempt, Some(1));
        send.reply.send(Ok(())).unwrap();
        rig.turn_ended(child, send.turn).await;
        let settled_record = wait_for("the follow-up's exact settlement", || async {
            let record = record(&rig, root, child).await;
            (record.generation == 2 && record.status.is_terminal()).then_some(record)
        })
        .await;
        assert_eq!(settled_record.status, DelegationStatus::Completed);
        let after = inner
            .deps
            .store
            .read(move |conn| owner_snapshot(conn, child))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.phase, OwnerPhase::Idle);
        assert!(!after.slot_held);
        assert!(attempts.try_recv().is_err());
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

async fn live_followup_fixture(
    rig: &Rig,
) -> (
    SessionId,
    SessionId,
    tokio::sync::mpsc::UnboundedReceiver<DispatchAttempt>,
) {
    let root = rig.root().await;
    enable_cutover(rig).await;
    let (transport, mut attempts) = tokio::sync::mpsc::unbounded_channel();
    *rig.probe.dispatch.lock() = Some(transport);
    let (launched, first) = tokio::join!(
        rig.tool(
            root,
            "fleet_delegate",
            json!({"agent": "fake:dispatch_gate=1", "prompt": "first input"})
        ),
        async {
            let send = attempts.recv().await.unwrap();
            send.reply.send(Ok(())).unwrap();
            send.turn
        },
    );
    let child = launched["delegate"].as_str().unwrap().parse().unwrap();
    rig.turn_ended(child, first).await;
    wait_for("the prior generation's settlement", || async {
        record(rig, root, child)
            .await
            .status
            .is_terminal()
            .then_some(())
    })
    .await;
    rig.actor_idle(child).await;
    (root, child, attempts)
}

#[tokio::test]
async fn cutover_materialization_refuses_a_recreated_parent() {
    use fleet_store::WriteCmd;
    use fleet_store::broker_delivery::{LaunchAdmission, Write, cutover, launch_lineage};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        let root_row = rig.kernel.sessions.get(parent).await.unwrap();
        let child = SessionId::new();
        let mut child_row = root_row.clone();
        child_row.id = child;
        child_row.parent = Some(parent);
        child_row.depth = 1;
        let mut record = settled_delegate(parent, child);
        record.status = DelegationStatus::Running;
        record.phase = DelegationPhase::Starting;
        record.results.clear();
        let inner = rig.inner();
        let grant = inner.reservation_issuer.read().as_ref().unwrap().grant(&record);
        let store = &inner.deps.store;
        cutover::activate_store(store).await.unwrap();
        let lineage = store.read(move |conn| launch_lineage(conn, parent, parent)).await.unwrap().unwrap();
        let operation = uuid::Uuid::now_v7();
        let admission = Box::new(LaunchAdmission { operation, record, reservation: grant.proof(), lineage, followups: Arc::default() });
        let command = |write| WriteCmd::BrokerDelivery(Box::new(write));
        store.write(command(Write::IssueLaunch(admission.clone()))).await.unwrap();
        let pending = move |conn: &rusqlite::Connection| -> fleet_store::Result<(String, bool)> {
            Ok(conn.query_row(
                "SELECT outcome, EXISTS (SELECT 1 FROM sessions WHERE id = session_id)
                   FROM broker_delivery_owner_operations WHERE operation_id = ?1",
                [operation],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?)
        };
        assert_eq!(store.read(pending).await.unwrap(), ("pending".into(), false));
        store.write(WriteCmd::Batch(vec![WriteCmd::DeleteSession(parent), WriteCmd::UpsertSession(root_row)])).await.unwrap();
        let replacement = store.read(move |conn| launch_lineage(conn, parent, parent)).await.unwrap();
        assert_ne!(replacement, Some(lineage));
        let result = store.write(command(Write::MaterializeLaunch { admission, session: Box::new(child_row) })).await;
        let (_, created) = store.read(pending).await.unwrap();
        rig.kernel.shutdown().await;
        assert!(matches!(result, Err(fleet_store::StoreError::Refused(reason)) if reason == "reservation_stale"));
        assert!(!created);
    }).await.unwrap();
}

#[tokio::test]
async fn dispatch_trace_omits_reservation_and_child_ids() {
    let logs = crate::secrets::log_capture::logs();
    let rig = Rig::new().await;
    let root = rig.root().await;
    rig.long_delegate(root).await;
    rig.kernel.shutdown().await;
    let output = logs.text();
    let mut dispatches = output
        .lines()
        .filter(|line| line.contains("dispatching admitted broker job"))
        .peekable();
    assert!(dispatches.peek().is_some(), "the grant was dispatched");
    for dispatch in dispatches {
        assert!(
            !dispatch.contains("reservation="),
            "dispatch trace contains a reservation ID"
        );
        assert!(
            !dispatch.contains("child="),
            "dispatch trace contains a child ID"
        );
    }
}

#[tokio::test]
async fn failed_kernel_open_allows_a_same_process_retry_with_the_same_drivers() {
    tokio::time::timeout(WAIT, async {
        let mut rig = Rig::new().await;
        let root = rig.root().await;
        rig.kernel.shutdown().await;

        let db = rusqlite::Connection::open(&rig.kernel.deps.paths.db).unwrap();
        let send = fleet_core::ScheduledSendId::new();
        db.execute(
            "INSERT INTO scheduled_sends (id, session_id, state, due_at, updated_at, data) \
             VALUES (?1, ?2, 'pending', 0, 0, '{}')",
            rusqlite::params![send.as_bytes().as_slice(), root.as_bytes().as_slice()],
        )
        .unwrap();
        let decode_error = fleet_store::scheduled::open(&db).unwrap_err();
        let probe = Arc::new(ControlledFake::default());
        let driver = Arc::clone(&probe);
        let drivers = DriverRegistry::new().with(driver);
        let open = || {
            crate::test_support::open(
                Paths::new(&rig.home),
                DaemonConfig::default(),
                drivers.clone(),
                Supervisor::new(),
            )
        };
        let error = open().await.unwrap_err();
        assert_eq!(error, decode_error.into());

        db.execute(
            "DELETE FROM scheduled_sends WHERE id = ?1",
            [send.as_bytes().as_slice()],
        )
        .unwrap();
        drop(db);
        rig.kernel = open().await.expect("retry opens the same database");
        rig.kernel.worktrees.wait_ready().await.unwrap();
        let session = rig.root().await;
        assert!(probe.sinks.lock().contains_key(&session));
        let shutdown_calls = probe.shutdown_calls.load(Ordering::Relaxed);
        rig.kernel.shutdown().await;
        assert_eq!(shutdown_calls, 0, "startup rollback shut down the driver");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn shutdown_persists_an_actor_exit_waiting_in_the_broker_hook_queue() {
    tokio::time::timeout(WAIT, async {
        let mut rig = Rig::new().await;
        let root = rig.root().await;
        let out = rig
            .tool(
                root,
                "fleet_delegate",
                json!({
                    "agent": "fake:chunks=1,resume=0", "prompt": "!background shell build"
                }),
            )
            .await;
        let child = out["delegate"].as_str().unwrap().parse().unwrap();
        background_idle(&rig, root, child).await;

        let (end, release) = rig.inner().gates.end.arm(child);
        rig.probe
            .sink(child)
            .send(HarnessEvent::Exited { error: None })
            .await
            .unwrap();
        end.await.unwrap();
        tokio::join!(rig.kernel.shutdown(), async {
            wait_for("kernel shutdown to reach the broker drain", || async {
                rig.inner()
                    .reservation_issuer
                    .read()
                    .is_none()
                    .then_some(())
            })
            .await;
            release.send(()).unwrap();
        });

        rig.kernel =
            open_kernel_with_clock(&rig.home, rig.limits, Arc::clone(&rig.probe), None).await;
        let stored = rig
            .kernel
            .deps
            .store
            .read(move |conn| fleet_store::delegations::get(conn, child))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.status, DelegationStatus::Stopped);
        assert_eq!(stored.reason.as_deref(), Some("stopped"));
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_local_turn_end_pair_is_processed_before_the_next_command() {
    local_turn_end_pair_batch(false).await;
}

#[tokio::test]
async fn a_full_batch_delivers_the_paired_end_before_the_next_command() {
    local_turn_end_pair_batch(true).await;
}

#[tokio::test]
async fn a_local_turn_end_settles_from_one_sink_delivery() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let root = rig.root().await;
        let turn = TurnId::new();
        let sessions = &rig.kernel.sessions;
        let sink = rig.probe.sink(root);
        sink.emit(fleet_core::event::EventKind::TurnStarted {
            turn,
            provenance: fleet_core::event::Provenance::Human,
        })
        .await
        .unwrap();
        rig.finish_start_batch(root, turn).await;

        let (adapter, mut stream) = fleet_harness::sink::channel(1);
        let send = tokio::spawn(async move {
            adapter
                .emit_turn_end(turn, fleet_core::event::TurnOutcome::Completed, None, true)
                .await
        });
        let (reached, release) = sessions.local_end_batch_gate().arm(root);
        sink.send(stream.recv().await.unwrap()).await.unwrap();
        reached.await.unwrap();
        let command = sessions.queue_active_turn_read(root).await;
        release.send(()).unwrap();
        let observed = command.await.unwrap();
        while let Some(event) = stream.recv().await {
            sink.send(event).await.unwrap();
        }
        send.await.unwrap().unwrap();
        assert_eq!(observed, None);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_batch_drains_an_exit_that_arrives_during_local_settlement() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let root = rig.root().await;
        let turn = TurnId::new();
        let sessions = &rig.kernel.sessions;
        let sink = rig.probe.sink(root);
        sink.emit(fleet_core::event::EventKind::TurnStarted {
            turn,
            provenance: fleet_core::event::Provenance::Human,
        })
        .await
        .unwrap();
        rig.finish_start_batch(root, turn).await;
        let (settling, release_settlement) = sessions.turn_settlement_gate().arm(root);
        sink.emit_turn_end(turn, fleet_core::event::TurnOutcome::Completed, None, true)
            .await
            .unwrap();
        settling.await.unwrap();
        let command = sessions.queue_active_turn_read(root).await;
        sink.send(HarnessEvent::Exited { error: None })
            .await
            .unwrap();
        release_settlement.send(()).unwrap();
        assert!(command.await.is_err(), "exit precedes the queued command");
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cutover_late_turn_end_allows_index_writer() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        enable_cutover(&rig).await;
        // The provider turn does not end by itself.
        let child = rig.delegate(parent, "fake:fork=0", "!wait").await;
        let SessionState::Running { turn } = rig.state(child).await else {
            panic!("the delegate must have an active turn");
        };
        let sink = rig.probe.sink(child);
        sink.send(HarnessEvent::LocalTurnEnd {
            turn,
            outcome: fleet_core::event::TurnOutcome::Interrupted,
            usage: None,
        })
        .await
        .unwrap();
        rig.turn_ended(child, turn).await;
        rig.actor_idle(child).await;
        // A late turn end reaches the broker while an index writer waits: the writer gets in.
        let (result, writer) = tokio::sync::oneshot::channel();
        *rig.inner().turn_end_check.lock() = Some((child, result));
        sink.emit(fleet_core::EventKind::TurnEnded {
            turn,
            outcome: fleet_core::event::TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
        assert!(writer.await.unwrap(), "the index writer did not get in");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_local_end_does_not_release_the_delegate_before_confirmed_stop() {
    use fleet_store::broker_delivery::{GenerationId, GenerationState, generation};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        enable_cutover(&rig).await;
        let child = rig.long_delegate(parent).await;
        let inner = rig.inner();
        let SessionState::Running { turn } = rig.state(child).await else {
            panic!("the delegate must have an active turn");
        };
        rig.probe
            .sink(child)
            .send(HarnessEvent::LocalTurnEnd {
                turn,
                outcome: fleet_core::event::TurnOutcome::Interrupted,
                usage: None,
            })
            .await
            .unwrap();
        rig.turn_ended(child, turn).await;
        rig.actor_idle(child).await;
        let (ack, drained) = tokio::sync::oneshot::channel();
        assert!(inner.events.send(super::HookEvent::Barrier(ack)).is_ok());
        drained.await.unwrap();
        assert!(
            inner
                .state
                .lock()
                .runs
                .get(&child)
                .is_some_and(|run| run.reservation.is_some() && !run.settling),
            "an adapter-local transcript end is not proof that a delegate slot can be returned"
        );
        let key = GenerationId {
            parent,
            child,
            generation: 1,
        };
        let before = inner
            .deps
            .store
            .read(move |conn| generation(conn, key))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(before.state, GenerationState::Active);

        let (published, release) = inner.gates.settlement_published.arm(child);
        rig.kernel.sessions.stop(child).await.unwrap();
        published.await.unwrap();
        let settled = inner
            .deps
            .store
            .read(move |conn| generation(conn, key))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled.state, GenerationState::Settled);
        assert_eq!(settled.record.status, DelegationStatus::Stopped);
        assert!(settled.report);
        release.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

async fn local_turn_end_pair_batch(full: bool) {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let root = rig.root().await;
        let turn = TurnId::new();
        let sessions = &rig.kernel.sessions;
        let sink = rig.probe.sink(root);
        sink.emit(fleet_core::event::EventKind::TurnStarted {
            turn,
            provenance: fleet_core::event::Provenance::Human,
        })
        .await
        .unwrap();
        rig.finish_start_batch(root, turn).await;
        let (reached, release) = sessions.local_end_batch_gate().arm(root);
        let filler = HarnessEvent::PermissionMode(fleet_core::model::PermissionMode::Ask);
        let end = HarnessEvent::LocalTurnEnd {
            turn,
            outcome: fleet_core::event::TurnOutcome::Completed,
            usage: None,
        };
        sink.send(if full { filler.clone() } else { end.clone() })
            .await
            .unwrap();
        reached.await.unwrap();
        if full {
            for _ in 1..255 {
                sink.send(filler.clone()).await.unwrap();
            }
            sink.send(end).await.unwrap();
        }
        let state_at_command = sessions.queue_active_turn_read(root).await;
        release.send(()).unwrap();
        assert_eq!(state_at_command.await.unwrap(), None);
    })
    .await
    .unwrap();
}
/// Limits whose batching timers never fire by themselves.
fn quiet() -> Limits {
    Limits {
        notice_quiet: Duration::from_hours(1),
        notice_cap: Duration::from_hours(1),
        ..Limits::default()
    }
}

struct Rig {
    kernel: Arc<Kernel>,
    home: PathBuf,
    limits: Limits,
    worktree: WorktreeId,
    probe: Arc<ControlledFake>,
    _tmp: TempDir,
}

type InterruptReply = tokio::sync::oneshot::Sender<Result<(), HarnessError>>;
type InterruptAttempt = (InterruptReply, Arc<dyn HarnessSession>);
type InterruptProbe = Arc<Mutex<Option<tokio::sync::oneshot::Sender<InterruptAttempt>>>>;

/// Keep the fake harness's sinks so tests can deliver native, unsolicited
/// background clears and follow-up turns independently of user messages.
#[derive(Debug, Default)]
struct ControlledFake {
    refused_start: std::sync::OnceLock<Arc<Mutex<Option<TurnId>>>>,
    no_native: Mutex<bool>,
    driver: FakeDriver,
    next_pid: Mutex<Option<u32>>,
    sinks: Mutex<HashMap<SessionId, EventSink>>,
    probe_env: Mutex<Vec<String>>,
    opening: crate::test_gate::Gate,
    fail_open: Mutex<Option<SessionId>>,
    open_floor_change: Mutex<Option<(Arc<crate::credentials::Credentials>, bool)>>,
    refuse_open_launch: Mutex<Option<SessionId>>,
    stage_timeout: Arc<Mutex<Option<SessionId>>>,
    refuse_open_auth: Mutex<Option<SessionId>>,
    refuse_restore_auth: Mutex<Option<SessionId>>,
    advertise_speed: Mutex<bool>,
    advertise_routing: Mutex<bool>,
    without_tool_grant: Mutex<bool>,
    fail_peer_steer: Arc<Mutex<Option<SessionId>>>,
    dispatch: Mutex<Option<tokio::sync::mpsc::UnboundedSender<DispatchAttempt>>>,
    report_steer: Mutex<Option<tokio::sync::mpsc::UnboundedSender<ReportSteerAttempt>>>,
    interrupt: InterruptProbe,
    close_without_exit: Arc<crate::test_gate::Gate>,
    history_process_exit: Arc<crate::test_gate::Gate>,
    close_refusal: std::sync::OnceLock<Arc<Mutex<Option<SessionId>>>>,
    shutdown_calls: AtomicUsize,
}

#[async_trait]
impl HarnessDriver for ControlledFake {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }
    fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
        let mut caps = self.driver.capabilities(agent);
        caps.speed |= *self.advertise_speed.lock();
        caps.endpoint_routing |= *self.advertise_routing.lock();
        caps.in_band_tools &= !*self.without_tool_grant.lock();
        caps
    }
    async fn models(&self, agent: Option<&str>) -> Vec<fleet_core::capabilities::ModelInfo> {
        if *self.advertise_speed.lock() {
            self.driver.models(agent).await
        } else {
            Vec::new()
        }
    }
    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        if let Some((credentials, started)) = self.open_floor_change.lock().take() {
            let check = spec.launch_check().unwrap();
            if started {
                check()?;
            }
            credentials.floor_lowered();
            check()?;
        }
        self.opening.pause(spec.session).await;
        if self
            .fail_open
            .lock()
            .take_if(|child| *child == spec.session)
            .is_some()
        {
            return Err(HarnessError::Protocol("open failed in test".into()));
        }
        if self
            .refuse_open_launch
            .lock()
            .take_if(|child| *child == spec.session)
            .is_some()
        {
            return Err(HarnessError::Launch {
                program: "fake".into(),
                message: "open failed in test".into(),
            });
        }
        if self
            .refuse_open_auth
            .lock()
            .take_if(|id| *id == spec.session)
            .is_some()
        {
            return Err(HarnessError::Auth("test provider sign-in required".into()));
        }
        if spec.harness.kind == HarnessKind::Acp
            && spec.resume.is_some()
            && self
                .refuse_restore_auth
                .lock()
                .take_if(|id| *id == spec.session)
                .is_some()
        {
            return Err(HarnessError::RestoreRefused(Box::new(HarnessError::Auth(
                "test provider sign-in required".into(),
            ))));
        }
        let open_model_report = spec
            .model_hold
            .as_ref()
            .filter(|hold| hold.chosen)
            .map(|_| HarnessEvent::ModelFault {
                origin: fleet_harness::ModelReportOrigin::Open,
                revision: sink.model_revision(),
                standing: false,
                running: spec.model.clone(),
                running_effort: spec.reasoning_effort.clone(),
                reason: None,
            });
        self.sinks.lock().insert(spec.session, sink.clone());
        if let Some((_, Some(value))) = spec.env.iter().find(|(key, _)| key == "PROBE_ENV") {
            self.probe_env.lock().push(value.clone());
        }
        let dispatch = spec
            .harness
            .agent
            .as_deref()
            .and_then(|agent| agent.strip_prefix("fake:"))
            .filter(|options| options.split(',').any(|option| option == "dispatch_gate=1"))
            .and_then(|_| self.dispatch.lock().clone());
        let local_ack = spec
            .harness
            .agent
            .as_deref()
            .is_some_and(|agent| agent.contains("local_ack=1"));
        let preflight_exit = spec
            .harness
            .agent
            .as_deref()
            .filter(|agent| spec.resume.is_none() && agent.contains("close_at_preflight=1"))
            .map(|_| sink.clone());
        let report_steer = spec
            .harness
            .agent
            .as_deref()
            .filter(|agent| agent.contains("report_steer_gate=1"))
            .and_then(|_| self.report_steer.lock().clone());
        let retry_failures = spec
            .harness
            .agent
            .as_deref()
            .and_then(|agent| agent.strip_prefix("fake:"))
            .and_then(|options| {
                options.split(',').find_map(|option| {
                    option
                        .strip_prefix("retry_failures=")?
                        .parse::<usize>()
                        .ok()
                })
            })
            .unwrap_or_default();
        let capacity = spec
            .harness
            .agent
            .as_deref()
            .is_some_and(|agent| agent.contains("capacity=1"));
        let close_without_exit = spec
            .harness
            .agent
            .as_deref()
            .is_some_and(|agent| agent.contains("close_without_exit=1"))
            .then(|| (spec.session, Arc::clone(&self.close_without_exit)));
        let panic_on_park = spec
            .harness
            .agent
            .as_deref()
            .is_some_and(|agent| agent.contains("panic_on_park=1"));
        let session = spec.session;
        let close_refusal = self.close_refusal.get().cloned();
        if let Some(pid) = self.next_pid.lock().take() {
            spec.on_process.as_ref().unwrap()(pid);
        }
        let fail_peer_steer = (*self.fail_peer_steer.lock() == Some(session))
            .then(|| Arc::clone(&self.fail_peer_steer));
        let handle = self.driver.open(spec, sink).await?;
        if dispatch.is_some()
            || self.refused_start.get().is_some()
            || report_steer.is_some()
            || retry_failures != 0
            || close_without_exit.is_some()
            || close_refusal.is_some()
            || panic_on_park
            || fail_peer_steer.is_some()
            || open_model_report.is_some()
        {
            Ok(Arc::new(GatedHarness {
                refused_start: self.refused_start.get().cloned(),
                no_native: std::mem::take(&mut *self.no_native.lock()),
                handle,
                stage_timeout: Arc::clone(&self.stage_timeout),
                dispatch,
                local_ack,
                preflight_exit,
                report_steer,
                interrupt: Arc::clone(&self.interrupt),
                retry_failures: AtomicUsize::new(retry_failures),
                capacity,
                close_without_exit,
                close_pause: Arc::clone(&self.close_without_exit),
                history_process_exit: Arc::clone(&self.history_process_exit),
                session,
                close_refusal,
                panic_on_park,
                fail_peer_steer,
                open_model_report: Mutex::new(open_model_report),
            }))
        } else {
            Ok(handle)
        }
    }

    async fn shutdown(&self) {
        self.shutdown_calls.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Debug)]
struct DispatchAttempt {
    session: SessionId,
    turn: TurnId,
    input: TurnInput,
    reply: tokio::sync::oneshot::Sender<Result<(), HarnessError>>,
}

#[derive(Debug)]
struct ReportSteerAttempt {
    turn: TurnId,
    steer: fleet_core::RequestId,
    reply: tokio::sync::oneshot::Sender<Result<(), HarnessError>>,
}

#[derive(Debug)]
struct GatedHarness {
    refused_start: Option<Arc<Mutex<Option<TurnId>>>>,
    no_native: bool,
    handle: Arc<dyn HarnessSession>,
    stage_timeout: Arc<Mutex<Option<SessionId>>>,
    dispatch: Option<tokio::sync::mpsc::UnboundedSender<DispatchAttempt>>,
    local_ack: bool,
    preflight_exit: Option<EventSink>,
    report_steer: Option<tokio::sync::mpsc::UnboundedSender<ReportSteerAttempt>>,
    interrupt: InterruptProbe,
    retry_failures: AtomicUsize,
    capacity: bool,
    close_without_exit: Option<(SessionId, Arc<crate::test_gate::Gate>)>,
    close_pause: Arc<crate::test_gate::Gate>,
    history_process_exit: Arc<crate::test_gate::Gate>,
    session: SessionId,
    close_refusal: Option<Arc<Mutex<Option<SessionId>>>>,
    panic_on_park: bool,
    fail_peer_steer: Option<Arc<Mutex<Option<SessionId>>>>,
    open_model_report: Mutex<Option<HarnessEvent>>,
}

#[async_trait]
impl HarnessSession for GatedHarness {
    fn start_was_refused(&self, turn: TurnId) -> bool {
        self.refused_start
            .as_ref()
            .is_some_and(|id| *id.lock() == Some(turn))
    }

    fn history_turn_started(&self, turn: TurnId) -> bool {
        !self.start_was_refused(turn)
    }

    fn native_ref(&self) -> fleet_core::model::NativeRef {
        if self.no_native {
            return fleet_core::model::NativeRef::default();
        }
        self.handle.native_ref()
    }
    async fn wait_history_process_exit(&self) -> bool {
        self.history_process_exit.pause(self.session).await;
        self.report_steer.is_some()
    }

    fn confirms_settings(&self) -> bool {
        *self.stage_timeout.lock() == Some(self.session) || self.handle.confirms_settings()
    }

    async fn stage_guarded_settings(
        &self,
        model: Option<compact_str::CompactString>,
        effort: Option<compact_str::CompactString>,
    ) -> Result<(), HarnessError> {
        if self
            .stage_timeout
            .lock()
            .take_if(|id| *id == self.session)
            .is_some()
        {
            return Err(HarnessError::Timeout("stage model or effort"));
        }
        self.handle.stage_guarded_settings(model, effort).await
    }

    fn preflight_turn(&self, input: &TurnInput) -> Result<(), HarnessError> {
        if let Some(sink) = &self.preflight_exit {
            assert!(sink.try_send(HarnessEvent::Exited { error: None }));
            return Err(HarnessError::Closed.not_dispatched());
        }
        self.handle.preflight_turn(input)
    }

    fn take_open_model_report(&self) -> Option<HarnessEvent> {
        self.open_model_report.lock().take()
    }

    async fn start_turn(&self, turn: TurnId, mut input: TurnInput) -> Result<(), HarnessError> {
        if let Some(dispatch) = &self.dispatch {
            let (reply, verdict) = tokio::sync::oneshot::channel();
            dispatch
                .send(DispatchAttempt {
                    session: self.session,
                    turn,
                    input: input.clone(),
                    reply,
                })
                .map_err(|_| HarnessError::Closed)?;
            verdict.await.map_err(|_| HarnessError::Closed)??;
            if self.local_ack {
                return Ok(());
            }
        }
        if self.capacity {
            input.content = TurnInput::text(format!("!wait\n!fail-retry {CAPACITY}")).content;
        } else if let Some(ContentBlock::Text { text }) = input.content.last_mut()
            && text == DELEGATE_RETRY_INPUT
            && self
                .retry_failures
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                    remaining.checked_sub(1)
                })
                .is_ok()
        {
            "!fail-retry 503".clone_into(text);
        }
        self.handle.start_turn(turn, input).await
    }

    async fn steer(&self, input: TurnInput) -> Result<(), HarnessError> {
        self.handle.steer(input).await
    }

    async fn steer_report(
        &self,
        turn: TurnId,
        steer: fleet_core::RequestId,
        input: TurnInput,
    ) -> Result<(), HarnessError> {
        let Some(gate) = &self.report_steer else {
            return self.handle.steer_report(turn, steer, input).await;
        };
        let (reply, verdict) = tokio::sync::oneshot::channel();
        gate.send(ReportSteerAttempt { turn, steer, reply })
            .map_err(|_| HarnessError::Closed)?;
        verdict.await.map_err(|_| HarnessError::Closed)?
    }

    async fn steer_checked(
        &self,
        input: TurnInput,
        epoch: Option<fleet_harness::AuthorityEpoch>,
    ) -> Result<(), HarnessError> {
        if self.dispatch.is_none() && self.retry_failures.swap(0, Ordering::Relaxed) != 0 {
            return Err(HarnessError::Busy);
        }
        if let Some(fault) = &self.fail_peer_steer
            && fault.lock().take_if(|id| *id == self.session).is_some()
        {
            return Err(HarnessError::Protocol("test steer outcome unknown".into()));
        }
        self.handle.steer_checked(input, epoch).await
    }

    async fn interrupt(&self) -> Result<(), HarnessError> {
        let probe = self.interrupt.lock().take();
        if let Some(probe) = probe {
            let (reply, verdict) = tokio::sync::oneshot::channel();
            probe
                .send((reply, Arc::clone(&self.handle)))
                .map_err(|_| HarnessError::Closed)?;
            return verdict.await.map_err(|_| HarnessError::Closed)?;
        }
        self.handle.interrupt().await
    }

    async fn respond(
        &self,
        request: fleet_core::RequestId,
        decision: fleet_core::event::Decision,
    ) -> Result<(), HarnessError> {
        self.handle.respond(request, decision).await
    }

    async fn close(
        &self,
        mode: fleet_harness::CloseMode,
    ) -> Result<fleet_core::model::NativeRef, HarnessError> {
        let refused = self
            .close_refusal
            .as_ref()
            .is_some_and(|refusal| refusal.lock().take_if(|id| *id == self.session).is_some());
        if refused {
            self.close_pause.pause(self.session).await;
            return Err(HarnessError::Unavailable("close not accepted".into()));
        }
        assert!(
            mode != fleet_harness::CloseMode::Park || !self.panic_on_park,
            "unwind the actor without a session end"
        );
        if let Some((session, gate)) = &self.close_without_exit {
            gate.pause(*session).await;
            return Ok(self.handle.native_ref());
        }
        self.close_pause.pause(self.session).await;
        self.handle.close(mode).await
    }
}

impl ControlledFake {
    fn sink(&self, id: SessionId) -> EventSink {
        self.sinks.lock()[&id].clone()
    }

    fn gate_report_steers(&self) -> tokio::sync::mpsc::UnboundedReceiver<ReportSteerAttempt> {
        let (gate, attempts) = tokio::sync::mpsc::unbounded_channel();
        *self.report_steer.lock() = Some(gate);
        attempts
    }
}

#[derive(Debug)]
struct ControlledKind(Arc<ControlledFake>, HarnessKind);

#[async_trait]
impl HarnessDriver for ControlledKind {
    fn kind(&self) -> HarnessKind {
        self.1
    }

    fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
        self.0.capabilities(agent)
    }
    async fn models(&self, agent: Option<&str>) -> Vec<fleet_core::capabilities::ModelInfo> {
        self.0.models(agent).await
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        if self.1 == HarnessKind::Claude {
            spec.on_process.as_ref().unwrap()(std::process::id());
        }
        self.0.open(spec, sink).await
    }
}

fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git")
        .args(["-c", "user.name=t", "-c", "user.email=t@t"])
        .args([
            "-c",
            "commit.gpgsign=false",
            "-c",
            "core.hooksPath=/dev/null",
        ])
        .args(args)
        .current_dir(dir)
        .output()
        .expect("git runs");
    assert!(out.status.success(), "git {args:?}: {out:?}");
}

async fn wait_for<T>(what: &str, mut check: impl AsyncFnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(v) = check().await {
            return v;
        }
        assert!(start.elapsed() < WAIT, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn open_kernel_with_clock(
    home: &Path,
    limits: Limits,
    probe: Arc<ControlledFake>,
    clock: Option<Arc<ManualClock>>,
) -> Arc<Kernel> {
    open_kernel_with_policy(home, limits, probe, clock, true, false).await
}

async fn open_kernel_with_policy(
    home: &Path,
    limits: Limits,
    probe: Arc<ControlledFake>,
    clock: Option<Arc<ManualClock>>,
    antigravity_delegates: bool,
    delegate_retries: bool,
) -> Arc<Kernel> {
    let agent_env = std::fs::read_to_string(home.join("probe-env"))
        .ok()
        .map(|value| ("PROBE_ENV".to_owned(), Some(value)))
        .into_iter()
        .collect();
    let ferric = home.join("probe-ferric");
    let config = DaemonConfig {
        agent_env,
        agent_build: if ferric.is_dir() {
            crate::config::AgentBuild::Ferric(
                crate::config::FerricInstall::inspect(&ferric).unwrap(),
            )
        } else {
            crate::config::AgentBuild::Disabled
        },
        limits: limits.into(),
        fetch_interval: Duration::from_hours(24),
        antigravity_delegates,
        delegate_retries,
        ..DaemonConfig::default()
    };
    let drivers = DriverRegistry::new().with(Arc::new(ControlledKind(
        Arc::clone(&probe),
        HarnessKind::Codex,
    )));
    let drivers = if antigravity_delegates {
        drivers
    } else {
        drivers.with(Arc::new(ControlledKind(
            Arc::clone(&probe),
            HarnessKind::Acp,
        )))
    };
    let drivers = drivers
        .with(Arc::new(ControlledKind(
            Arc::clone(&probe),
            HarnessKind::Claude,
        )))
        .with(probe);
    let paths = Paths::new(home);
    let supervisor = Supervisor::new();
    crate::kernel::LEGACY_BROKER_FIXTURE
        .scope((), async {
            match clock {
                Some(clock) => {
                    Kernel::open_with_clock(paths, config, drivers, supervisor, clock).await
                }
                None => crate::test_support::open(paths, config, drivers, supervisor).await,
            }
        })
        .await
        .expect("kernel opens")
}

fn stopped(session: SessionId) -> SessionEnd {
    SessionEnd {
        session,
        parent: None,
        state: SessionState::Stopped,
        ancestor: false,
        turn_cut: false,
        owned: None,
        unused: None,
        writer_life: None,
    }
}

#[tokio::test]
async fn a_resumed_session_uses_the_restarted_daemons_environment() {
    let mut rig = Rig::with_probe_env(quiet(), Some("one")).await;
    let session = rig.root().await;
    assert_eq!(*rig.probe.probe_env.lock(), ["one"]);

    std::fs::write(rig.home.join("probe-env"), "two").unwrap();
    rig.person_writes(session, "before restart").await;
    assert_eq!(*rig.probe.probe_env.lock(), ["one"]);

    rig.restart().await;
    assert_eq!(*rig.probe.probe_env.lock(), ["one"]);
    rig.person_writes(session, "after restart").await;
    assert_eq!(*rig.probe.probe_env.lock(), ["one", "two"]);
    rig.kernel.shutdown().await;
}

#[cfg(all(unix, feature = "test-support"))]
#[tokio::test]
async fn ferric_removed_during_preparation_refuses_a_harness_reopen() {
    use std::os::unix::fs::PermissionsExt as _;

    let mut rig = Rig::with_probe_env(quiet(), Some("one")).await;
    let session = rig.root().await;
    let bin = rig.home.join("probe-ferric/bin");
    std::fs::create_dir_all(&bin).unwrap();
    for name in ["ferric", "cargo"] {
        let file = bin.join(name);
        std::fs::write(&file, "#!/bin/sh\nexit 0\n").unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    rig.restart().await;

    let (prepared, release) = rig.kernel.sessions.reopen_prepared_pause().arm(session);
    let kernel = Arc::clone(&rig.kernel);
    let open = tokio::spawn(async move {
        kernel
            .sessions
            .send_turn(&RequestCtx::internal(), session, TurnInput::text("reopen"))
            .await
    });
    tokio::time::timeout(WAIT, prepared).await.unwrap().unwrap();
    std::fs::remove_file(bin.join("cargo")).unwrap();
    release.send(()).unwrap();
    let refused = open.await.unwrap();
    rig.kernel.shutdown().await;
    assert!(refused.unwrap_err().message.contains("ferric setup"));
    assert_eq!(*rig.probe.probe_env.lock(), ["one"]);
}

impl Rig {
    /// A daemon whose batching timers never fire by themselves.
    async fn new() -> Self {
        Self::with(Limits {
            idle_park_after: Duration::from_hours(1),
            ..quiet()
        })
        .await
    }

    async fn with(limits: Limits) -> Self {
        Self::with_clock(limits, None).await
    }

    async fn with_clock(limits: Limits, clock: Option<Arc<ManualClock>>) -> Self {
        Self::with_policy(limits, clock, true).await
    }

    async fn with_policy(
        limits: Limits,
        clock: Option<Arc<ManualClock>>,
        antigravity_delegates: bool,
    ) -> Self {
        Self::with_setup(limits, clock, antigravity_delegates, None, false).await
    }

    async fn with_probe_env(limits: Limits, initial_env: Option<&str>) -> Self {
        Self::with_setup(limits, None, true, initial_env, false).await
    }

    async fn with_setup(
        limits: Limits,
        clock: Option<Arc<ManualClock>>,
        antigravity_delegates: bool,
        initial_env: Option<&str>,
        delegate_retries: bool,
    ) -> Self {
        let tmp = TempDir::new().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let source = base.join("src");
        std::fs::create_dir_all(&source).unwrap();
        git(&source, &["init", "-q", "-b", "main"]);
        std::fs::write(source.join("README"), "hello\n").unwrap();
        git(&source, &["add", "."]);
        git(&source, &["commit", "-q", "-m", "initial"]);
        let home = base.join("fleet");
        if let Some(value) = initial_env {
            std::fs::create_dir(&home).unwrap();
            std::fs::write(home.join("probe-env"), value).unwrap();
        }
        let probe = Arc::new(ControlledFake::default());
        let kernel = open_kernel_with_policy(
            &home,
            limits,
            Arc::clone(&probe),
            clock,
            antigravity_delegates,
            delegate_retries,
        )
        .await;
        let ctx = RequestCtx::internal();
        let project = kernel
            .projects
            .add(&ctx, None, ProjectSource::Local { path: source }, None)
            .await
            .expect("add project");
        let entry = kernel
            .worktrees
            .create(&ctx, project.id, None, None, None)
            .await
            .expect("create worktree");
        Self {
            kernel,
            home,
            limits,
            worktree: entry.worktree.id,
            probe,
            _tmp: tmp,
        }
    }

    /// Shuts the daemon down and starts a new one on the same home, and
    /// waits until it knows the worktree again (it loads them after
    /// opening).
    async fn restart(&mut self) {
        self.restart_on_clock(None).await;
    }

    async fn restart_on_clock(&mut self, clock: Option<Arc<ManualClock>>) {
        self.kernel.shutdown().await;
        self.kernel =
            open_kernel_with_clock(&self.home, self.limits, Arc::clone(&self.probe), clock).await;
        tokio::time::timeout(WAIT, self.kernel.worktrees.wait_ready())
            .await
            .expect("the worktree restore answered")
            .expect("the worktree loaded");
    }

    fn inner(&self) -> &Arc<Inner> {
        &self.kernel.broker.inner
    }

    async fn root(&self) -> SessionId {
        self.root_with("fake:chunks=1").await
    }

    async fn root_with(&self, agent: &str) -> SessionId {
        self.root_with_harness(HarnessKind::Fake, agent).await
    }

    async fn root_with_harness(&self, kind: HarnessKind, agent: &str) -> SessionId {
        self.root_with_mode(kind, agent, None).await
    }

    async fn root_with_mode(
        &self,
        kind: HarnessKind,
        agent: &str,
        permission_mode: Option<fleet_core::model::PermissionMode>,
    ) -> SessionId {
        let req = CreateSession {
            labels: fleet_core::session_labels::SessionLabels::default(),
            select: None,
            speed: None,
            mcp_servers: None,
            harness: HarnessRef {
                kind,
                agent: Some(agent.into()),
            },
            worktree: Some(self.worktree),
            cwd: None,
            model: None,
            permission_mode,
            endpoint: None,
            title: None,
            no_endpoint: false,
            reasoning_effort: None,
            plugins: None,
            disabled_skills: Vec::new(),
            initial_prompt: None,
        };
        self.kernel
            .sessions
            .create(&RequestCtx::internal(), req)
            .await
            .expect("create root")
            .id
    }

    async fn tool(&self, caller: SessionId, name: &str, args: Value) -> Value {
        let out = self
            .kernel
            .broker
            .tool_host(caller)
            .call(ToolCallCtx::default(), name, args)
            .await;
        assert!(!out.is_error, "{name}: {}", out.text);
        serde_json::from_str(&out.text).expect("tool output is JSON")
    }

    async fn state(&self, id: SessionId) -> SessionState {
        self.kernel.sessions.get(id).await.unwrap().state
    }

    async fn wait_state(&self, id: SessionId, want: &SessionState) {
        wait_for(&format!("{id} {want:?}"), || async {
            (self.state(id).await == *want).then_some(())
        })
        .await;
    }

    async fn finish_start_batch(&self, id: SessionId, turn: TurnId) {
        self.wait_state(id, &SessionState::Running { turn }).await;
        let active = self.kernel.sessions.queue_active_turn_read(id).await;
        assert_eq!(active.await.unwrap(), Some(turn));
    }

    /// Starts a delegate of `parent` with `agent` and `prompt`.
    async fn delegate(&self, parent: SessionId, agent: &str, prompt: &str) -> SessionId {
        let out = self
            .tool(
                parent,
                "fleet_delegate",
                json!({"prompt": prompt, "agent": agent}),
            )
            .await;
        let child: SessionId = out["delegate"].as_str().unwrap().parse().unwrap();
        wait_for("delegate running", || async {
            self.kernel
                .sessions
                .get(child)
                .await
                .is_ok_and(|s| matches!(s.state, SessionState::Running { .. }))
                .then_some(())
        })
        .await;
        child
    }

    /// Starts a delegate of `parent` that runs until it is interrupted.
    async fn long_delegate(&self, parent: SessionId) -> SessionId {
        self.delegate(parent, LONG, &"x".repeat(400)).await
    }

    async fn idle_waiting_delegate(&self, root: SessionId) -> SessionId {
        let parent = self.delegate(root, "fake:chunks=1,steer=1", "!wait").await;
        let _child = self.long_delegate(parent).await;
        self.end_person_send_wait(parent).await;
        parent
    }

    async fn end_person_send_wait(&self, session: SessionId) {
        let SessionState::Running { turn } = self.state(session).await else {
            panic!("the delegate must be running");
        };
        self.end_person_send_turn(session, turn).await;
        self.actor_idle(session).await;
        wait_for("the broker releases the waiting slot", || async {
            let state = self.inner().state.lock();
            state.runs[&session]
                .wait_completion
                .as_ref()
                .filter(|(stamp, _)| stamp.turn == turn)
                .map(|_| ())
        })
        .await;
    }

    async fn end_person_send_turn(&self, session: SessionId, turn: TurnId) {
        wait_for("the delegate enters native wait", || async {
            self.kernel.sessions.in_native_wait(session).then_some(())
        })
        .await;
        self.kernel
            .sessions
            .steer(session, TurnInput::text("finish the turn"))
            .await
            .unwrap();
        self.turn_ended(session, turn).await;
    }

    async fn delegation_settled(&self, parent: SessionId, child: SessionId) -> bool {
        let page = self
            .kernel
            .broker
            .list(
                parent,
                PageRequest {
                    limit: 100,
                    after: None,
                },
            )
            .await
            .unwrap();
        page.items
            .iter()
            .any(|d| d.child == child && d.status.is_terminal())
    }

    /// Ends `child`'s run now and waits until its delegation is settled.
    async fn finish(&self, parent: SessionId, child: SessionId) {
        self.kernel.sessions.interrupt(child).await.unwrap();
        wait_for("delegation settled", || async {
            self.delegation_settled(parent, child).await.then_some(())
        })
        .await;
    }

    async fn resume(&self, id: SessionId) {
        self.kernel
            .sessions
            .resume(&RequestCtx::internal(), id, StopScope::Session)
            .await
            .expect("resume");
    }

    async fn turn_ended(&self, id: SessionId, turn: TurnId) {
        wait_for("turn ended", || async {
            let record = self
                .kernel
                .deps
                .store
                .read(move |c| fleet_store::turns::get(c, id, turn))
                .await
                .unwrap();
            record.and_then(|r| r.ended_at).map(|_| ())
        })
        .await;
    }

    async fn actor_idle(&self, id: SessionId) {
        let active = tokio::time::timeout(WAIT, async {
            let read = self.kernel.sessions.queue_active_turn_read(id).await;
            read.await.unwrap()
        })
        .await
        .expect("the live actor acknowledges the turn ended");
        assert_eq!(active, None);
    }

    async fn send(&self, id: SessionId, text: &str) -> TurnId {
        self.kernel
            .sessions
            .send_turn(&RequestCtx::internal(), id, TurnInput::text(text))
            .await
            .expect("send turn")
    }

    /// A person writes to `id`; returns once that turn has ended.
    async fn person_writes(&self, id: SessionId, text: &str) {
        let turn = self.send(id, text).await;
        self.turn_ended(id, turn).await;
    }

    async fn user_texts(&self, id: SessionId) -> Vec<String> {
        let page = self
            .kernel
            .sessions
            .transcript(
                id,
                PageRequest {
                    limit: 500,
                    after: None,
                },
            )
            .await
            .expect("transcript");
        page.items
            .into_iter()
            .filter_map(|item| match item.body {
                ItemBody::Message {
                    role: Role::User,
                    content,
                } => Some(
                    content
                        .iter()
                        .filter_map(|b| match b {
                            ContentBlock::Text { text } => Some(text.as_str()),
                            _ => None,
                        })
                        .collect::<String>(),
                ),
                _ => None,
            })
            .collect()
    }

    /// How often `child`'s report appears across `parent`'s turns.
    async fn mentions(&self, parent: SessionId, child: SessionId) -> usize {
        let line = format!("({child}) finished");
        self.user_texts(parent)
            .await
            .iter()
            .map(|t| t.matches(&line).count())
            .sum()
    }

    /// The person's message is `parent`'s last turn, it leads with the
    /// report of `child`, and no turn anywhere else carried that report.
    async fn assert_report_leads_the_persons_turn(&self, parent: SessionId, child: SessionId) {
        let texts = self.user_texts(parent).await;
        assert_eq!(
            self.mentions(parent, child).await,
            1,
            "reported exactly once: {texts:?}"
        );
        let last = texts.last().expect("a turn");
        assert!(last.starts_with("[delegate update]\n"), "{texts:?}");
        assert!(last.contains(&format!("({child}) finished")), "{texts:?}");
        assert!(last.ends_with("what happened?"), "{texts:?}");
    }

    fn away(&self, id: SessionId) -> Option<Away> {
        self.inner().state.lock().away.get(&id).copied()
    }
}

/// The stop of a parent is processed by the event task only after a reopen
/// loaded what the parent missed. The stop's bookkeeping already ran in
/// the `session_ended` hook, before the session could be reopened (here:
/// before `stop` returned, with the event task held at that very event),
/// and the late event clears nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_seen_late_does_not_clear_what_the_reopen_loaded() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = rig.long_delegate(root).await;
    // Reported to the idle tab, not yet delivered.
    rig.finish(root, child).await;
    assert!(rig.inner().state.lock().notices.contains_key(&root));

    let (at_end, release_end) = rig.inner().gates.end.arm(root);
    let (handled, release_handled) = rig.inner().gates.ended.arm(root);
    rig.kernel.sessions.stop(root).await.unwrap();
    at_end.await.expect("the event task holds at the stop");
    assert!(
        !rig.inner().state.lock().notices.contains_key(&root),
        "cleared by the hook itself, not by the event task"
    );

    rig.resume(root).await;
    let _ = release_end.send(());
    handled.await.expect("the late stop was handled");
    let _ = release_handled.send(());

    rig.person_writes(root, "what happened?").await;
    rig.assert_report_leads_the_persons_turn(root, child).await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transcript_gap_is_visible_in_progress_and_saved_answers() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = rig.long_delegate(root).await;
    rig.kernel
        .deps
        .store
        .write(fleet_store::WriteCmd::PutKv {
            key: fleet_store::kv::transcript_gap_key(child),
            value: vec![1],
        })
        .await
        .unwrap();
    let read = || {
        rig.inner().tool_output(
            root,
            super::args::OutputArgs {
                delegate: child.to_string(),
                generation: None,
                offset: None,
                limit: None,
            },
            None,
        )
    };
    let progress = read().await.unwrap();
    assert_eq!(progress["result_available"], false);
    assert_eq!(
        progress["transcript_notice"],
        crate::sessions::TRANSCRIPT_GAP_NOTICE
    );
    rig.finish(root, child).await;
    let answer = read().await.unwrap();
    assert_eq!(answer["result_available"], true);
    assert_eq!(
        answer["transcript_notice"],
        crate::sessions::TRANSCRIPT_GAP_NOTICE
    );
}

/// The reopen loaded nothing (no delegate had finished), then waited (for
/// room, or for its harness) with the row still `stopped`; a delegate
/// finished meanwhile and its batching timer read the parent as stopped.
/// The report is not dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delegate_that_finishes_while_the_reopen_waits_is_not_dropped() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = rig.long_delegate(root).await;
    rig.kernel.sessions.stop(root).await.unwrap();

    let (reached, release) = rig.kernel.sessions.open_gate().arm(root);
    let kernel = Arc::clone(&rig.kernel);
    let reopen = tokio::spawn(async move {
        kernel
            .sessions
            .resume(&RequestCtx::internal(), root, StopScope::Session)
            .await
    });
    reached.await.expect("the reopen was admitted");
    assert_eq!(rig.state(root).await, SessionState::Stopped);

    rig.finish(root, child).await;
    // Its timer fires while the row still reads `stopped`: kept.
    assert_eq!(rig.inner().deliver_now(root).await, Some(Delivery::Held));

    let _ = release.send(());
    reopen.await.unwrap().expect("resume");
    rig.person_writes(root, "what happened?").await;
    rig.assert_report_leads_the_persons_turn(root, child).await;
    rig.kernel.shutdown().await;
}

/// Another agent messages the reopened tab before the person does. Its turn
/// carries the message, not the person's reports.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_agent_message_to_a_reopened_tab_leaves_the_reports_for_the_person() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let peer = rig.root().await;
    let child = rig.long_delegate(root).await;
    rig.kernel.sessions.stop(root).await.unwrap();
    rig.finish(root, child).await;
    rig.resume(root).await;

    let out = rig
        .tool(
            peer,
            "fleet_send_message",
            json!({"to": root.to_string(), "message": "ping from a peer"}),
        )
        .await;
    assert_eq!(out["delivery"], "started_turn", "{out}");
    let agent_turn = wait_for("the peer's turn", || async {
        rig.user_texts(root).await.first().cloned()
    })
    .await;
    assert!(
        agent_turn.starts_with("[message from agent session")
            && !agent_turn.contains("[delegate update]"),
        "{agent_turn}"
    );
    rig.wait_state(root, &SessionState::Idle).await;

    rig.person_writes(root, "what happened?").await;
    rig.assert_report_leads_the_persons_turn(root, child).await;
    rig.kernel.shutdown().await;
}

/// Another agent messages a parked tab. By default the message wakes it, and
/// its turn carries the message, not the person's reports. With `wake: false`,
/// or when the wake fails, the message waits for the next turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_agent_message_wakes_a_parked_tab_and_leaves_the_reports_for_the_person() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let peer = rig.root().await;
    let child = rig.long_delegate(root).await;
    rig.kernel.sessions.stop(root).await.unwrap();
    rig.finish(root, child).await;
    rig.resume(root).await;
    rig.kernel.sessions.park(root).await.unwrap();

    let out = rig
        .tool(
            peer,
            "fleet_send_message",
            json!({"to": root.to_string(), "message": "wake from a peer"}),
        )
        .await;
    assert_eq!(out["delivery"], "started_turn", "{out}");
    assert!(out.get("note").is_none(), "{out}");
    let agent_turn = wait_for("the peer's turn", || async {
        rig.user_texts(root).await.first().cloned()
    })
    .await;
    assert!(
        agent_turn.starts_with("[message from agent session")
            && agent_turn.contains("wake from a peer")
            && !agent_turn.contains("[delegate update]"),
        "{agent_turn}"
    );
    rig.wait_state(root, &SessionState::Idle).await;
    rig.person_writes(root, "what happened?").await;
    rig.assert_report_leads_the_persons_turn(root, child).await;
    rig.kernel.shutdown().await;
}

/// With `wake: false`, or when the wake fails, a message to a parked session
/// waits for its next turn, and the receipt says why it was not woken.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_agent_message_that_does_not_wake_a_parked_tab_is_held() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let peer = rig.root().await;
    rig.person_writes(root, "hello").await;
    rig.kernel.sessions.park(root).await.unwrap();
    let turns = rig.user_texts(root).await.len();
    let out = rig
        .tool(
            peer,
            "fleet_send_message",
            json!({"to": root.to_string(), "message": "held note", "wake": false}),
        )
        .await;
    assert_eq!(out["delivery"], "held_until_next_turn", "{out}");
    assert!(out.get("note").is_none(), "{out}");

    // A wake that fails holds the message too, and says why.
    *rig.probe.fail_open.lock() = Some(root);
    let out = rig
        .tool(
            peer,
            "fleet_send_message",
            json!({"to": root.to_string(), "message": "unwoken note"}),
        )
        .await;
    assert_eq!(out["delivery"], "held_until_next_turn", "{out}");
    // The note holds a fixed code.
    assert_eq!(
        out["note"], "not woken (runtime_error); the message is held for its next turn",
        "{out}"
    );
    assert_eq!(rig.state(root).await, SessionState::Parked);
    assert_eq!(rig.user_texts(root).await.len(), turns, "no turn started");

    rig.person_writes(root, "back again").await;
    let last = rig.user_texts(root).await.pop().unwrap();
    let (held, unwoken, person) = (
        last.find("held note").expect("held"),
        last.find("unwoken note").expect("unwoken"),
        last.find("back again").expect("person"),
    );
    assert!(held < unwoken && unwoken < person, "{last}");
    rig.kernel.shutdown().await;
}

/// Another agent's message does not wake a parked delegate: it waits for the
/// delegate's next turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_agent_message_to_a_parked_delegate_is_held() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let peer = rig.root().await;
    let child = rig.long_delegate(root).await;
    rig.finish(root, child).await;
    rig.wait_state(child, &SessionState::Idle).await;
    rig.kernel.sessions.park(child).await.unwrap();
    let turns = rig.user_texts(child).await.len();
    let out = rig
        .tool(
            peer,
            "fleet_send_message",
            json!({"to": child.to_string(), "message": "for the delegate"}),
        )
        .await;
    assert_eq!(out["delivery"], "held_until_next_turn", "{out}");
    assert!(out.get("note").is_none(), "{out}");
    assert_eq!(rig.state(child).await, SessionState::Parked);
    assert_eq!(rig.user_texts(child).await.len(), turns, "no turn started");
    rig.kernel.shutdown().await;
}

/// The wake checks the sender's authority at delivery; a refused wake is an
/// error and holds nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wake_refused_at_delivery_is_refused_and_holds_nothing() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let peer = rig.root().await;
    rig.person_writes(root, "hello").await;
    rig.kernel.sessions.park(root).await.unwrap();
    let (sending, send) = rig.inner().gates.peer_sending.arm(root);
    let kernel = Arc::clone(&rig.kernel);
    let call = tokio::spawn(async move {
        kernel
            .broker
            .tool_host(peer)
            .call(
                ToolCallCtx::default(),
                "fleet_send_message",
                json!({"to": root, "message": "narrowed note"}),
            )
            .await
    });
    tokio::time::timeout(WAIT, sending)
        .await
        .expect("the wake reached delivery")
        .unwrap();
    rig.kernel
        .sessions
        .update_settings(
            root,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(fleet_core::model::PermissionMode::FullAccess),
            None,
        )
        .await
        .unwrap();
    send.send(()).unwrap();
    let reply = call.await.unwrap();
    assert!(
        reply.is_error && reply.text.contains("more autonomy"),
        "{}",
        reply.text
    );
    assert_eq!(rig.state(root).await, SessionState::Parked);
    rig.person_writes(root, "back again").await;
    assert!(
        !rig.user_texts(root)
            .await
            .iter()
            .any(|t| t.contains("narrowed note")),
        "nothing was delivered or held"
    );
    rig.kernel.shutdown().await;
}

fn peer_wake(
    rig: &Rig,
    from: SessionId,
    to: SessionId,
    text: &'static str,
) -> tokio::task::JoinHandle<fleet_harness::ToolOutput> {
    let kernel = Arc::clone(&rig.kernel);
    tokio::spawn(async move {
        kernel
            .broker
            .tool_host(from)
            .call(
                ToolCallCtx::default(),
                "fleet_send_message",
                json!({"to": to, "message": text}),
            )
            .await
    })
}

async fn narrow_peer(rig: &Rig, peer: SessionId) {
    rig.kernel
        .sessions
        .update_settings(
            peer,
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
            Some(fleet_core::model::PermissionMode::Ask),
            None,
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn peer_wake_with_unknown_outcome_holds_no_message() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let recipient = rig.root_with("fake:chunks=1,steer=1").await;
        let opener = rig.root().await;
        let peer = rig.root().await;
        rig.kernel.sessions.park(recipient).await.unwrap();
        *rig.probe.fail_peer_steer.lock() = Some(recipient);
        let (opening, release_open) = rig.kernel.sessions.open_gate().arm(recipient);
        let winner = peer_wake(&rig, opener, recipient, "!wait");
        opening.await.unwrap();
        let (reading, release_read) = rig.inner().gates.peer_conflict_read.arm(recipient);
        let competing = peer_wake(&rig, peer, recipient, "competing mail");
        reading.await.unwrap();
        release_open.send(()).unwrap();
        let opened = winner.await.unwrap();
        assert!(!opened.is_error, "{}", opened.text);
        let turn = wait_for("the winning wake to run", || async {
            match rig.state(recipient).await {
                SessionState::Running { turn } => Some(turn),
                _ => None,
            }
        })
        .await;
        release_read.send(()).unwrap();
        let reply = competing.await.unwrap();
        let mail_held = rig.inner().state.lock().mail.contains_key(&recipient);
        let fault_used = rig.probe.fail_peer_steer.lock().is_none();
        if mail_held || !fault_used {
            rig.kernel.shutdown().await;
        }
        assert!(
            fault_used,
            "the competing wake must reach the synthetic steer"
        );
        assert!(!mail_held, "An unknown outcome leaves no held message");
        rig.end_person_send_turn(recipient, turn).await;
        rig.wait_state(recipient, &SessionState::Idle).await;
        rig.person_writes(recipient, "next turn").await;
        let later = rig.user_texts(recipient).await;
        rig.kernel.shutdown().await;

        assert!(reply.is_error && reply.text.contains("outcome unknown"));
        assert!(
            !later.iter().any(|text| text.contains("competing mail")),
            "An unknown outcome leaves no message for a later turn."
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn peer_wake_retry_rechecks_authority_before_driver_open() {
    use fleet_core::model::PermissionMode;

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let recipient = rig
            .root_with_mode(
                HarnessKind::Fake,
                "fake:chunks=1",
                Some(PermissionMode::FullAccess),
            )
            .await;
        let peer = rig
            .root_with_mode(
                HarnessKind::Fake,
                "fake:chunks=1",
                Some(PermissionMode::FullAccess),
            )
            .await;
        rig.kernel.sessions.park(recipient).await.unwrap();
        rig.kernel.sessions.reopen_first_turn().arm(recipient);
        let (retrying, release_retry) = rig.kernel.sessions.reopen_gate().arm(recipient);
        let call = peer_wake(&rig, peer, recipient, "retry mail");
        retrying.await.unwrap();
        *rig.probe.fail_open.lock() = Some(recipient);
        let (starting, release_start) = rig.kernel.sessions.starting_gate().arm(recipient);
        release_retry.send(()).unwrap();
        starting.await.unwrap();
        narrow_peer(&rig, peer).await;
        release_start.send(()).unwrap();
        let reply = call.await.unwrap();
        let probe = *rig.probe.fail_open.lock();
        let state = rig.state(recipient).await;
        let mail_held = rig.inner().state.lock().mail.contains_key(&recipient);
        rig.kernel.shutdown().await;

        assert_eq!(
            probe,
            Some(recipient),
            "A refused request starts no launch."
        );
        assert!(reply.is_error && reply.text.contains("policy_blocked"));
        assert_eq!(state, SessionState::Parked);
        assert!(!mail_held);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn chosen_model_peer_wake_retry_rechecks_authority_before_driver_open() {
    use fleet_core::model::{ModelHold, PermissionMode};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let recipient = rig
            .root_with_mode(
                HarnessKind::Fake,
                "fake:chunks=1",
                Some(PermissionMode::FullAccess),
            )
            .await;
        let peer = rig
            .root_with_mode(
                HarnessKind::Fake,
                "fake:chunks=1",
                Some(PermissionMode::FullAccess),
            )
            .await;
        rig.kernel.sessions.park(recipient).await.unwrap();
        let mut saved = rig.kernel.sessions.get(recipient).await.unwrap();
        saved.model = Some("fake-fast".into());
        saved.model_hold = Some(Box::new(ModelHold {
            chosen: true,
            ..ModelHold::new("the model needs confirmation", None, None)
        }));
        rig.inner()
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertSession(saved))
            .await
            .unwrap();

        rig.kernel.sessions.reopen_first_turn().arm(recipient);
        let (retrying, release_retry) = rig.kernel.sessions.reopen_gate().arm(recipient);
        let call = peer_wake(&rig, peer, recipient, "retry mail");
        retrying.await.unwrap();
        let saved = rig.kernel.sessions.get(recipient).await.unwrap();
        assert_eq!(saved.model.as_deref(), Some("fake-fast"));
        assert!(saved.model_hold.is_none());
        assert!(saved.model_choice_attempt().is_none());

        *rig.probe.fail_open.lock() = Some(recipient);
        let (starting, release_start) = rig.kernel.sessions.starting_gate().arm(recipient);
        release_retry.send(()).unwrap();
        starting.await.unwrap();
        narrow_peer(&rig, peer).await;
        release_start.send(()).unwrap();
        let reply = call.await.unwrap();
        let probe = *rig.probe.fail_open.lock();
        let state = rig.state(recipient).await;
        let mail_held = rig.inner().state.lock().mail.contains_key(&recipient);
        rig.kernel.shutdown().await;

        assert_eq!(
            probe,
            Some(recipient),
            "A refused request starts no launch."
        );
        assert!(reply.is_error && reply.text.contains("policy_blocked"));
        assert_eq!(state, SessionState::Parked);
        assert!(!mail_held);
    })
    .await
    .unwrap();
}

async fn park_for_handoff(rig: &Rig, recipient: SessionId) {
    rig.kernel.sessions.park(recipient).await.unwrap();
    queue_handoff(rig, recipient, HarnessKind::Codex).await;
}

async fn queue_handoff(rig: &Rig, recipient: SessionId, kind: HarnessKind) {
    let queued = rig
        .kernel
        .sessions
        .queue_handoff(
            true,
            recipient,
            fleet_protocol::HandoffChange::Queue {
                harness: HarnessRef::new(kind),
                force: false,
                covers: None,
            },
            fleet_core::Change::Keep,
            fleet_core::Change::Keep,
        )
        .await
        .unwrap();
    assert_eq!(queued.handoff.unwrap().pending.unwrap().harness.kind, kind);
}

#[tokio::test]
async fn chosen_model_peer_handoff_rechecks_authority_before_driver_open() {
    use fleet_core::model::{ModelHold, PermissionMode};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let recipient = rig
            .root_with_mode(
                HarnessKind::Fake,
                "fake:chunks=1",
                Some(PermissionMode::FullAccess),
            )
            .await;
        let peer = rig
            .root_with_mode(
                HarnessKind::Fake,
                "fake:chunks=1",
                Some(PermissionMode::FullAccess),
            )
            .await;
        park_for_handoff(&rig, recipient).await;
        let mut saved = rig.kernel.sessions.get(recipient).await.unwrap();
        saved.model = Some("fake-fast".into());
        saved.model_hold = Some(Box::new(ModelHold {
            chosen: true,
            ..ModelHold::new("the model needs confirmation", None, None)
        }));
        rig.inner()
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertSession(saved))
            .await
            .unwrap();

        *rig.probe.fail_open.lock() = Some(recipient);
        let (starting, release_start) = rig.kernel.sessions.starting_gate().arm(recipient);
        let call = peer_wake(&rig, peer, recipient, "retry mail");
        starting.await.unwrap();
        narrow_peer(&rig, peer).await;
        release_start.send(()).unwrap();
        let reply = call.await.unwrap();
        let probe = *rig.probe.fail_open.lock();
        let saved = rig.kernel.sessions.get(recipient).await.unwrap();
        let mail_held = rig.inner().state.lock().mail.contains_key(&recipient);
        rig.kernel.shutdown().await;

        assert_eq!(
            probe,
            Some(recipient),
            "A refused request starts no launch."
        );
        assert!(reply.is_error && reply.text.contains("policy_blocked"));
        assert_eq!(saved.harness.kind, HarnessKind::Fake);
        assert_eq!(saved.state, SessionState::Parked);
        assert!(!mail_held);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn guarded_delegate_handoff_rechecks_authority_before_driver_open() {
    use fleet_core::event::Provenance;
    use fleet_core::model::PermissionMode;

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig
            .root_with_mode(
                HarnessKind::Fake,
                "fake:chunks=1",
                Some(PermissionMode::FullAccess),
            )
            .await;
        let recipient = rig.long_delegate(parent).await;
        rig.finish(parent, recipient).await;
        rig.wait_state(recipient, &SessionState::Idle).await;
        rig.kernel
            .sessions
            .update_settings(
                recipient,
                fleet_core::Change::Keep,
                fleet_core::Change::Keep,
                Some(PermissionMode::FullAccess),
                None,
            )
            .await
            .unwrap();
        park_for_handoff(&rig, recipient).await;
        let saved = rig.kernel.sessions.get(recipient).await.unwrap();
        assert_eq!(saved.parent, Some(parent));
        assert!(saved.model_hold.is_none());
        let guard = rig.inner().queued_guard(
            parent,
            recipient,
            crate::reach::QueuedAuthority {
                floor: PermissionMode::FullAccess,
                processes: crate::reach::HarnessProcesses::default(),
                senders: vec![parent],
                followups: Vec::new(),
            },
        );

        *rig.probe.fail_open.lock() = Some(recipient);
        let (starting, release_start) = rig.kernel.sessions.starting_gate().arm(recipient);
        let kernel = Arc::clone(&rig.kernel);
        let call = tokio::spawn(async move {
            kernel
                .sessions
                .send_turn_as_guarded(
                    &RequestCtx::internal(),
                    recipient,
                    TurnInput::text("retry mail"),
                    Provenance::Agent { from: parent },
                    Some(guard),
                )
                .await
        });
        starting.await.unwrap();
        narrow_peer(&rig, parent).await;
        release_start.send(()).unwrap();
        let error = call.await.unwrap().unwrap_err();
        let probe = *rig.probe.fail_open.lock();
        let saved = rig.kernel.sessions.get(recipient).await.unwrap();
        rig.kernel.shutdown().await;

        assert_eq!(
            probe,
            Some(recipient),
            "A refused request starts no launch."
        );
        assert_eq!(error.code, fleet_protocol::error::ErrorCode::Unauthorized);
        assert!(error.not_sent);
        assert_eq!(saved.harness.kind, HarnessKind::Fake);
        assert_eq!(saved.state, SessionState::Parked);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn competing_peer_wake_reports_opening_in_progress() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let recipient = rig.root().await;
        let opener = rig.root().await;
        let peer = rig.root().await;
        rig.kernel.sessions.park(recipient).await.unwrap();
        let (opening, release) = rig.kernel.sessions.open_gate().arm(recipient);
        let winner = peer_wake(&rig, opener, recipient, "open the session");
        opening.await.unwrap();
        let reply = peer_wake(&rig, peer, recipient, "held mail").await.unwrap();
        let mail_held = rig.inner().state.lock().mail.contains_key(&recipient);
        release.send(()).unwrap();
        let opened = winner.await.unwrap();
        rig.kernel.shutdown().await;

        assert!(!opened.is_error, "{}", opened.text);
        assert!(!reply.is_error, "{}", reply.text);
        let receipt: Value = serde_json::from_str(&reply.text).unwrap();
        assert_eq!(receipt["delivery"], "held_until_next_turn");
        assert!(mail_held);
        let note = receipt["note"].as_str().unwrap_or_default();
        assert!(
            note.contains("wake is in progress") && !note.contains("not woken"),
            "the hold note must say a wake is in progress: {note}"
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn peer_wake_holds_mail_after_saved_speed_refusal() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let recipient = rig.root().await;
        let peer = rig.root().await;
        rig.kernel.sessions.park(recipient).await.unwrap();
        let mut saved = rig.kernel.sessions.get(recipient).await.unwrap();
        saved.model = Some("fake-fast".into());
        saved.speed = fleet_core::SessionSpeed::Ultrafast;
        rig.inner()
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertSession(saved))
            .await
            .unwrap();
        *rig.probe.advertise_speed.lock() = true;
        *rig.probe.fail_open.lock() = Some(recipient);

        let reply = peer_wake(&rig, peer, recipient, "saved setting refusal")
            .await
            .unwrap();
        let receipt: Value = serde_json::from_str(&reply.text).unwrap();
        let probe = *rig.probe.fail_open.lock();
        let state = rig.state(recipient).await;
        let mail_held = rig.inner().state.lock().mail.contains_key(&recipient);
        rig.kernel.shutdown().await;

        assert_eq!(
            probe,
            Some(recipient),
            "A refused request starts no launch."
        );
        assert_eq!(state, SessionState::Parked);
        assert_eq!(
            receipt["delivery"], "held_until_next_turn",
            "{}",
            reply.text
        );
        assert!(!reply.is_error);
        assert!(mail_held);
    })
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn chosen_model_peer_wake_holds_mail_after_build_refusal() {
    use fleet_core::model::ModelHold;
    use std::os::unix::fs::PermissionsExt as _;

    tokio::time::timeout(WAIT, async {
        let mut rig = Rig::new().await;
        let recipient = rig.root().await;
        let unguarded = rig.root().await;
        let peer = rig.root().await;
        for target in [recipient, unguarded] {
            rig.kernel.sessions.park(target).await.unwrap();
            let mut saved = rig.kernel.sessions.get(target).await.unwrap();
            saved.model = Some("fake-fast".into());
            saved.model_hold = Some(Box::new(ModelHold {
                chosen: true,
                ..ModelHold::new("the model needs confirmation", None, None)
            }));
            rig.inner()
                .deps
                .store
                .write(fleet_store::WriteCmd::UpsertSession(saved))
                .await
                .unwrap();
        }
        let bin = rig.home.join("probe-ferric/bin");
        std::fs::create_dir_all(&bin).unwrap();
        for name in ["ferric", "cargo"] {
            let file = bin.join(name);
            std::fs::write(&file, "").unwrap();
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        rig.restart().await;
        rig.resume(peer).await;
        std::fs::set_permissions(bin.join("cargo"), std::fs::Permissions::from_mode(0o600))
            .unwrap();

        *rig.probe.fail_open.lock() = Some(recipient);
        let reply = peer_wake(&rig, peer, recipient, "build refusal")
            .await
            .unwrap();
        let probe = *rig.probe.fail_open.lock();
        let state = rig.state(recipient).await;
        let mail_held = rig.inner().state.lock().mail.contains_key(&recipient);
        *rig.probe.fail_open.lock() = Some(unguarded);
        let error = rig
            .kernel
            .sessions
            .send_turn(
                &RequestCtx::internal(),
                unguarded,
                TurnInput::text("build refusal"),
            )
            .await
            .unwrap_err();
        let unguarded_probe = *rig.probe.fail_open.lock();
        rig.kernel.shutdown().await;

        assert_eq!(error.code, fleet_protocol::error::ErrorCode::Unavailable);
        assert_eq!(unguarded_probe, Some(unguarded));
        assert_eq!(
            probe,
            Some(recipient),
            "A refused request starts no launch."
        );
        let receipt: Value = serde_json::from_str(&reply.text).unwrap();
        assert_eq!(receipt["delivery"], "held_until_next_turn");
        assert!(!reply.is_error);
        assert_eq!(state, SessionState::Parked);
        assert!(mail_held);
        assert!(error.not_sent);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn peer_wake_holds_mail_after_restore_sign_in_refusal() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::with_policy(quiet(), None, false).await;
        let recipient = rig.root().await;
        let peer = rig.root().await;
        rig.kernel.sessions.park(recipient).await.unwrap();
        let mut saved = rig.kernel.sessions.get(recipient).await.unwrap();
        assert!(saved.native.id.is_some());
        saved.harness.kind = HarnessKind::Acp;
        rig.inner()
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertSession(saved))
            .await
            .unwrap();
        *rig.probe.refuse_restore_auth.lock() = Some(recipient);

        let reply = peer_wake(&rig, peer, recipient, "provider refusal")
            .await
            .unwrap();
        let receipt: Value = serde_json::from_str(&reply.text).unwrap();
        let probe = *rig.probe.refuse_restore_auth.lock();
        let state = rig.state(recipient).await;
        let texts = rig.user_texts(recipient).await;
        let mail_held = rig.inner().state.lock().mail.contains_key(&recipient);
        rig.kernel.shutdown().await;

        assert_eq!(probe, None);
        assert_eq!(texts, Vec::<String>::new());
        assert_eq!(state, SessionState::Parked);
        assert_eq!(mail_held, !reply.is_error);
        assert_eq!(
            receipt["delivery"], "held_until_next_turn",
            "{}",
            reply.text
        );
        assert!(!reply.is_error);
        assert!(mail_held);
    })
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn peer_wake_separates_unsent_refusal_from_policy() {
    use fleet_core::model::PermissionMode;
    use std::os::unix::fs::PermissionsExt as _;

    tokio::time::timeout(WAIT, async {
        let mut rig = Rig::with_policy(quiet(), None, false).await;
        let late = rig
            .root_with_mode(
                HarnessKind::Fake,
                "fake:chunks=1",
                Some(PermissionMode::FullAccess),
            )
            .await;
        let peer = rig
            .root_with_mode(
                HarnessKind::Fake,
                "fake:chunks=1",
                Some(PermissionMode::FullAccess),
            )
            .await;
        let provider = rig.root().await;
        let policy = rig.root().await;
        let build = rig.root().await;
        let build_peer = rig.root().await;
        for target in [late, provider, policy, build] {
            rig.kernel.sessions.park(target).await.unwrap();
        }

        let (dispatching, release) = rig.kernel.sessions.before_first_turn_dispatch().arm(late);
        let send = peer_wake(&rig, peer, late, "late refusal");
        dispatching.await.unwrap();
        narrow_peer(&rig, peer).await;
        release.send(()).unwrap();
        let late_reply = send.await.unwrap();

        *rig.probe.refuse_open_auth.lock() = Some(provider);
        let provider_reply = peer_wake(&rig, build_peer, provider, "provider refusal")
            .await
            .unwrap();
        assert!(rig.probe.refuse_open_auth.lock().is_none());

        let mut saved = rig.kernel.sessions.get(policy).await.unwrap();
        saved.harness = HarnessRef {
            kind: HarnessKind::Acp,
            agent: Some("antigravity".into()),
        };
        rig.inner()
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertSession(saved))
            .await
            .unwrap();
        let policy_reply = peer_wake(&rig, build_peer, policy, "launch rule")
            .await
            .unwrap();
        let has_mail = |target| rig.inner().state.lock().mail.contains_key(&target);
        let (late_mail, provider_mail, policy_mail) =
            (has_mail(late), has_mail(provider), has_mail(policy));

        let bin = rig.home.join("probe-ferric/bin");
        std::fs::create_dir_all(&bin).unwrap();
        for name in ["ferric", "cargo"] {
            let file = bin.join(name);
            std::fs::write(&file, "").unwrap();
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        rig.restart().await;
        rig.resume(build_peer).await;
        std::fs::set_permissions(bin.join("cargo"), std::fs::Permissions::from_mode(0o600))
            .unwrap();
        *rig.probe.fail_open.lock() = Some(build);
        let build_reply = peer_wake(&rig, build_peer, build, "build refusal")
            .await
            .unwrap();
        let build_mail = rig.inner().state.lock().mail.contains_key(&build);
        assert_eq!(
            *rig.probe.fail_open.lock(),
            Some(build),
            "A refused request starts no launch."
        );
        rig.kernel.shutdown().await;

        let late_body: Value = serde_json::from_str(&late_reply.text).unwrap();
        assert_eq!(
            late_body["error"]["code"], "policy_blocked",
            "a late authority refusal must report policy_blocked"
        );
        assert!(
            late_reply.is_error && !late_mail,
            "authority refusal must not leave mail"
        );
        let policy_body: Value = serde_json::from_str(&policy_reply.text).unwrap();
        assert_eq!(policy_body["error"]["code"], "policy_blocked");
        assert!(
            policy_reply.is_error && !policy_mail,
            "launch policy must not leave mail"
        );
        for (reply, mail_held) in [(provider_reply, provider_mail), (build_reply, build_mail)] {
            assert!(
                !reply.is_error,
                "a known unsent non-policy refusal must be held: {}",
                reply.text
            );
            let receipt: Value = serde_json::from_str(&reply.text).unwrap();
            assert_eq!(receipt["delivery"], "held_until_next_turn");
            assert!(mail_held, "a hold receipt must leave mail");
        }
    })
    .await
    .unwrap();
}

/// A wake whose turn may have reached the agent is an error, and the message
/// is not held for a second delivery.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wake_with_an_unknown_outcome_is_not_held_again() {
    let rig = Rig::new().await;
    let root = rig.root_with("fake:chunks=1,dispatch_gate=1").await;
    let peer = rig.root().await;
    rig.person_writes(root, "hello").await;
    rig.kernel.sessions.park(root).await.unwrap();
    let (transport, mut sends) = tokio::sync::mpsc::unbounded_channel();
    *rig.probe.dispatch.lock() = Some(transport);
    let kernel = Arc::clone(&rig.kernel);
    let call = tokio::spawn(async move {
        kernel
            .broker
            .tool_host(peer)
            .call(
                ToolCallCtx::default(),
                "fleet_send_message",
                json!({"to": root, "message": "unknown note"}),
            )
            .await
    });
    let sent = tokio::time::timeout(WAIT, sends.recv())
        .await
        .expect("the wake dispatched")
        .unwrap();
    sent.reply
        .send(Err(HarnessError::Protocol("synthetic start error".into())))
        .unwrap();
    let reply = call.await.unwrap();
    assert!(
        reply.is_error
            && reply
                .text
                .contains("outcome unknown: do not resend blindly"),
        "{}",
        reply.text
    );

    let kernel = Arc::clone(&rig.kernel);
    let person = tokio::spawn(async move {
        kernel
            .sessions
            .send_turn(&RequestCtx::internal(), root, TurnInput::text("back again"))
            .await
    });
    let next = tokio::time::timeout(WAIT, sends.recv())
        .await
        .expect("the person's turn dispatched")
        .unwrap();
    let text = format!("{:?}", next.input.content);
    next.reply.send(Ok(())).unwrap();
    person.await.unwrap().unwrap();
    assert!(
        text.contains("back again") && !text.contains("unknown note"),
        "{text}"
    );
    rig.kernel.shutdown().await;
}

/// The sender's authority gates the launch of a wake: a refusal there leaves
/// the recipient parked, not open without a turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wake_refused_at_launch_leaves_the_recipient_parked() {
    use fleet_core::model::PermissionMode;
    let rig = Rig::new().await;
    let full = Some(PermissionMode::FullAccess);
    let root = rig
        .root_with_mode(HarnessKind::Fake, "fake:chunks=1", full)
        .await;
    let peer = rig
        .root_with_mode(HarnessKind::Fake, "fake:chunks=1", full)
        .await;
    let mode = |id, mode| {
        let sessions = &rig.kernel.sessions;
        async move {
            let keep = || fleet_core::Change::Keep;
            sessions
                .update_settings(id, keep(), keep(), Some(mode), None)
                .await
                .unwrap();
        }
    };
    rig.person_writes(root, "hello").await;
    rig.kernel.sessions.park(root).await.unwrap();
    let turns = rig.user_texts(root).await.len();
    let (prepared, release) = rig.kernel.sessions.reopen_prepared_pause().arm(root);
    let kernel = Arc::clone(&rig.kernel);
    let call = tokio::spawn(async move {
        kernel
            .broker
            .tool_host(peer)
            .call(
                ToolCallCtx::default(),
                "fleet_send_message",
                json!({"to": root, "message": "launch note"}),
            )
            .await
    });
    tokio::time::timeout(WAIT, prepared)
        .await
        .expect("the wake reached the launch")
        .unwrap();
    *rig.probe.fail_open.lock() = Some(root);
    mode(peer, PermissionMode::Ask).await;
    release.send(()).unwrap();
    let reply = call.await.unwrap();
    assert_eq!(
        *rig.probe.fail_open.lock(),
        Some(root),
        "A refused request starts no launch."
    );
    assert_eq!(
        rig.state(root).await,
        SessionState::Parked,
        "{}",
        reply.text
    );
    assert!(reply.is_error, "{}", reply.text);
    assert_eq!(rig.user_texts(root).await.len(), turns, "no turn started");
    rig.kernel.shutdown().await;
}

/// A stop is a refusal, not an accepted hold. A wake that fails after the
/// recipient parked holds the message with a note.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wake_follows_the_state_after_a_refusal() {
    let rig = Rig::new().await;
    let stopped = rig.root().await;
    let parked = rig.root().await;
    let peer = rig.root().await;
    rig.person_writes(stopped, "hello").await;
    rig.person_writes(parked, "hello").await;
    rig.kernel.sessions.park(stopped).await.unwrap();
    let send = |to: SessionId, message: &'static str| {
        let kernel = Arc::clone(&rig.kernel);
        tokio::spawn(async move {
            kernel
                .broker
                .tool_host(peer)
                .call(
                    ToolCallCtx::default(),
                    "fleet_send_message",
                    json!({"to": to, "message": message}),
                )
                .await
        })
    };

    let (sending, resume) = rig.inner().gates.peer_sending.arm(stopped);
    let call = send(stopped, "stopped note");
    tokio::time::timeout(WAIT, sending).await.unwrap().unwrap();
    rig.kernel.sessions.stop(stopped).await.unwrap();
    resume.send(()).unwrap();
    let to_stopped = call.await.unwrap();

    let (sending, resume) = rig.inner().gates.peer_sending.arm(parked);
    let call = send(parked, "parked note");
    tokio::time::timeout(WAIT, sending).await.unwrap().unwrap();
    rig.kernel.sessions.park(parked).await.unwrap();
    *rig.probe.fail_open.lock() = Some(parked);
    resume.send(()).unwrap();
    let to_parked = call.await.unwrap();
    let held = serde_json::from_str::<Value>(&to_parked.text).ok();

    assert!(
        to_stopped.is_error
            && !to_parked.is_error
            && held
                .as_ref()
                .is_some_and(|out| out["delivery"] == "held_until_next_turn"
                    && out["note"]
                        == "not woken (runtime_error); the message is held for its next turn"),
        "stop: {}; idle then parked: {}",
        to_stopped.text,
        to_parked.text
    );
    assert_eq!(rig.state(parked).await, SessionState::Parked);
    rig.kernel.shutdown().await;
}

/// A peer message never resumes a parked delegate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delegate_that_parks_before_a_peer_message_is_not_resumed() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let peer = rig.root().await;
    let child = rig.long_delegate(root).await;
    rig.finish(root, child).await;
    rig.wait_state(child, &SessionState::Idle).await;
    let turns = rig.user_texts(child).await.len();
    let (sending, resume) = rig.inner().gates.peer_sending.arm(child);
    let kernel = Arc::clone(&rig.kernel);
    let call = tokio::spawn(async move {
        kernel
            .broker
            .tool_host(peer)
            .call(
                ToolCallCtx::default(),
                "fleet_send_message",
                json!({"to": child, "message": "late note"}),
            )
            .await
    });
    tokio::time::timeout(WAIT, sending).await.unwrap().unwrap();
    rig.kernel.sessions.park(child).await.unwrap();
    resume.send(()).unwrap();
    let reply = call.await.unwrap();
    assert!(!reply.is_error, "{}", reply.text);
    let out: Value = serde_json::from_str(&reply.text).unwrap();
    assert_eq!(out["delivery"], "held_until_next_turn", "{out}");
    assert!(out.get("note").is_none(), "{out}");
    assert_eq!(rig.state(child).await, SessionState::Parked);
    assert_eq!(rig.user_texts(child).await.len(), turns, "no turn started");
    rig.kernel.shutdown().await;
}

/// A parked tab whose delegate finished is opened with `resume_session`
/// (no turn); then its batching timer fires.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parked_tab_opened_without_a_turn_keeps_its_reports_for_the_person() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = rig.long_delegate(root).await;
    rig.kernel.sessions.park(root).await.unwrap();
    rig.finish(root, child).await;
    rig.resume(root).await;
    assert_eq!(rig.state(root).await, SessionState::Idle);

    // Its timer fires now, with the tab idle and nobody writing.
    assert_eq!(rig.inner().deliver_now(root).await, Some(Delivery::Held));

    rig.person_writes(root, "what happened?").await;
    rig.assert_report_leads_the_persons_turn(root, child).await;
    rig.kernel.shutdown().await;
}

/// A notice turn is being sent (entries taken) when the tab is stopped and
/// at once reopened. The reopen loaded the same report again; the held
/// send, finding its batch gone, sends nothing (it would otherwise go out
/// as a turn of its own into the reopened, idle tab), and the report waits
/// for the person, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_notice_send_in_flight_across_a_stop_and_reopen_is_not_listed_twice() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = rig.long_delegate(root).await;
    rig.finish(root, child).await;

    let (taken, release) = rig.inner().gates.send.arm(root);
    let inner = Arc::clone(rig.inner());
    let send = tokio::spawn(async move { inner.deliver_now(root).await });
    taken.await.expect("the delivery took the report");

    rig.kernel.sessions.stop(root).await.unwrap();
    rig.resume(root).await;
    assert_eq!(rig.state(root).await, SessionState::Idle);
    let _ = release.send(());
    assert_eq!(send.await.unwrap(), Some(Delivery::Held));

    rig.person_writes(root, "what happened?").await;
    rig.assert_report_leads_the_persons_turn(root, child).await;
    rig.kernel.shutdown().await;
}

/// A delegate settles between the delivery taking a batch and sending it:
/// the batch's notice still counts it, so it never says every report is in
/// while one is queued for the next notice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_notice_counts_a_delegate_that_settles_while_it_is_sent() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let first = rig.long_delegate(root).await;
    let second = rig.long_delegate(root).await;
    rig.finish(root, first).await;

    let (taken, release) = rig.inner().gates.send.arm(root);
    let inner = Arc::clone(rig.inner());
    let send = tokio::spawn(async move { inner.deliver_now(root).await });
    taken.await.expect("the delivery took the first report");
    rig.finish(root, second).await;
    let _ = release.send(());
    assert_eq!(send.await.unwrap(), Some(Delivery::Delivered));
    let texts = wait_for("the first notice turn", || async {
        let texts = rig.user_texts(root).await;
        (!texts.is_empty()).then_some(texts)
    })
    .await;
    assert!(
        texts[0].contains(&format!("({first}) finished")),
        "{texts:?}"
    );
    assert!(
        texts[0].contains("(1 of your delegates is still running; its notice will come)"),
        "{texts:?}"
    );
    rig.kernel.shutdown().await;
}

/// A tree stop settles a waiting delegate's last delegate silently
/// (`ancestor_stopped`, here before the waiting delegate itself stops): that
/// is not a wake, so no unread report is left for a resume to surface.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tree_stop_of_a_waiting_delegates_last_delegate_stays_silent() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let nested = format!(
        "!tool fleet_delegate {}",
        json!({"prompt": "grandchild work", "agent": LONG})
    );
    // Not `Rig::delegate`: this child's turn ends at once, so a wait for it
    // to be seen running can miss it; the wait below is what matters.
    let out = rig
        .tool(
            root,
            "fleet_delegate",
            json!({"prompt": nested, "agent": "fake"}),
        )
        .await;
    let child: SessionId = out["delegate"].as_str().unwrap().parse().unwrap();
    let grand = wait_for("the child waiting for its delegate", || async {
        let page = rig
            .kernel
            .broker
            .list(
                child,
                PageRequest {
                    limit: 10,
                    after: None,
                },
            )
            .await
            .ok()?;
        let grand = page.items.first()?.child;
        (record(&rig, root, child).await.phase == DelegationPhase::Idle).then_some(grand)
    })
    .await;

    rig.inner().settle_and_follow(
        grand,
        Outcome::new(DelegationStatus::Stopped, Some("ancestor_stopped".into())).silent(true),
    );
    let d = record(&rig, child, grand).await;
    assert_eq!(d.status, DelegationStatus::Stopped, "{d:?}");
    assert!(d.notified, "nothing unread: {d:?}");
    rig.kernel.shutdown().await;
}

/// A person's message reopens a stopped tab; its turn is built before the
/// harness is up, and a delegate finishes in between. That report did not
/// happen while the tab was away: once the reopen is over it is news, and
/// the batching timer wakes the agent with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delegate_that_finishes_while_a_message_reopens_the_tab_wakes_it() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = rig.long_delegate(root).await;
    rig.kernel.sessions.stop(root).await.unwrap();

    let (reached, release) = rig.kernel.sessions.open_gate().arm(root);
    let kernel = Arc::clone(&rig.kernel);
    let message = tokio::spawn(async move {
        kernel
            .sessions
            .send_turn(
                &RequestCtx::internal(),
                root,
                TurnInput::text("what happened?"),
            )
            .await
    });
    reached.await.expect("the reopen was admitted");
    rig.finish(root, child).await;
    let _ = release.send(());
    let turn = message.await.unwrap().expect("send turn");
    rig.turn_ended(root, turn).await;
    rig.actor_idle(root).await;
    assert_eq!(rig.user_texts(root).await, vec!["what happened?"]);

    // The batching timer fires: the agent is woken with the report.
    assert_eq!(
        rig.inner().deliver_now(root).await,
        Some(Delivery::Delivered)
    );
    let texts = wait_for("the notice turn", || async {
        let texts = rig.user_texts(root).await;
        (texts.len() == 2).then_some(texts)
    })
    .await;
    assert!(
        texts[1].contains(&format!("({child}) finished")),
        "{texts:?}"
    );
    assert_eq!(rig.mentions(root, child).await, 1, "{texts:?}");
    rig.kernel.shutdown().await;
}

/// A reopen is still under way when the tab is stopped and reopened again
/// (forced here through the broker's hooks while the first reopen waits).
/// The first reopen's end must not remove the second's mark.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reopen_that_ends_late_leaves_a_newer_reopen_marked() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = rig.long_delegate(root).await;
    rig.kernel.sessions.stop(root).await.unwrap();

    let (reached, release) = rig.kernel.sessions.open_gate().arm(root);
    let kernel = Arc::clone(&rig.kernel);
    let first = tokio::spawn(async move {
        kernel
            .sessions
            .resume(&RequestCtx::internal(), root, StopScope::Session)
            .await
    });
    reached.await.expect("the first reopen was admitted");

    // A stop and a second reopen, as the hooks see them.
    rig.inner().left(&stopped(root), false);
    let second = ReopenId(u64::MAX);
    rig.inner()
        .hold_undelivered(
            root,
            Reopen {
                id: second,
                was_stopped: true,
            },
        )
        .await;

    let _ = release.send(());
    first.await.unwrap().expect("resume");
    assert_eq!(rig.away(root), Some(Away::Reopening(second)));

    rig.finish(root, child).await;
    rig.inner().reopen_ended(root, second);
    assert_eq!(rig.away(root), None);
    rig.person_writes(root, "what happened?").await;
    rig.assert_report_leads_the_persons_turn(root, child).await;
    rig.kernel.shutdown().await;
}

/// The caller of a reopen goes away while the broker is still loading.
/// The reopen still ends (the guard exists before the hook is awaited), so
/// no mark is left behind, and the reports reach the next reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reopen_abandoned_during_its_load_leaves_no_mark() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = rig.long_delegate(root).await;
    rig.kernel.sessions.stop(root).await.unwrap();
    rig.finish(root, child).await;

    let (reached, _release) = rig.inner().gates.load.arm(root);
    let kernel = Arc::clone(&rig.kernel);
    let reopen = tokio::spawn(async move {
        kernel
            .sessions
            .resume(&RequestCtx::internal(), root, StopScope::Session)
            .await
    });
    reached.await.expect("the reopen is loading");
    assert!(matches!(rig.away(root), Some(Away::Reopening(_))));
    reopen.abort();
    assert!(reopen.await.unwrap_err().is_cancelled());
    assert_eq!(rig.away(root), None, "the abandoned reopen ended");
    assert_eq!(rig.state(root).await, SessionState::Stopped);

    rig.resume(root).await;
    rig.person_writes(root, "what happened?").await;
    rig.assert_report_leads_the_persons_turn(root, child).await;
    rig.kernel.shutdown().await;
}

/// A delegate waits for its own delegate and is parked; that delegate
/// reports; a person then opens the waiting delegate with `resume_session`
/// (which holds what it had queued), and its batching timer fires while the
/// reopen is still starting the harness, so that delivery is put off with
/// nothing scheduled. The end of the reopen arms the timer again, so the
/// waiting delegate still hears it and settles (no hang). Real timers here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_waiting_delegate_opened_by_a_person_still_hears_its_delegate() {
    let batch = Duration::from_secs(2);
    let rig = Rig::with(Limits {
        notice_quiet: batch,
        notice_cap: batch,
        idle_park_after: Duration::from_hours(1),
        ..Limits::default()
    })
    .await;
    let root = rig.root().await;
    // About 3 s, long enough to start its own delegate during the turn.
    let mid = rig
        .delegate(root, "fake:chunks=30,interval_ms=100", &"y".repeat(60))
        .await;
    let leaf = rig.long_delegate(mid).await;
    // Its turn ends with `leaf` still running: it waits for it.
    rig.wait_state(mid, &SessionState::Idle).await;
    assert!(!rig.delegation_settled(root, mid).await);
    rig.kernel.sessions.park(mid).await.unwrap();

    let timer = |mid| {
        let inner = Arc::clone(rig.inner());
        move || {
            let st = inner.state.lock();
            st.notices
                .get(&mid)
                .map(|n| (n.timer.is_some(), n.delivering))
        }
    };
    let timer = timer(mid);
    rig.finish(mid, leaf).await;
    wait_for("the batching timer armed", || async {
        (timer() == Some((true, false))).then_some(())
    })
    .await;

    let (starting, release) = rig.kernel.sessions.starting_gate().arm(mid);
    let kernel = Arc::clone(&rig.kernel);
    let reopen = tokio::spawn(async move {
        kernel
            .sessions
            .resume(&RequestCtx::internal(), mid, StopScope::Session)
            .await
    });
    starting.await.expect("the reopen is starting the harness");
    // The timer fires now, finds the delegate starting, and schedules
    // nothing.
    wait_for("the batching timer fired", || async {
        (timer() == Some((false, false))).then_some(())
    })
    .await;
    assert_eq!(rig.state(mid).await, SessionState::Starting);
    assert_eq!(rig.mentions(mid, leaf).await, 0);

    let _ = release.send(());
    reopen.await.unwrap().expect("resume");
    wait_for("the waiting delegate heard", || async {
        (rig.mentions(mid, leaf).await == 1).then_some(())
    })
    .await;
    wait_for("its run settled", || async {
        rig.delegation_settled(root, mid).await.then_some(())
    })
    .await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn antigravity_opt_out_holds_a_parked_delegates_report_without_retry() {
    let rig = Rig::with_policy(
        Limits {
            idle_park_after: Duration::from_hours(1),
            ..quiet()
        },
        None,
        false,
    )
    .await;
    let root = rig.root().await;
    let parent = rig.delegate(root, "fake:chunks=1,steer=1", "!wait").await;
    let child = rig.long_delegate(parent).await;
    let SessionState::Running { turn } = rig.state(parent).await else {
        panic!("the parent delegate must be running");
    };
    rig.end_person_send_turn(parent, turn).await;
    rig.wait_state(parent, &SessionState::Idle).await;
    assert!(!rig.delegation_settled(root, parent).await);
    rig.kernel.sessions.park(parent).await.unwrap();
    let mut saved = rig.kernel.sessions.get(parent).await.unwrap();
    assert_eq!(saved.state, SessionState::Parked);
    saved.harness = HarnessRef {
        kind: HarnessKind::Acp,
        agent: Some("antigravity".into()),
    };
    rig.inner()
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(saved))
        .await
        .unwrap();

    rig.finish(parent, child).await;
    wait_for("the child report is queued", || async {
        rig.queued(parent).contains(&child).then_some(())
    })
    .await;
    let mut events = rig
        .kernel
        .bus()
        .subscribe(fleet_protocol::event::SubscriptionFilter::default(), None)
        .unwrap();
    let delivery = rig.inner().deliver_now(parent).await;
    assert_eq!(
        delivery,
        Some(Delivery::HeldByLaunchPolicy),
        "the notice must not open the parked Antigravity parent or schedule a retry"
    );
    assert_eq!(rig.state(parent).await, SessionState::Parked);
    assert!(!rig.kernel.sessions.is_live(parent));
    assert!(!record(&rig, parent, child).await.notified);
    {
        let state = rig.inner().state.lock();
        let batch = &state.notices[&parent];
        assert_eq!(batch.retries, 0);
        assert!(batch.retry_at.is_none());
        assert!(batch.timer.is_none());
    }
    restart_event(&mut events, |body| matches!(body, fleet_protocol::event::EventBody::Session { event, .. }
        if event.session == parent && matches!(&event.kind, fleet_core::event::EventKind::Notice { notice }
            if notice.code == "antigravity_launch_disabled" && notice.message.contains("[antigravity] delegates")))).await;
    rig.kernel.shutdown().await;
}

/// Reports held across a restart are the person's: opening the tab and
/// its timer firing do not turn them into a turn of their own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reports_held_across_a_restart_wait_for_the_person() {
    let mut rig = Rig::new().await;
    let root = rig.root().await;
    let child = rig.long_delegate(root).await;
    rig.kernel.sessions.park(root).await.unwrap();
    rig.finish(root, child).await;
    rig.restart().await;
    assert_eq!(rig.state(root).await, SessionState::Parked);

    rig.resume(root).await;
    assert_eq!(rig.inner().deliver_now(root).await, Some(Delivery::Held));
    rig.person_writes(root, "what happened?").await;
    rig.assert_report_leads_the_persons_turn(root, child).await;
    rig.kernel.shutdown().await;
}

/// A reopened tab with only reports held for its person is not pinned: it
/// is idle-parked like any idle tab, and the reports still lead the
/// person's next turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tab_holding_only_reports_for_its_person_can_park() {
    let rig = Rig::with(Limits {
        idle_park_after: Duration::from_millis(300),
        ..quiet()
    })
    .await;
    let root = rig.root().await;
    let child = rig.long_delegate(root).await;
    rig.kernel.sessions.stop(root).await.unwrap();
    rig.finish(root, child).await;
    rig.resume(root).await;

    rig.wait_state(root, &SessionState::Parked).await;
    rig.person_writes(root, "what happened?").await;
    rig.assert_report_leads_the_persons_turn(root, child).await;
    rig.kernel.shutdown().await;
}

/// A delegate's run ends while its parent is stopped, and a follow-up the
/// parent sent earlier starts its next run at once: its record reads
/// `queued`, which a reopen does not load, so the report of the run that
/// ended is kept in memory, held for the person.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_report_whose_run_goes_on_with_a_follow_up_is_not_lost() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    // About 3 s a run: time to queue a follow-up behind the first.
    let child = rig
        .delegate(root, "fake:chunks=30,interval_ms=100", &"y".repeat(60))
        .await;
    let (ended, release) = rig.inner().gates.turn.arm(child);
    rig.tool(
        root,
        "fleet_delegate_message",
        json!({"delegate": child.to_string(), "message": "z".repeat(60)}),
    )
    .await;
    ended.await.expect("the first run ended");
    // The parent is stopped before the broker settles that run.
    rig.kernel.sessions.stop(root).await.unwrap();
    let _ = release.send(());
    wait_for("the follow-up's run", || async {
        rig.kernel
            .sessions
            .get(child)
            .await
            .is_ok_and(|s| matches!(s.state, SessionState::Running { .. }))
            .then_some(())
    })
    .await;
    // Its second run is cut short, so the person's turn is the last one.
    rig.kernel.sessions.interrupt(child).await.unwrap();
    wait_for("the second run settled", || async {
        rig.delegation_settled(root, child).await.then_some(())
    })
    .await;

    rig.resume(root).await;
    rig.person_writes(root, "what happened?").await;
    let texts = rig.user_texts(root).await;
    let first_run = format!("({child}) finished: completed;");
    let last = texts.last().expect("a turn");
    assert!(last.starts_with("[delegate update]\n"), "{texts:?}");
    assert_eq!(last.matches(&first_run).count(), 1, "{texts:?}");
    assert!(last.ends_with("what happened?"), "{texts:?}");
    rig.kernel.shutdown().await;
}

/// A delegate finishes a run and goes straight on with a follow-up its
/// parent had queued, while the parent is idle; the person stops the parent
/// before the report is delivered. The record reads `running` now, which a
/// reopen does not load, so the stop keeps that report, held for the
/// person.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_report_a_reopen_cannot_load_survives_a_stop() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    // About 3.6 s for the first run; the follow-up runs about 20 s.
    let child = rig.delegate(root, LONG, &"y".repeat(30)).await;
    rig.tool(
        root,
        "fleet_delegate_message",
        json!({"delegate": child.to_string(), "message": "z".repeat(400)}),
    )
    .await;
    wait_for("the first run's report queued", || async {
        let st = rig.inner().state.lock();
        let queued = st.notices.get(&root).is_some_and(|n| {
            n.entries()
                .iter()
                .any(|e| e.child == child && e.generation == 1)
        });
        let going_on = st.runs.get(&child).is_some_and(|r| r.rec.generation == 2);
        (queued && going_on).then_some(())
    })
    .await;

    rig.kernel.sessions.stop(root).await.unwrap();
    rig.resume(root).await;
    rig.person_writes(root, "what happened?").await;
    let texts = rig.user_texts(root).await;
    let first_run = format!("({child}) finished: completed;");
    let last = texts.last().expect("a turn");
    assert!(last.starts_with("[delegate update]\n"), "{texts:?}");
    assert_eq!(last.matches(&first_run).count(), 1, "{texts:?}");
    assert!(last.ends_with("what happened?"), "{texts:?}");
    rig.kernel.shutdown().await;
}

/// A tree concurrency raised while a `fleet_delegate` call is between its
/// first read of the limits and its admission decides that admission: the
/// call is admitted under the new cap, not queued under the old one until a
/// turn ends (the cap is read under the state lock, `Inner::limits`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_concurrency_raised_while_a_spawn_is_planned_admits_it() {
    let rig = Rig::with(Limits {
        max_tree_concurrency: 1,
        ..quiet()
    })
    .await;
    let root = rig.root().await;
    let _first = rig.long_delegate(root).await;

    let (reached, release) = rig.inner().gates.admit.arm(root);
    let host = rig.kernel.broker.tool_host(root);
    let call = tokio::spawn(async move {
        host.call(
            ToolCallCtx::default(),
            "fleet_delegate",
            json!({"prompt": "second", "agent": LONG}),
        )
        .await
    });
    reached.await.expect("the call reached its admission");
    rig.kernel
        .handle(
            &RequestCtx::internal(),
            fleet_protocol::RequestBody::SetLimits {
                changes: vec![fleet_protocol::LimitChange {
                    key: "max_tree_concurrency".into(),
                    value: Some(2),
                }],
            },
        )
        .await
        .unwrap();
    let _ = release.send(());
    let out: Value = serde_json::from_str(&call.await.unwrap().text).unwrap();
    assert_eq!(out["status"], "running", "queued under the old cap: {out}");
    assert_eq!(rig.kernel.broker.tree_stats(root).running, 2);
    rig.kernel.shutdown().await;
}

// ---- the daemon's queue for live sessions ---------------------------------------

/// The latest record of `child`.
async fn record(rig: &Rig, parent: SessionId, child: SessionId) -> fleet_core::model::Delegation {
    rig.kernel
        .broker
        .list(
            parent,
            PageRequest {
                limit: 100,
                after: None,
            },
        )
        .await
        .unwrap()
        .items
        .into_iter()
        .find(|d| d.child == child)
        .expect("the delegation")
}

#[tokio::test]
async fn refused_tree_stop_does_not_mark_a_later_plain_stop() {
    assert_tree_stop_reason(true).await;
}

#[tokio::test]
async fn successful_tree_stop_keeps_ancestor_attribution() {
    assert_tree_stop_reason(false).await;
}

async fn assert_tree_stop_reason(refuse: bool) {
    let rig = Rig::new().await;
    let parent = rig.root().await;
    let refusal = rig.probe.close_refusal.get_or_init(Arc::default);
    let child = rig.delegate(parent, "fake:chunks=1", "!wait-drop").await;
    wait_for("delegate launch finished", || async {
        let state = rig.inner().state.lock();
        (!state.intents.contains_key(&child) && !state.trees[&parent].spawning.contains_key(&child))
            .then_some(())
    })
    .await;
    if refuse {
        *refusal.lock() = Some(child);
    }
    let result = rig
        .kernel
        .sessions
        .stop_scoped(parent, StopScope::Tree)
        .await;
    let expected = if refuse {
        let error = result.unwrap_err();
        assert_eq!(error.code, fleet_protocol::ErrorCode::Unavailable);
        assert_eq!(
            error.message,
            "a descendant could not be stopped: close not accepted"
        );
        assert!(matches!(
            rig.state(child).await,
            SessionState::Running { .. }
        ));
        rig.kernel.sessions.stop(child).await.unwrap();
        (DelegationStatus::Stopped, Some("stopped"), false)
    } else {
        result.unwrap();
        (DelegationStatus::Stopped, Some("ancestor_stopped"), true)
    };
    let delegation = wait_for("delegate stopped", || async {
        let delegation = record(&rig, parent, child).await;
        delegation.status.is_terminal().then_some(delegation)
    })
    .await;
    assert_eq!(
        (
            delegation.status,
            delegation.reason.as_deref(),
            delegation.notified
        ),
        expected
    );
    rig.kernel.shutdown().await;
}

struct OverdueReport {
    rig: Rig,
    clock: Arc<ManualClock>,
    root: SessionId,
    receiver: SessionId,
    child: SessionId,
}

impl OverdueReport {
    async fn waiting() -> Self {
        Self::waiting_with("!wait-drop").await
    }

    async fn waiting_with(prompt: &str) -> Self {
        use fleet_protocol::event::{EventBody, SubscriptionFilter};

        let finished_at = Timestamp::now();
        let clock = ManualClock::new(finished_at);
        let rig = Rig::with_clock(
            Limits {
                notice_cap: Duration::from_hours(2),
                ..quiet()
            },
            Some(Arc::clone(&clock)),
        )
        .await;
        let root = rig.root().await;
        let mut sub = rig
            .kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .unwrap();
        let out = rig
            .tool(
                root,
                "fleet_delegate",
                json!({"prompt": prompt, "agent": "fake:chunks=1,steer=1"}),
            )
            .await;
        let receiver = out["delegate"].as_str().unwrap().parse().unwrap();
        restart_event(&mut sub, |body| matches!(body,
            EventBody::Session { event, .. } if event.session == receiver && rig.kernel.sessions.in_native_wait(receiver)
        )).await;
        let child = SessionId::new();
        Self {
            rig,
            clock,
            root,
            receiver,
            child,
        }
    }

    async fn new() -> Self {
        let fixture = Self::waiting().await;
        fixture.add_report(fixture.child).await;
        fixture
    }

    async fn parked() -> Self {
        use fleet_protocol::event::{EventBody, SubscriptionFilter};

        let mut fixture = Self::waiting().await;
        let rig = &fixture.rig;
        let receiver = fixture.receiver;
        let mut sub = rig
            .kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .unwrap();
        let child = rig
            .delegate(receiver, "fake:chunks=1,steer=1", "!wait-drop")
            .await;
        restart_event(&mut sub, |body| matches!(body,
            EventBody::Session { event, .. } if event.session == child && rig.kernel.sessions.in_native_wait(child)
        )).await;
        rig.kernel
            .sessions
            .steer(receiver, TurnInput::text("finish the receiver's turn"))
            .await
            .unwrap();
        restart_event(&mut sub, |body| matches!(body,
            EventBody::DelegationUpserted(rec) if rec.child == receiver && rec.phase == DelegationPhase::Idle
        )).await;
        rig.kernel.sessions.park(receiver).await.unwrap();
        rig.kernel
            .sessions
            .steer(child, TurnInput::text("finish the child's turn"))
            .await
            .unwrap();
        restart_event(&mut sub, |body| matches!(body,
            EventBody::DelegationUpserted(rec) if rec.child == child && rec.status == DelegationStatus::Completed
        )).await;
        fixture.child = child;
        fixture
    }

    async fn drop_report(&self) {
        let inner = self.rig.inner();
        inner.gates.notice_lookup.arm(self.receiver);
        assert_eq!(
            inner.deliver_now(self.receiver).await,
            Some(Delivery::Undeliverable)
        );
        assert!(!inner.state.lock().notices.contains_key(&self.receiver));
    }

    fn prepare_claim(&self) -> Box<dyn crate::sessions::TurnClaim> {
        let inner = self.rig.inner();
        inner.interest_changed(&inner.state.lock(), self.receiver);
        inner
            .prepare_turn(
                self.receiver,
                TurnInput::text("a regular turn"),
                crate::sessions::TurnFrom::Person,
                fleet_core::model::PermissionMode::Ask,
            )
            .claim
            .expect("the regular turn claims the report")
    }

    async fn add_report(&self, child: SessionId) {
        use crate::scheduled::Clock as _;

        let finished_at = self.clock.now();
        let mut report = record(&self.rig, self.root, self.receiver).await;
        report.child = child;
        report.parent = self.receiver;
        report.depth += 1;
        report.status = DelegationStatus::Completed;
        report.phase = DelegationPhase::Idle;
        report.notified = false;
        report.updated_at = finished_at;
        report.push_result(fleet_core::model::DelegationResult {
            generation: report.generation,
            status: report.status,
            item: None,
            excerpt: "a completed result".into(),
            reason: None,
            finished_at,
        });
        self.rig.inner().persist.upsert(report);
        self.rig.inner().persist.flush().await;
        self.rig.report(self.receiver, child);
    }

    async fn row(&self) -> Value {
        let out = self.rig.tool(self.root, "fleet_delegates", json!({})).await;
        let receiver = self.receiver.to_string();
        out["delegates"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["delegate"] == receiver)
            .unwrap_or_else(|| panic!("receiver missing from {out}"))
            .clone()
    }

    async fn assert_overdue(&self) {
        let row = self.row().await;
        let diagnostic = row["notice_overdue"].as_str().expect("overdue diagnostic");
        assert!(diagnostic.contains("OVERDUE") && diagnostic.contains("fleet_delegate_output"));
        let stored = record(&self.rig, self.receiver, self.child).await;
        assert_eq!(stored.status, DelegationStatus::Completed);
        assert!(stored.latest_result().is_some());
        assert!(!stored.notified);
    }

    fn deadline(&self) -> Duration {
        self.rig.inner().limits().notice_quiet + Duration::from_mins(5)
    }

    fn stage_steer(&self) -> &'static str {
        let text = "[delegate update]\ncompletion report";
        let inner = self.rig.inner();
        let limits = inner.limits();
        let mut state = inner.state.lock();
        let batch = state.notices.get_mut(&self.receiver).unwrap();
        let entries = batch.take_for_delivery(limits.notice_quiet);
        batch.steer_out(TurnId::new(), text.into(), entries);
        text
    }

    async fn set_cap(&self, cap: Duration) {
        self.rig
            .kernel
            .handle(
                &RequestCtx::internal(),
                fleet_protocol::RequestBody::SetLimits {
                    changes: vec![fleet_protocol::LimitChange {
                        key: "notice_cap".into(),
                        value: Some(u64::try_from(cap.as_millis()).unwrap()),
                    }],
                },
            )
            .await
            .unwrap();
        assert_eq!(self.rig.inner().limits().notice_cap, cap);
    }

    async fn queue_receiver_followup(&self) {
        self.rig
            .kernel
            .handle(
                &RequestCtx::internal(),
                fleet_protocol::RequestBody::SetLimits {
                    changes: vec![fleet_protocol::LimitChange {
                        key: "max_tree_concurrency".into(),
                        value: Some(1),
                    }],
                },
            )
            .await
            .unwrap();
        let blocker = self
            .rig
            .tool(
                self.root,
                "fleet_delegate",
                json!({
                    "prompt": "x".repeat(400), "agent": LONG
                }),
            )
            .await;
        assert_eq!(blocker["status"], "running", "{blocker}");
        let queued = self
            .rig
            .tool(
                self.root,
                "fleet_delegate_message",
                json!({
                    "delegate": self.receiver, "message": "follow-up"
                }),
            )
            .await;
        assert_eq!(queued["generation"], 2, "{queued}");
        assert_eq!(queued["status"], "queued", "{queued}");
    }
}

#[tokio::test]
async fn notice_overdue_reports_a_lost_wake_and_a_held_send() {
    let report = OverdueReport::new().await;
    report
        .clock
        .advance(report.deadline().saturating_sub(Duration::from_millis(1)));
    assert!(report.row().await.get("notice_overdue").is_none());
    report.clock.advance(Duration::from_millis(1));
    report.assert_overdue().await;

    let entries = {
        let mut state = report.rig.inner().state.lock();
        let batch = state.notices.get_mut(&report.receiver).unwrap();
        batch.hold_all();
        batch.delivering = true;
        let limits = report.rig.inner().limits();
        batch.take_for_delivery(limits.notice_quiet)
    };
    let before = report.rig.kernel.broker.tree_stats(report.root);
    let status = report.row().await["status"].clone();
    report.assert_overdue().await;
    assert_eq!(entries.len(), 1);
    assert_eq!(report.row().await["status"], status);
    assert_eq!(report.rig.kernel.broker.tree_stats(report.root), before);
    report.rig.kernel.shutdown().await;
}

#[tokio::test]
async fn notice_overdue_follows_the_report_while_its_child_runs_a_followup() {
    use fleet_core::event::EventKind;
    use fleet_protocol::event::{EventBody, SubscriptionFilter};

    let report = OverdueReport::waiting().await;
    let rig = &report.rig;
    let receiver = report.receiver;
    let mut sub = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let spawned = rig
        .tool(
            receiver,
            "fleet_delegate",
            json!({
                "prompt": "!wait-drop", "agent": "fake:chunks=1,steer=1"
            }),
        )
        .await;
    let child = spawned["delegate"].as_str().unwrap().parse().unwrap();
    restart_event(&mut sub, |body| matches!(body,
        EventBody::Session { event, .. } if event.session == child && matches!(event.kind, EventKind::TurnStarted { .. })
    )).await;
    let queued = rig
        .tool(
            receiver,
            "fleet_delegate_message",
            json!({
                "delegate": child, "message": "!wait-drop"
            }),
        )
        .await;
    assert_eq!(queued["delivery"], "queued_behind_current_run", "{queued}");
    rig.kernel
        .sessions
        .steer(child, TurnInput::text("finish first run"))
        .await
        .unwrap();
    restart_event(&mut sub, |body| matches!(body,
        EventBody::DelegationUpserted(rec) if rec.child == child && rec.generation == 2 && rec.status == DelegationStatus::Running
    )).await;
    let current = record(rig, receiver, child).await;
    assert_eq!(current.generation, 2);
    assert_eq!(current.status, DelegationStatus::Running);
    assert_eq!(current.latest_result().unwrap().generation, 1);

    report
        .clock
        .advance(report.rig.inner().limits().notice_cap + Duration::from_mins(5));
    assert!(
        report.row().await.get("notice_overdue").is_some(),
        "queued generation 1"
    );
    let (reached, release) = rig.inner().gates.send.arm(receiver);
    let (outcome, ()) = tokio::join!(rig.inner().deliver_now(receiver), async {
        reached.await.unwrap();
        assert_eq!(rig.queued(receiver), Vec::<SessionId>::new());
        assert!(
            report.row().await.get("notice_overdue").is_some(),
            "in-flight generation 1"
        );
        release.send(()).unwrap();
    });
    assert_eq!(outcome, Some(Delivery::Delivered));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn notice_overdue_clears_at_echo_before_the_store_mark() {
    let report = OverdueReport::waiting_with("!wait").await;
    let rig = &report.rig;
    let inner = rig.inner();
    let receiver = report.receiver;
    let child = report.child;
    report.add_report(child).await;
    report.clock.advance(report.deadline());
    let (sending, send) = inner.gates.send.arm(receiver);
    let (marking, mark) = inner.persist.before_notified.arm(child);
    let (_ending, end) = inner.gates.turn.arm(receiver);
    let (outcome, ()) = tokio::join!(inner.deliver_now(receiver), async {
        sending.await.unwrap();
        let fresh = SessionId::new();
        report.add_report(fresh).await;
        report.assert_overdue().await;
        let (listing, list) = inner.gates.overdue.arm(receiver);
        let (row, ()) = tokio::join!(report.row(), async {
            listing.await.unwrap();
            send.send(()).unwrap();
            marking.await.unwrap();
            assert_eq!(rig.queued(receiver), vec![fresh]);
            let stored = inner
                .deps
                .store
                .read(move |conn| fleet_store::delegations::get(conn, child))
                .await
                .unwrap()
                .unwrap();
            assert!(!stored.notified, "the echo precedes the store mark");
            list.send(()).unwrap();
        });
        assert!(
            row.get("notice_overdue").is_none(),
            "the echo clears the old report while the fresh report stays in the batch"
        );
        mark.send(()).unwrap();
        end.send(()).unwrap();
    });
    assert_eq!(outcome, Some(Delivery::Delivered));
    assert!(record(rig, receiver, child).await.notified);
    assert!(report.row().await.get("notice_overdue").is_none());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn notice_overdue_survives_a_transient_receiver_lookup_failure() {
    let report = OverdueReport::parked().await;
    let rig = &report.rig;
    let inner = rig.inner();
    let receiver = report.receiver;
    report.clock.advance(report.deadline());
    report.assert_overdue().await;

    report.drop_report().await;
    assert_eq!(rig.state(receiver).await, SessionState::Parked);
    assert_eq!(report.row().await["status"], "running");
    report.assert_overdue().await;

    let mut newer = record(rig, receiver, report.child).await;
    newer.generation += 1;
    let mut result = newer.latest_result().unwrap().clone();
    result.generation = newer.generation;
    newer.push_result(result);
    inner.persist.settle(newer, None).await.unwrap();
    assert!(
        report.row().await.get("notice_overdue").is_none(),
        "a newer unread result cannot satisfy the old watch"
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_output_and_listing_agree_on_retired_legacy_work() {
    tokio::time::timeout(WAIT, async {
        let mut rig = Rig::new().await;
        let parent = rig.root().await;
        let child = SessionId::new();
        let mut pending = settled_delegate(parent, child);
        pending.status = DelegationStatus::Queued;
        pending.phase = DelegationPhase::Queued;
        pending.results.clear();
        let store = &rig.inner().deps.store;
        store
            .write(fleet_store::WriteCmd::UpsertDelegation(pending))
            .await
            .unwrap();
        rig.kernel.sessions.park(parent).await.unwrap();
        rig.kernel.shutdown().await;
        let probe = Arc::clone(&rig.probe);
        rig.kernel = crate::test_support::open(
            Paths::new(&rig.home),
            DaemonConfig::default(),
            DriverRegistry::new().with(probe),
            Supervisor::new(),
        )
        .await
        .unwrap();
        rig.kernel.worktrees.wait_ready().await.unwrap();
        rig.person_writes(parent, "inspect the retired delegation")
            .await;
        let listing = rig.tool(parent, "fleet_delegates", json!({})).await;
        assert_eq!(listing["delegates"][0]["status"], "stopped");
        let output = rig
            .tool(parent, "fleet_delegate_output", json!({"delegate": child}))
            .await;
        assert_eq!(output["status"], listing["delegates"][0]["status"]);
        assert_eq!(output["phase"], "idle");
        assert_eq!(output["result_available"], false);
        assert!(
            output.get("note").is_none(),
            "terminal work will not produce a notice"
        );
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn delivery_inspection_keeps_retired_queue_out_of_parent_waits() {
    use fleet_core::model::{Delegation, DelegationDeliveryState};
    use fleet_store::{WriteCmd, broker_delivery::cutover};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root_with("fake:chunks=1,plan=1").await;
        let child = SessionId::new();
        let store = &rig.inner().deps.store;
        store
            .write(WriteCmd::UpsertDelegation(Delegation {
                parent,
                child,
                root: parent,
                depth: 1,
                generation: 1,
                status: DelegationStatus::Queued,
                phase: DelegationPhase::Queued,
                description: "queued before activation".into(),
                created_at: Timestamp(1),
                updated_at: Timestamp(1),
                project: None,
                tool_item: None,
                reason: None,
                results: Vec::new(),
                notified: false,
                waiting_on: None,
            }))
            .await
            .unwrap();
        cutover::activate_store(store).await.unwrap();

        let inspected = rig
            .tool(parent, "fleet_delegates", json!({"status":"delivery"}))
            .await;
        assert_eq!(
            inspected["delivery"],
            json!([{
                "parent": parent, "child": child, "generation": 1,
                "outcome": "requires_new_request", "detail": "requires a new request",
            }])
        );
        let active = rig
            .tool(parent, "fleet_delegates", json!({"status":"active"}))
            .await;
        assert_eq!(active["delegates"], json!([]));
        let all = rig.tool(parent, "fleet_delegates", json!({})).await;
        assert_eq!(all["delegates"][0]["status"], "stopped");
        let request = || fleet_protocol::request::RequestBody::ListDelegationDelivery {
            parent,
            page: PageRequest::default(),
        };
        let mut ctx = RequestCtx::internal();
        ctx.caller = crate::ctx::Caller::Unverified {
            conflicting_session_evidence: false,
        };
        assert_eq!(
            rig.kernel
                .sessions
                .update_settings(
                    parent,
                    fleet_core::Change::Keep,
                    fleet_core::Change::Keep,
                    Some(fleet_core::model::PermissionMode::Plan),
                    None,
                )
                .await
                .unwrap()
                .permission_mode,
            fleet_core::model::PermissionMode::Plan,
        );
        let refused = rig.kernel.handle(&ctx, request()).await.unwrap_err();
        assert_eq!(refused.code, fleet_protocol::error::ErrorCode::Unauthorized);
        ctx.caller = crate::ctx::Caller::Person;
        let fleet_protocol::response::ResponseBody::DelegationDelivery(owner) =
            rig.kernel.handle(&ctx, request()).await.unwrap()
        else {
            panic!("expected delivery outcomes")
        };
        let [row] = owner.items.as_slice() else {
            panic!("expected one outcome")
        };
        assert_eq!(row.child, child);
        assert_eq!(row.outcome, DelegationDeliveryState::RequiresNewRequest);
        assert_eq!(rig.inner().state.lock().kids_of(parent), 0);
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_startup_refuses_a_failed_marker_then_resumes_the_same_import() {
    use fleet_store::broker_delivery::{
        Activation, GenerationId, Write, activation, cutover, unread,
    };
    use fleet_store::{Store, StoreConfig, WriteCmd};

    tokio::time::timeout(WAIT, async {
        let home = TempDir::new().unwrap();
        let db_path = Paths::new(home.path()).db;
        let parent = SessionId::new();
        let child = SessionId::new();
        let mut queued = settled_delegate(parent, child);
        queued.status = DelegationStatus::Queued;
        queued.phase = DelegationPhase::Queued;
        queued.results.clear();
        let generation = GenerationId::from(&queued);
        let import = uuid::Uuid::now_v7();
        {
            let store = Store::open(&db_path, StoreConfig::default()).unwrap();
            store
                .write(WriteCmd::UpsertDelegation(queued))
                .await
                .unwrap();
            store
                .write(WriteCmd::BrokerDelivery(Box::new(Write::BeginImport(
                    import,
                ))))
                .await
                .unwrap();
            store.close().await.unwrap();
        }
        let db = rusqlite::Connection::open(&db_path).unwrap();
        db.execute_batch(
            "CREATE TABLE reject_cutover_marker (enabled INTEGER NOT NULL);
             INSERT INTO reject_cutover_marker VALUES (1);
             CREATE TRIGGER reject_cutover_activation
             BEFORE UPDATE OF activated ON broker_delivery_activation
             WHEN NEW.activated = 1 AND (SELECT enabled FROM reject_cutover_marker) = 1
             BEGIN SELECT RAISE(ABORT, 'synthetic activation refusal'); END;",
        )
        .unwrap();
        drop(db);
        let open = || {
            crate::test_support::open(
                Paths::new(home.path()),
                DaemonConfig::default(),
                DriverRegistry::new().with(Arc::new(ControlledFake::default())),
                Supervisor::new(),
            )
        };

        if let Ok(ready) = open().await {
            ready.shutdown().await;
            panic!("startup returned a ready kernel without an activation marker");
        }
        {
            let db = rusqlite::Connection::open(&db_path).unwrap();
            assert_eq!(activation(&db).unwrap(), Activation::Importing(import));
            assert_eq!(cutover::disposition(&db, generation).unwrap(), None);
            db.execute("UPDATE reject_cutover_marker SET enabled = 0", [])
                .unwrap();
        }

        let ready = open()
            .await
            .expect("the original import resumes after the refusal clears");
        let (phase, disposition, reports) = ready
            .deps
            .store
            .read(move |conn| {
                Ok((
                    activation(conn)?,
                    cutover::disposition(conn, generation)?,
                    unread(conn, parent, None, 2)?,
                ))
            })
            .await
            .unwrap();
        let stats = ready.broker.tree_stats(parent);
        ready.shutdown().await;
        assert_eq!(phase, Activation::Active(import));
        assert_eq!(disposition, Some(cutover::Disposition::RequiresNewRequest));
        assert!(
            reports.is_empty(),
            "the retired legacy queue cannot dispatch a report"
        );
        assert_eq!((stats.running, stats.active), (0, 0));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_legacy_owner_holds_the_slot_until_an_explicit_person_stop() {
    use fleet_protocol::error::ErrorCode;
    use fleet_protocol::request::RequestBody;
    use fleet_protocol::response::ResponseBody;
    use fleet_store::WriteCmd;
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};
    use rusqlite::params;

    Box::pin(tokio::time::timeout(WAIT, async {
        let mut rig = Rig::new().await;
        let parent = rig.root().await;
        let unrelated = rig.root().await;
        let child = SessionId::new();
        let mut session = rig.kernel.sessions.get(parent).await.unwrap();
        session.id = child;
        session.parent = Some(parent);
        session.depth = 1;
        session.state = SessionState::Parked;
        let mut delegation = settled_delegate(parent, child);
        delegation.status = DelegationStatus::Running;
        delegation.phase = DelegationPhase::Running;
        delegation.results.clear();
        rig.kernel.deps.store.write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(session),
            WriteCmd::UpsertDelegation(delegation),
        ])).await.unwrap();
        rig.kernel.shutdown().await;
        {
            let conn = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
            let incarnation = |session: SessionId| owner_snapshot(&conn, session).unwrap().unwrap().key.incarnation;
            let (parent_incarnation, child_incarnation) = (incarnation(parent), incarnation(child));
            conn.execute("DELETE FROM broker_delivery_turn_owners WHERE session_id = ?1", [child.as_uuid()]).unwrap();
            conn.execute(
                "INSERT INTO broker_delivery_turn_owners
                 (session_id, session_incarnation, parent_id, parent_incarnation, root_id, root_incarnation,
                  generation, phase, slot_held, legacy_harness_session)
                 VALUES (?1, ?2, ?3, ?4, ?3, ?4, 1, 'recovery_only', 1,
                  '{\"harness\":\"fake\",\"agent\":null,\"endpoint\":null,\"native_id\":null}')",
                params![child.as_uuid(), child_incarnation, parent.as_uuid(), parent_incarnation],
            ).unwrap();
        }
        rig.kernel = crate::test_support::open(
            Paths::new(&rig.home),
            DaemonConfig { limits: rig.limits.into(), ..DaemonConfig::default() },
            DriverRegistry::new().with(Arc::clone(&rig.probe) as Arc<dyn HarnessDriver>),
            Supervisor::new(),
        ).await.unwrap();
        let mut ctx = RequestCtx::internal();
        let detail = || RequestBody::GetSessionDetail { id: child };
        let stop = || RequestBody::StopSession { id: child, scope: StopScope::Session };
        let ResponseBody::SessionDetail(stale) = rig.kernel.handle(&ctx, detail()).await.unwrap() else {
            panic!("expected session detail");
        };
        assert_eq!(rig.kernel.broker.tree_stats(parent).running, 1, "a fenced owner still charges the tree");
        assert_eq!(rig.kernel.broker.tree_stats(unrelated).running, 0);
        assert_eq!(serde_json::to_value(stale).unwrap()["stale_legacy_owner"], json!(true));
        rig.kernel.sessions.stop(child).await.unwrap();
        assert_eq!(rig.kernel.broker.tree_stats(parent).running, 1, "internal stop is not an override");
        ctx.caller = crate::ctx::Caller::Session(crate::ctx::SessionCaller {
            session: Some(child), harness: None, evidence: crate::ctx::Evidence::Credential,
        });
        assert_eq!(rig.kernel.handle(&ctx, stop()).await.unwrap_err().code, ErrorCode::Unauthorized);
        assert_eq!(rig.kernel.broker.tree_stats(parent).running, 1);
        {
            let conn = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
            conn.execute_batch(
                "CREATE TABLE blocked_release_projection (child_id BLOB PRIMARY KEY);
                 CREATE TRIGGER refuse_release_projection BEFORE UPDATE OF projected ON broker_delivery_generations
                 WHEN OLD.projected = 0 AND NEW.projected = 1
                   AND EXISTS (SELECT 1 FROM blocked_release_projection WHERE child_id = NEW.child_id)
                 BEGIN SELECT RAISE(ABORT, 'synthetic release projection refusal'); END;",
            ).unwrap();
            conn.execute("INSERT INTO blocked_release_projection VALUES (?1)", [child.as_bytes()]).unwrap();
        }
        ctx.caller = crate::ctx::Caller::Person;
        ctx.conn = 73;
        for _ in 0..2 {
            assert!(matches!(rig.kernel.handle(&ctx, stop()).await.unwrap(), ResponseBody::Ok));
            assert_eq!(rig.kernel.broker.tree_stats(parent).running, 0);
        }
        let ResponseBody::SessionDetail(released) = rig.kernel.handle(&ctx, detail()).await.unwrap() else {
            panic!("expected session detail");
        };
        assert!(!released.stale_legacy_owner);
        let (owner, audits) = rig.kernel.deps.store.read(move |conn| {
            let mut query = conn.prepare_cached(
                "SELECT outcome FROM broker_delivery_owner_operations
                 WHERE session_id = ?1 AND kind = 'release_legacy_owner'",
            )?;
            let releases = query.query_map([child.as_uuid()], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok((owner_snapshot(conn, child)?.unwrap(), releases))
        }).await.unwrap();
        assert_eq!(owner.phase, OwnerPhase::Idle);
        assert!(!owner.slot_held);
        let [audit] = audits.as_slice() else { panic!("expected one durable manual release") };
        let audit: Value = serde_json::from_str(audit).unwrap();
        assert_eq!(audit["actor"], "person");
        assert_eq!(audit["connection"], 73);
        assert_eq!(audit["reason"], "stale_legacy_owner_released");
        let store = &rig.kernel.deps.store;
        let projected = || async {
            store.read(move |conn| {
                Ok(fleet_store::delegations::get(conn, child)?.is_some_and(|record| {
                    record.status == DelegationStatus::Stopped
                        && record.reason.as_deref() == Some("stale_legacy_owner_released")
                }))
            }).await.unwrap()
        };
        assert!(!projected().await, "the blocked projection cannot appear before commit");
        {
            let conn = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
            conn.execute("DELETE FROM blocked_release_projection WHERE child_id = ?1", [child.as_bytes()]).unwrap();
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while !projected().await {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.expect("the exact release projects without a restart");
        assert_eq!(rig.kernel.broker.tree_stats(parent).running, 0);
        rig.kernel.shutdown().await;
    })).await.unwrap();
}

#[tokio::test]
async fn cutover_restart_checks_the_swept_child_of_each_turn() {
    assert_swept_child_recovery(false).await;
}

#[tokio::test]
async fn cutover_later_sweep_releases_only_the_owner_with_exact_proof() {
    assert_swept_child_recovery(true).await;
}

async fn assert_swept_child_recovery(later_sweep: bool) {
    use fleet_protocol::error::ErrorCode;
    use fleet_protocol::request::RequestBody;
    use fleet_protocol::response::ResponseBody;
    use fleet_store::broker_delivery::{
        DispatchTransport, GenerationId, GenerationState, TransportProcess, generation,
        owner_snapshot,
    };

    tokio::time::timeout(WAIT, Box::pin(async {
        let rig = Rig::new().await;
        let (root, child, mut attempts) = live_followup_fixture(&rig).await;
        let followup = rig
            .tool(
                root,
                "fleet_delegate_message",
                json!({
                    "delegate": child, "message": "interrupted input",
                }),
            )
            .await;
        assert_eq!(followup["generation"], 2);
        let send = attempts.recv().await.unwrap();
        let key = GenerationId {
            parent: root,
            child,
            generation: 2,
        };
        let owner = rig
            .kernel
            .deps
            .store
            .read(move |conn| owner_snapshot(conn, child))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(owner.turn.unwrap().turn, send.turn);
        assert!(owner.slot_held);
        let process = TransportProcess {
            pid: 111,
            start_time: 222,
        };

        for own_child_survives in [true, false] {
            if later_sweep && !own_child_survives {
                continue;
            }
            let crash = TempDir::new().unwrap();
            let paths = Paths::new(crash.path());
            {
                let db = rusqlite::Connection::open_with_flags(
                    Paths::new(&rig.home).db,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )
                .unwrap();
                db.execute("VACUUM INTO ?1", [paths.db.to_str().unwrap()])
                    .unwrap();
                let copy = rusqlite::Connection::open(&paths.db).unwrap();
                let evidence = json!({
                    "turn": owner.turn, "attempt": 1,
                    "transport": DispatchTransport::Process(process),
                });
                assert_eq!(
                    copy.execute(
                        "UPDATE broker_delivery_owner_operations SET outcome = ?1
                     WHERE reservation_id = ?2 AND kind = 'dispatch' AND outcome = 'submitting'",
                        rusqlite::params![
                            evidence.to_string(),
                            owner.key.reservation.unwrap().as_uuid()
                        ],
                    )
                    .unwrap(),
                    1
                );
            }
            let survivor_pid = if own_child_survives {
                process.pid
            } else {
                process.pid + 1
            };
            let mut report = fleet_proc::SweepReport {
                survivors: vec![fleet_proc::OrphanRecord {
                    pid: survivor_pid,
                    pgid: survivor_pid,
                    start_time: Some(process.start_time),
                    label: "test provider".into(),
                    program: String::new(),
                    spawned_at: 0,
                }],
                ..fleet_proc::SweepReport::default()
            };
            if !own_child_survives {
                report.gone.insert((process.pid, process.start_time));
            }
            let instance = crate::server::InstanceLock::acquire(&paths).await.unwrap();
            let kernel = Kernel::open_after_sweep(
                paths,
                DaemonConfig {
                    vault_keys: crate::secrets::sealed::VaultKeys::Ephemeral,
                    limits: rig.limits.into(),
                    ..DaemonConfig::default()
                },
                DriverRegistry::new().with(Arc::new(ControlledFake::default())),
                Supervisor::new(),
                crate::endpoints::RoutingConfig::default(),
                &report,
                &instance,
            )
            .await
            .unwrap();
            let detail = || RequestBody::GetSessionDetail { id: child };
            let stop = || RequestBody::StopSession {
                id: child,
                scope: StopScope::Session,
            };
            let mut ctx = RequestCtx::internal();
            let ResponseBody::SessionDetail(view) = kernel.handle(&ctx, detail()).await.unwrap()
            else {
                panic!("expected session detail");
            };
            assert_eq!(view.stale_legacy_owner, own_child_survives);
            let state = kernel
                .deps
                .store
                .read(move |conn| generation(conn, key))
                .await
                .unwrap()
                .unwrap();
            if own_child_survives {
                assert_eq!(state.state, GenerationState::Active);
                assert_eq!(kernel.broker.tree_stats(root).running, 1);
                assert_eq!(
                    kernel
                        .deps
                        .store
                        .read(move |conn| owner_snapshot(conn, child))
                        .await
                        .unwrap(),
                    Some(owner)
                );
                if later_sweep {
                    let mut recheck = fleet_proc::SweepReport::default();
                    recheck.gone.insert((process.pid, process.start_time + 1));
                    kernel.reconcile_leftover_owners(&recheck).await.unwrap();
                    assert_eq!(kernel.broker.tree_stats(root).running, 1);
                    recheck.gone.insert((process.pid, process.start_time));
                    for _ in 0..2 {
                        kernel.reconcile_leftover_owners(&recheck).await.unwrap();
                        assert_eq!(kernel.broker.tree_stats(root).running, 0);
                        let state = kernel
                            .deps
                            .store
                            .read(move |conn| generation(conn, key))
                            .await
                            .unwrap()
                            .unwrap();
                        assert_eq!(state.state, GenerationState::Settled);
                        assert_eq!(state.record.status, DelegationStatus::Stopped);
                        assert_eq!(state.record.reason.as_deref(), Some("daemon_restarted"));
                        assert_eq!(
                            state.record.results.iter().filter(|result| result.generation == 2).count(),
                            1
                        );
                    }
                    kernel.shutdown().await;
                    continue;
                }
                ctx.caller = crate::ctx::Caller::Session(crate::ctx::SessionCaller {
                    session: Some(child),
                    harness: None,
                    evidence: crate::ctx::Evidence::Credential,
                });
                assert_eq!(
                    kernel.handle(&ctx, stop()).await.unwrap_err().code,
                    ErrorCode::Unauthorized
                );
                ctx.caller = crate::ctx::Caller::Person;
                ctx.conn = 73;
                for _ in 0..2 {
                    assert!(matches!(
                        kernel.handle(&ctx, stop()).await.unwrap(),
                        ResponseBody::Ok
                    ));
                    assert_eq!(kernel.broker.tree_stats(root).running, 0);
                }
                let audits = kernel
                    .deps
                    .store
                    .read(move |conn| {
                        let mut query = conn.prepare_cached(
                            "SELECT outcome FROM broker_delivery_owner_operations
                         WHERE session_id = ?1 AND kind = 'end_owner' AND json_valid(outcome)",
                        )?;
                        Ok(query
                            .query_map([child.as_uuid()], |row| row.get::<_, String>(0))?
                            .collect::<rusqlite::Result<Vec<_>>>()?)
                    })
                    .await
                    .unwrap();
                let [audit] = audits.as_slice() else {
                    panic!("expected one release audit")
                };
                assert_eq!(
                    serde_json::from_str::<Value>(audit).unwrap(),
                    json!({"actor": "person", "connection": 73, "reason": "stale_owner_released"})
                );
            } else {
                assert_eq!(state.state, GenerationState::Settled);
                assert_eq!(state.record.reason.as_deref(), Some("daemon_restarted"));
                assert_eq!(state.record.status, DelegationStatus::Stopped);
                assert_eq!(kernel.broker.tree_stats(root).running, 0);
            }
            kernel.shutdown().await;
        }
        drop(send);
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_startup_cancels_rowless_launch_grants_before_readiness() {
    use fleet_store::WriteCmd;
    use fleet_store::broker_delivery::{LaunchAdmission, Write, launch_lineage, unread};
    use uuid::Uuid;

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let parent = rig.root().await;
        let child = SessionId::new();
        let operation = Uuid::now_v7();
        let inner = rig.inner();
        let store = &inner.deps.store;
        let mut pending = settled_delegate(parent, child);
        pending.status = DelegationStatus::Queued;
        pending.phase = DelegationPhase::Queued;
        pending.results.clear();
        let grant = inner.reservation_issuer.read().as_ref().unwrap().grant(&pending);
        let lineage = store.read(move |conn| launch_lineage(conn, parent, parent)).await.unwrap().unwrap();
        store.write(WriteCmd::BrokerDelivery(Box::new(Write::IssueLaunch(Box::new(LaunchAdmission {
            operation, record: pending, reservation: grant.proof(), lineage, followups: Arc::default(),
        }))))).await.unwrap();
        rig.kernel.shutdown().await;
        for _ in 0..2 {
            let ready = crate::test_support::open(
                Paths::new(&rig.home),
                DaemonConfig::default(),
                DriverRegistry::new().with(Arc::new(ControlledFake::default())),
                Supervisor::new(),
            )
            .await
            .unwrap();
            let (outcome, has_session, has_generation) = ready.deps.store.read(move |conn| {
                let result = conn.query_row(
                    "SELECT outcome,
                        EXISTS (SELECT 1 FROM sessions WHERE id = journal.session_id),
                        EXISTS (SELECT 1 FROM broker_delivery_generations WHERE child_id = journal.session_id)
                     FROM broker_delivery_owner_operations AS journal WHERE operation_id = ?1",
                    [operation],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?, row.get::<_, bool>(2)?)),
                )?;
                Ok(result)
            }).await.unwrap();
            let stats = ready.broker.tree_stats(parent);
            assert_eq!(outcome, "launch_cancelled_before_session");
            assert!(!has_session && !has_generation);
            assert_eq!((stats.active, stats.running), (0, 0));
            let page = ready.broker.list(parent, PageRequest::default()).await.unwrap();
            let [listed] = page.items.as_slice() else {
                panic!("the original grant must have one terminal listing: {:?}", page.items);
            };
            assert_eq!((listed.child, listed.parent, listed.root, listed.generation), (child, parent, parent, 1));
            assert_eq!(listed.status, DelegationStatus::Stopped);
            assert_eq!(listed.reason.as_deref(), Some("daemon_restarted"));
            assert!(!listed.notified && listed.results.is_empty());
            let message = ready.broker.tool_host(parent).call(ToolCallCtx::default(),
                "fleet_delegate_message", json!({"delegate": child, "message": "do not reopen the receipt"})).await;
            assert!(message.is_error);
            assert_eq!(
                ready.deps.store.read(move |conn| unread(conn, parent, None, 2)).await.unwrap(),
                [] as [fleet_store::broker_delivery::Generation; 0]
            );
            assert_eq!(ready.broker.tree_stats(parent).running, 0);
            ready.shutdown().await;
        }
    }).await.unwrap();
}

enum RowlessLaunchEnd {
    Failure,
    DelegateStop,
    TreeStop,
    JoinStop,
    LaunchDuringJoin,
    JoinForce,
}

#[tokio::test]
async fn tree_stop_join_cancels_a_rowless_launch() {
    assert_live_rowless_launch_receipt(RowlessLaunchEnd::JoinStop).await;
}

#[tokio::test]
async fn direct_tree_stop_cancels_a_rowless_launch() {
    assert_live_rowless_launch_receipt(RowlessLaunchEnd::TreeStop).await;
}

#[tokio::test]
async fn tree_stop_join_cancels_a_launch_before_close_finishes() {
    assert_live_rowless_launch_receipt(RowlessLaunchEnd::LaunchDuringJoin).await;
}

#[tokio::test]
async fn tree_stop_join_does_not_cancel_a_launch_during_force_close() {
    assert_live_rowless_launch_receipt(RowlessLaunchEnd::JoinForce).await;
}

async fn stop_tree_with_rowless_launch(
    rig: &Rig,
    root: SessionId,
    child: SessionId,
    end: RowlessLaunchEnd,
    complete_launch: impl Future<Output = ()>,
) {
    let join = !matches!(end, RowlessLaunchEnd::TreeStop);
    let during_join = matches!(end, RowlessLaunchEnd::LaunchDuringJoin);
    let force = matches!(end, RowlessLaunchEnd::JoinForce);
    tokio::pin!(complete_launch);
    let inner = rig.inner();
    let token = inner.state.lock().trees[&root].spawning[&child]
        .cancel
        .clone();
    let sessions = &rig.kernel.sessions;
    let (mut closing, release_close) = rig.probe.close_without_exit.arm(root);
    let plain = if join {
        let sessions = Arc::clone(sessions);
        let worktree = rig.worktree;
        let plain = tokio::spawn(async move {
            if force {
                sessions.stop_in_worktree(worktree).await.map(|_| ())
            } else {
                sessions.stop(root).await
            }
        });
        (&mut closing).await.unwrap();
        Some(plain)
    } else {
        None
    };
    let waiters = sessions.acp_close_waiters(root);
    let (tree, ()) = tokio::join!(sessions.stop_scoped(root, StopScope::Tree), async {
        if join {
            let waiters = waiters.unwrap();
            while sessions
                .acp_close_waiters(root)
                .is_none_or(|count| count <= waiters)
            {
                tokio::task::yield_now().await;
            }
            if during_join {
                assert!(token.is_cancelled());
                complete_launch.as_mut().await;
            } else if force {
                assert!(!token.is_cancelled());
            }
        } else {
            closing.await.unwrap();
        }
        release_close.send(()).unwrap();
        rig.probe
            .sink(root)
            .send(HarnessEvent::Exited { error: None })
            .await
            .unwrap();
    });
    tree.unwrap();
    if let Some(plain) = plain {
        plain.await.unwrap().unwrap();
    }
    assert_eq!(token.is_cancelled(), !force);
    if !during_join {
        complete_launch.await;
    }
}

#[tokio::test]
async fn cutover_live_rowless_launch_cancel_returns_its_grant_without_a_settlement() {
    assert_live_rowless_launch_receipt(RowlessLaunchEnd::DelegateStop).await;
}

#[tokio::test]
async fn cutover_live_rowless_launch_failure_returns_its_grant_without_a_settlement() {
    assert_live_rowless_launch_receipt(RowlessLaunchEnd::Failure).await;
}

async fn assert_live_rowless_launch_receipt(end: RowlessLaunchEnd) {
    use fleet_store::broker_delivery::{GenerationId, generation};

    tokio::time::timeout(WAIT, async {
        let tree = !matches!(
            end,
            RowlessLaunchEnd::Failure | RowlessLaunchEnd::DelegateStop
        );
        let (rig, parent) = if tree {
            let rig = Rig::with_policy(quiet(), None, false).await;
            let root = rig
                .root_with_harness(HarnessKind::Acp, "fake:chunks=1,close_without_exit=1")
                .await;
            (rig, root)
        } else {
            let rig = Rig::new().await;
            let root = rig.root().await;
            (rig, root)
        };
        enable_cutover(&rig).await;
        let inner = rig.inner();
        let (granted, release) = inner.gates.launch_granted.arm(parent);
        let (finished, finish) = inner.gates.launched.arm(parent);
        let host = rig.kernel.broker.tool_host(parent);
        let launch = tokio::spawn(async move {
            host.call(
                ToolCallCtx::default(),
                "fleet_delegate",
                json!({"agent": LONG, "prompt": "never launch this delegate"}),
            )
            .await
        });
        let child = granted.await.unwrap();
        let key = GenerationId {
            parent,
            child,
            generation: 1,
        };
        let receipt = move |conn: &rusqlite::Connection| -> fleet_store::Result<_> {
            Ok(conn.query_row(
                "SELECT outcome,
                    EXISTS (SELECT 1 FROM sessions WHERE id = ?1)
                 FROM broker_delivery_owner_operations
                 WHERE session_id = ?1 AND kind = 'launch_grant'",
                [child.as_uuid()],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?)),
            )?)
        };
        let store = &inner.deps.store;
        assert_eq!(
            store.read(receipt).await.unwrap(),
            ("pending".into(), false)
        );
        assert_eq!(rig.kernel.broker.tree_stats(parent).running, 1);
        let complete_launch = async {
            release.send(()).unwrap();
            assert!(launch.await.unwrap().is_error);
            finished.await.unwrap();
        };
        let force = matches!(end, RowlessLaunchEnd::JoinForce);
        let failed = matches!(end, RowlessLaunchEnd::Failure) || force;
        if matches!(end, RowlessLaunchEnd::Failure) {
            let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
            db.execute_batch(
                "CREATE TABLE refused_launch (id BLOB PRIMARY KEY);
                 CREATE TRIGGER refuse_launch BEFORE INSERT ON sessions
                 WHEN NEW.id IN (SELECT id FROM refused_launch)
                 BEGIN SELECT RAISE(ABORT, 'synthetic session creation refusal'); END;",
            )
            .unwrap();
            db.execute("INSERT INTO refused_launch VALUES (?1)", [child.as_uuid()])
                .unwrap();
            complete_launch.await;
        } else if tree {
            stop_tree_with_rowless_launch(&rig, parent, child, end, complete_launch).await;
        } else {
            let stopped = rig
                .tool(parent, "fleet_delegate_stop", json!({"delegate": child}))
                .await;
            assert_eq!(stopped["stopped"], true, "{stopped}");
            complete_launch.await;
        }
        let expected = if failed {
            "launch_failed_before_session"
        } else {
            "launch_cancelled_before_session"
        };
        let outcome = store.read(receipt).await.unwrap();
        assert_eq!(outcome, (expected.into(), false));
        assert!(
            store
                .read(move |conn| generation(conn, key))
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .read(move |conn| fleet_store::delegations::get(conn, child))
                .await
                .unwrap()
                .is_none()
        );
        let listing = rig
            .kernel
            .broker
            .list(parent, PageRequest::default())
            .await
            .unwrap();
        let projected = listing
            .items
            .iter()
            .find(|row| row.child == child)
            .expect("the exact launch receipt remains visible in the terminal listing");
        assert_eq!(
            projected.status,
            if failed {
                DelegationStatus::Failed
            } else {
                DelegationStatus::Stopped
            }
        );
        assert!(projected.waiting_on.is_none());
        assert_eq!(
            projected.results,
            [] as [fleet_core::model::DelegationResult; 0]
        );
        let host = rig.kernel.broker.tool_host(parent);
        assert!(
            host.call(
                ToolCallCtx::default(),
                "fleet_delegate_message",
                json!({"delegate": child, "message": "must not dispatch"})
            )
            .await
            .is_error
        );
        assert_eq!(
            store
                .read(move |conn| fleet_store::broker_delivery::unread(conn, parent, None, 10))
                .await
                .unwrap(),
            [] as [fleet_store::broker_delivery::Generation; 0]
        );
        let stats = rig.kernel.broker.tree_stats(parent);
        assert_eq!((stats.active, stats.running), (0, 0));
        assert!(!rig.probe.sinks.lock().contains_key(&child));
        finish.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_final_notice_counts_the_child_as_settled_when_the_report_becomes_visible() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let inner = rig.inner();
        let delivery = fleet_store::broker_delivery::cutover::activate_store(&inner.deps.store)
            .await
            .unwrap();
        inner.delivery.set(delivery).unwrap();
        let parent = rig.root().await;
        let child = rig.long_delegate(parent).await;
        assert_eq!(inner.state.lock().kids_of(parent), 1);

        let (visible, release) = inner.gates.settlement_report_visible.arm(child);
        rig.kernel.sessions.interrupt(child).await.unwrap();
        assert_eq!(visible.await.unwrap(), 0, "active children at publication");
        assert_eq!(inner.deliver_now(parent).await, Some(Delivery::Delivered));
        let child_id = child.to_string();
        let notice = wait_for("the child report in the transcript", || async {
            rig.user_texts(parent)
                .await
                .into_iter()
                .find(|text| text.contains(&child_id))
        })
        .await;
        assert!(
            notice.contains("none of your delegates is still running"),
            "{notice}"
        );

        release.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_publishes_the_last_child_report_before_clearing_the_wait() {
    use fleet_core::event::EventKind;
    use fleet_protocol::event::{EventBody, SubscriptionFilter};
    use fleet_store::broker_delivery::{cutover, unread};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        let inner = rig.inner();
        let import = cutover::activate_store(&inner.deps.store).await.unwrap();
        inner.delivery.set(import).unwrap();
        let mut sub = rig
            .kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .unwrap();
        let child = rig
            .tool(
                parent,
                "fleet_delegate",
                json!({
                    "agent": "fake:tools=1,approval=1",
                    "permission_mode": "ask",
                    "prompt": "wait for approval"
                }),
            )
            .await["delegate"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        restart_event(&mut sub, |body| {
            matches!(body, EventBody::Session { event, .. } if event.session == child && matches!(event.kind, EventKind::ApprovalRequested { .. }))
        })
        .await;
        let (settling, commit) = inner.persist.before_settle.arm(child);
        let (published, finish) = inner.gates.settlement_published.arm(child);
        rig.kernel.sessions.interrupt(child).await.unwrap();
        settling.await.unwrap();
        {
            let state = inner.state.lock();
            assert_eq!(state.kids_of(parent), 1, "the receipt has not committed");
            assert!(!state.notices.contains_key(&parent));
        }
        commit.send(()).unwrap();
        published.await.unwrap();
        {
            let state = inner.state.lock();
            assert_eq!(state.kids_of(parent), 0);
            assert!(state.notices[&parent].has_news());
        }
        let reports = inner
            .deps
            .store
            .read(move |conn| unread(conn, parent, None, 2))
            .await
            .unwrap();
        let [report] = reports.as_slice() else {
            panic!("expected the exact committed report");
        };
        assert_eq!(report.record.child, child);
        assert_eq!(report.record.generation, 1);
        finish.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_settlement_acknowledges_only_a_committed_record() {
    use fleet_store::broker_delivery::cutover;

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        let child = SessionId::new();
        let inner = rig.inner();
        let store = &inner.deps.store;
        cutover::activate_store(store).await.unwrap();
        let record = settled_delegate(parent, child);
        assert!(inner.persist.settle(record, None).await.is_err());
        assert!(
            store
                .read(move |conn| fleet_store::delegations::get(conn, child))
                .await
                .unwrap()
                .is_none()
        );
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_resume_exhaustion_keeps_unread_reports_through_exact_wait_settlement() {
    use fleet_store::broker_delivery::{GenerationState, OwnerPhase, generation, owner_snapshot};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let receiver = rig.idle_waiting_delegate(root).await;
        let reporter = rig.root().await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        let report = commit_test_report(inner, receiver, reporter).await;
        rig.kernel.sessions.park(receiver).await.unwrap();
        let owner = || async {
            store
                .read(move |conn| owner_snapshot(conn, receiver))
                .await
                .unwrap()
                .unwrap()
        };
        let waiting = owner().await;
        assert_eq!(waiting.phase, OwnerPhase::Waiting);
        assert!(!waiting.slot_held);
        rig.report(receiver, reporter);
        inner
            .state
            .lock()
            .notices
            .get_mut(&receiver)
            .unwrap()
            .retries = super::notice::MAX_RESUME_RETRIES;
        *rig.probe.fail_open.lock() = Some(receiver);
        let (settling, commit) = inner.persist.before_settle.arm(receiver);
        assert_eq!(inner.deliver_now(receiver).await, Some(Delivery::Retry));
        settling.await.unwrap();
        let before_commit = owner().await;
        assert_eq!(before_commit.turn, waiting.turn);
        assert_eq!(before_commit.wait, waiting.wait);
        assert!(!before_commit.slot_held);
        assert_eq!(
            rig.queued(receiver),
            [reporter],
            "keep the exact unread batch before settlement commits"
        );
        let (settled, finish) = inner.gates.settlement_published.arm(receiver);
        commit.send(()).unwrap();
        settled.await.unwrap();
        let record = store
            .read(move |conn| {
                generation(
                    conn,
                    fleet_store::broker_delivery::GenerationId {
                        parent: root,
                        child: receiver,
                        generation: waiting.key.generation.unwrap(),
                    },
                )
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(record.state, GenerationState::Settled);
        assert_eq!(record.record.status, DelegationStatus::Failed);
        assert_eq!(record.record.reason.as_deref(), Some("resume_failed"));
        assert_eq!(record.record.results.len(), 1);
        assert_eq!(accepted_test_report(store, report).await, None);
        assert_eq!(rig.queued(root), [receiver]);
        finish.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_projection_event_reflects_acceptance_that_preceded_projection() {
    use fleet_protocol::event::{EventBody, SubscriptionFilter};
    use fleet_store::broker_delivery::GenerationId;

    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let parent = rig.root().await;
        let child = rig.long_delegate(parent).await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        let (projecting, release) = inner.persist.receipt.before_projection.arm(child);
        let mut events = rig
            .kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .unwrap();
        rig.kernel.sessions.stop(child).await.unwrap();
        projecting.await.unwrap();
        wait_for(
            "the exact report reaches the receiver before projection",
            || async { (rig.queued(parent) == [child]).then_some(()) },
        )
        .await;
        let key = GenerationId {
            parent,
            child,
            generation: 1,
        };
        let turn = rig
            .send(parent, "accept the report before projection")
            .await;
        let accepted = accepted_test_report(store, key).await.unwrap();
        assert_eq!(accepted.target.turn, turn);
        assert_eq!(accepted.reports, [key]);
        release.send(()).unwrap();
        let (projected, mut seen_through) = loop {
            if let Some(crate::bus::Delivery::Event(event)) = events.next().await
                && let EventBody::DelegationUpserted(rec) = event.body.as_ref()
                && rec.child == child
                && rec.status.is_terminal()
            {
                break (rec.clone(), event.cursor.seq);
            }
        };
        let stored = store
            .read(move |conn| fleet_store::delegations::get(conn, child))
            .await
            .unwrap()
            .unwrap();
        assert!(stored.notified);
        assert_eq!(projected, stored);
        rig.turn_ended(parent, turn).await;
        rig.actor_idle(parent).await;
        inner.persist.flush().await;
        let announced_through = rig.kernel.bus().head().seq;
        let mut notified = 1;
        while seen_through < announced_through {
            let Some(crate::bus::Delivery::Event(event)) = events.next().await else {
                panic!("lost a lifecycle event before the persister barrier");
            };
            seen_through = event.cursor.seq;
            if let EventBody::DelegationUpserted(rec) = event.body.as_ref()
                && rec.child == child
                && rec.generation == key.generation
                && rec.status.is_terminal()
                && rec.notified
            {
                notified += 1;
            }
        }
        assert_eq!(notified, 1, "completion notified exactly once");
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[test]
fn racing_bus_offers_announce_one_terminal_notified_event() {
    use crate::bus::{BusConfig, EventBus};
    use fleet_protocol::event::{Epoch, EventBody};

    let bus = EventBus::new(Epoch(1), BusConfig::default());
    let mut record = settled_delegate(SessionId::new(), SessionId::new());
    record.notified = true;
    let offer = EventBody::DelegationUpserted(record);
    let ready = &std::sync::Barrier::new(2);
    let publish = || {
        ready.wait();
        bus.publish(offer.clone());
    };
    std::thread::scope(|scope| {
        let first = scope.spawn(publish);
        publish();
        first.join().unwrap();
    });
    assert_eq!(bus.head().seq, 1, "only one offer is journaled");
}

#[test]
fn a_new_generation_clears_the_bus_announcement_mark() {
    use crate::bus::{BusConfig, EventBus};
    use fleet_protocol::event::{Epoch, EventBody};

    let bus = EventBus::new(Epoch(1), BusConfig::default());
    let child = SessionId::new();
    let mut first = settled_delegate(SessionId::new(), child);
    first.notified = true;
    bus.publish(EventBody::DelegationUpserted(first.clone()));
    assert_eq!(bus.announced_delegation(child), Some(first.generation));

    let generation = first.generation + 1;
    bus.publish(EventBody::DelegationUpserted(
        fleet_core::model::Delegation {
            generation,
            status: DelegationStatus::Queued,
            phase: DelegationPhase::Queued,
            notified: false,
            ..first.clone()
        },
    ));
    assert_eq!(bus.announced_delegation(child), None);
    let mut next = first;
    next.generation = generation;
    next.results[0].generation = generation;
    let before = bus.head();
    bus.publish(EventBody::DelegationUpserted(next.clone()));
    bus.publish(EventBody::DelegationUpserted(next));
    assert_eq!(bus.head().seq, before.seq + 1);
    assert_eq!(bus.announced_delegation(child), Some(generation));
}

#[tokio::test]
async fn cutover_retries_a_committed_settlements_projection_without_replaying_its_effects() {
    use fleet_store::broker_delivery::{GenerationId, GenerationState, generation, unread};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let parent = rig.root().await;
        let unrelated_parent = rig.root().await;
        let child = rig.long_delegate(parent).await;
        let unrelated_child = rig.long_delegate(unrelated_parent).await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        let generation_id = GenerationId { parent, child, generation: 1 };
        {
            let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
            db.execute_batch("CREATE TABLE blocked_projection (child_id BLOB PRIMARY KEY);
                CREATE TRIGGER refuse_projection BEFORE UPDATE OF projected ON broker_delivery_generations
                WHEN OLD.projected = 0 AND NEW.projected = 1
                    AND EXISTS (SELECT 1 FROM blocked_projection WHERE child_id = NEW.child_id)
                BEGIN SELECT RAISE(ABORT, 'synthetic projection refusal'); END;").unwrap();
            db.execute("INSERT INTO blocked_projection VALUES (?1)", [child.as_bytes()]).unwrap();
        }

        let (settled, finish) = inner.gates.settlement_published.arm(child);
        rig.kernel.sessions.stop(child).await.unwrap();
        settled.await.unwrap();
        finish.send(()).unwrap();
        inner.persist.flush().await;
        assert_eq!(rig.kernel.broker.tree_stats(parent).running, 0);
        assert_eq!(rig.queued(parent), [child]);
        let projected = || async {
            store.read(move |conn| {
                let snapshot = conn.unchecked_transaction()?;
                let row = generation(&snapshot, generation_id)?.expect("settlement committed");
                assert_eq!(row.state, GenerationState::Settled);
                let (operation, effects): (uuid::Uuid, i64) = snapshot.query_row(
                    "SELECT operation_id, pending_effects FROM broker_delivery_owner_operations
                     WHERE session_id = ?1 AND kind = 'end_owner' AND outcome = 'settled'",
                    [child.as_bytes()],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                let applied = fleet_store::delegations::get(&snapshot, child)? == Some(row.record);
                assert_eq!(applied, effects == 0, "projection and effect acknowledgment are atomic");
                snapshot.commit()?;
                Ok(applied.then_some(operation))
            })
            .await
            .unwrap()
        };
        assert_eq!(projected().await, None);

        let (unrelated_settled, unrelated_finish) = inner.gates.settlement_published.arm(unrelated_child);
        rig.kernel.sessions.stop(unrelated_child).await.unwrap();
        unrelated_settled.await.unwrap();
        unrelated_finish.send(()).unwrap();
        assert_eq!(rig.queued(unrelated_parent), [unrelated_child]);

        {
            let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
            db.execute("DELETE FROM blocked_projection WHERE child_id = ?1", [child.as_bytes()]).unwrap();
        }
        let operation = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(operation) = projected().await {
                    break operation;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.expect("the committed settlement's projection reconciles without a restart");
        let replay = store.write(fleet_store::WriteCmd::BrokerDelivery(Box::new(
            fleet_store::broker_delivery::Write::ProjectSettlement { operation, generation: generation_id },
        ))).await.unwrap();
        assert_eq!(replay.rows, 0);
        let reports = store.read(move |conn| unread(conn, parent, None, 2)).await.unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(GenerationId::from(&reports[0].record), generation_id);
        assert_eq!(rig.queued(parent), [child]);
        assert_eq!(rig.kernel.broker.tree_stats(parent).running, 0);
        rig.kernel.shutdown().await;
    }).await.unwrap();
}

#[tokio::test]
async fn cutover_failed_settlement_quarantines_and_reports_the_parent_wait_failure() {
    use fleet_store::broker_delivery::{GenerationId, GenerationState, generation, unread};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let root = rig.root().await;
        enable_cutover(&rig).await;
        let parent = rig.long_delegate(root).await;
        let child = rig.long_delegate(parent).await;
        let inner = rig.inner();
        let SessionState::Running { turn } = rig.state(parent).await else {
            panic!("the delegated parent must have an active turn");
        };
        native_end(&rig, parent, turn).await;
        wait_for("the delegated parent waits for its last child", || async {
            (inner.state.lock().runs[&parent].wait_completion.is_some()).then_some(())
        })
        .await;
        let key = GenerationId {
            parent,
            child,
            generation: 1,
        };
        {
            let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
            db.execute_batch(
                "CREATE TABLE rejected_settlement (child_id BLOB PRIMARY KEY);
                 CREATE TRIGGER reject_settlement BEFORE UPDATE OF state ON broker_delivery_generations
                 WHEN NEW.state = 'settled' AND NEW.child_id IN (SELECT child_id FROM rejected_settlement)
                 BEGIN SELECT RAISE(ABORT, 'synthetic settlement refusal'); END;",
            )
            .unwrap();
            db.execute("INSERT INTO rejected_settlement VALUES (?1)", [child.as_bytes()])
                .unwrap();
        }

        let (published, release) = inner.gates.settlement_published.arm(child);
        rig.kernel.sessions.stop(child).await.unwrap();
        published.await.unwrap();

        let (failed, reports) = inner
            .deps
            .store
            .read(move |conn| Ok((generation(conn, key)?, unread(conn, parent, None, 2)?)))
            .await
            .unwrap();
        let failed = failed.expect("the storage failure has a durable disposition");
        assert_eq!(failed.state, GenerationState::Quarantined);
        assert!(!failed.report);
        assert_eq!(reports, []);
        assert_eq!(rig.queued(parent), []);
        {
            let state = inner.state.lock();
            assert!(!state.runs.contains_key(&child));
            assert_eq!(state.kids_of(parent), 0);
            assert!(
                state.runs.get(&parent).is_none_or(|run| run.wait_completion.is_none()),
                "the failed write left the delegated parent waiting on its last child"
            );
        }

        release.send(()).unwrap();
        let parent_key = GenerationId { parent: root, child: parent, generation: 1 };
        let parent_result = wait_for("the last-child wait exposes a storage error", || async {
            let stored = inner.deps.store.read(move |conn| generation(conn, parent_key)).await.unwrap().unwrap();
            (stored.state == GenerationState::Settled).then_some(stored.record)
        }).await;
        assert_eq!(parent_result.status, DelegationStatus::Failed);
        assert_eq!(parent_result.reason.as_deref(), Some("storage_error"));
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_failed_child_settlement_before_parent_turn_end_is_not_success() {
    use fleet_store::broker_delivery::{GenerationId, GenerationState, generation};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let root = rig.root().await;
        enable_cutover(&rig).await;
        let parent = rig.long_delegate(root).await;
        let child = rig.long_delegate(parent).await;
        let inner = rig.inner();
        let SessionState::Running { turn } = rig.state(parent).await else {
            panic!("the parent has a live turn");
        };
        {
            let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
            db.execute_batch(
                "CREATE TABLE refused_child (id BLOB PRIMARY KEY);
                 CREATE TRIGGER refuse_child_settlement BEFORE UPDATE OF state ON broker_delivery_generations
                 WHEN NEW.state = 'settled' AND NEW.child_id IN (SELECT id FROM refused_child)
                 BEGIN SELECT RAISE(ABORT, 'synthetic settlement refusal'); END;",
            )
            .unwrap();
            db.execute("INSERT INTO refused_child VALUES (?1)", [child.as_bytes()])
                .unwrap();
        }
        let (failed, release_failure) = inner.gates.settlement_published.arm(child);
        rig.kernel.sessions.stop(child).await.unwrap();
        failed.await.unwrap();
        assert_eq!(rig.state(parent).await, SessionState::Running { turn });
        let key = GenerationId { parent, child, generation: 1 };
        let stored = inner.deps.store.read(move |conn| generation(conn, key)).await.unwrap().unwrap();
        assert_eq!(stored.state, GenerationState::Quarantined);
        assert!(stored.accepted_by.is_none(), "the last child's report is still owed");
        release_failure.send(()).unwrap();

        let (settled, release_settlement) = inner.gates.settlement_published.arm(parent);
        native_end(&rig, parent, turn).await;
        settled.await.unwrap();
        let key = GenerationId { parent: root, child: parent, generation: 1 };
        let result = inner.deps.store.read(move |conn| generation(conn, key)).await.unwrap().unwrap();
        release_settlement.send(()).unwrap();
        assert_eq!(result.record.status, DelegationStatus::Failed, "a prior child write failure must not become a successful wait");
        assert_eq!(result.record.reason.as_deref(), Some("storage_error"));
        rig.kernel.shutdown().await;
    }).await.unwrap();
}

#[tokio::test]
async fn cutover_late_settlement_receipt_rearms_after_exact_id_read_error() {
    assert_late_settlement_receipt_retries_read(false, false).await;
}

#[tokio::test]
async fn cutover_late_settlement_receipt_rearms_after_exact_id_read_timeout() {
    assert_late_settlement_receipt_retries_read(true, false).await;
}

#[tokio::test]
async fn cutover_late_settlement_rearms_after_final_operation_receipt_error() {
    assert_late_settlement_receipt_retries_read(false, true).await;
}

#[tokio::test]
async fn cutover_late_settlement_rearms_after_final_operation_receipt_timeout() {
    assert_late_settlement_receipt_retries_read(true, true).await;
}

#[tokio::test]
async fn cutover_start_cancel_holds_its_slot_until_a_terminal_receipt() {
    use fleet_store::broker_delivery::{GenerationId, GenerationState, generation};

    let past_budgets = super::persist::SETTLEMENT_ACK_BUDGET + Duration::from_secs(6);
    tokio::time::timeout(WAIT + past_budgets + WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        enable_cutover(&rig).await;
        let inner = rig.inner();
        let (opening, open) = rig.kernel.sessions.starting_gate().arm_any();
        let host = rig.kernel.broker.tool_host(parent);
        let launch = tokio::spawn(async move {
            host.call(
                ToolCallCtx::default(),
                "fleet_delegate",
                json!({"agent": LONG, "prompt": "must not reach the harness"}),
            )
            .await
        });
        opening.await.unwrap();
        let child = *inner.state.lock().runs.keys().next().unwrap();
        assert_eq!(rig.kernel.broker.tree_stats(parent).running, 1);
        let (settling, commit) = inner.persist.before_settle.arm(child);
        let stopped = rig
            .tool(parent, "fleet_delegate_stop", json!({"delegate": child}))
            .await;
        assert_eq!(stopped["stopped"], true, "{stopped}");
        open.send(()).unwrap();
        settling.await.unwrap();
        assert!(launch.await.unwrap().is_error);

        let (waiter, verdict) = tokio::sync::oneshot::channel();
        inner
            .state
            .lock()
            .runs
            .get_mut(&child)
            .unwrap()
            .settlement_waiters
            .push(waiter);
        tokio::time::pause();
        tokio::time::sleep(past_budgets).await;
        tokio::time::resume();
        assert!(
            !verdict.await.unwrap(),
            "the bounded wait has no confirmed verdict"
        );
        let key = GenerationId {
            parent,
            child,
            generation: 1,
        };
        let stored = inner
            .deps
            .store
            .read(move |conn| generation(conn, key))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.state, GenerationState::Active);
        assert_eq!(
            rig.kernel.broker.tree_stats(parent).running,
            1,
            "a missing receipt cannot release the slot"
        );
        assert!(!stored.report);

        let (published, finish) = inner.gates.settlement_published.arm(child);
        commit.send(()).unwrap();
        published.await.unwrap();
        assert_eq!(rig.kernel.broker.tree_stats(parent).running, 0);
        let settled = inner
            .deps
            .store
            .read(move |conn| generation(conn, key))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled.state, GenerationState::Settled);
        assert_eq!(settled.record.status, DelegationStatus::Stopped);
        assert_eq!(rig.user_texts(child).await, [] as [String; 0]);
        finish.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_exact_wait_end_retries_after_a_writer_rollback() {
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let parent = rig.delegate(root, "fake:chunks=1,steer=1", "!wait").await;
        let _child = rig.long_delegate(parent).await;
        let inner = rig.inner();
        let read_owner = || async {
            inner
                .deps
                .store
                .read(move |conn| owner_snapshot(conn, parent))
                .await
                .unwrap()
                .unwrap()
        };
        let before = read_owner().await;
        assert!(before.slot_held);
        let turn = before.turn.unwrap().turn;
        let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
        db.execute_batch(
            "CREATE TRIGGER refuse_exact_wait BEFORE UPDATE OF phase ON broker_delivery_turn_owners
             WHEN NEW.phase = 'waiting' AND OLD.phase != 'waiting'
             BEGIN SELECT RAISE(ABORT, 'synthetic End-to-wait rollback'); END;",
        )
        .unwrap();
        let (failed, retry) = inner.gates.wait_write_failed.arm(parent);
        rig.end_person_send_turn(parent, turn).await;
        let (operation, wait) = failed.await.unwrap();
        assert_eq!(read_owner().await, before);
        assert!(inner.state.lock().runs[&parent].reservation.is_some());
        db.execute_batch("DROP TRIGGER refuse_exact_wait").unwrap();
        drop(db);
        retry.send(()).unwrap();
        let settled = wait_for("the exact End enters its wait", || async {
            let owner = read_owner().await;
            (owner.phase == OwnerPhase::Waiting && !owner.slot_held).then_some(owner)
        })
        .await;
        assert_eq!(settled.turn, before.turn);
        assert_eq!(settled.key.revision, before.key.revision + 1);
        assert_eq!(settled.wait, Some(wait));
        let committed = inner
            .deps
            .store
            .read(move |conn| {
                Ok(conn.query_row(
                    "SELECT COUNT(*) FROM broker_delivery_owner_operations
                     WHERE session_id = ?1 AND operation_id = ?2 AND kind = 'end_owner'",
                    rusqlite::params![parent.as_uuid(), operation],
                    |row| row.get::<_, u32>(0),
                )?)
            })
            .await
            .unwrap();
        assert_eq!(committed, 1);
        wait_for("the broker applies the exact wait once", || async {
            let state = inner.state.lock();
            let run = &state.runs[&parent];
            (!run.settling && run.reservation.is_none()).then_some(())
        })
        .await;
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_submits_settlement_after_two_activation_read_failures() {
    use fleet_store::broker_delivery::{GenerationId, GenerationState, generation};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let parent = rig.root().await;
        let child = rig.long_delegate(parent).await;
        let other_parent = rig.root().await;
        let other = rig.long_delegate(other_parent).await;
        let inner = rig.inner();
        inner.persist.receipt.fail_activation.arm(child);
        inner.persist.receipt.fail_second_activation.arm(child);
        let (retrying, read) = inner.persist.receipt.activation_read_retry.arm(child);
        let (published, release) = inner.gates.settlement_published.arm(child);
        rig.kernel.sessions.stop(child).await.unwrap();
        retrying.await.unwrap();
        assert_eq!(rig.kernel.broker.tree_stats(parent).running, 1);
        rig.finish(other_parent, other).await;
        assert_eq!(rig.kernel.broker.tree_stats(other_parent).running, 0);
        read.send(()).unwrap();
        published.await.unwrap();
        let reports = inner
            .deps
            .store
            .read(move |conn| {
                generation(
                    conn,
                    GenerationId {
                        parent,
                        child,
                        generation: 1,
                    },
                )
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reports.state, GenerationState::Settled);
        assert!(reports.report);
        assert_eq!(rig.kernel.broker.tree_stats(parent).running, 0);
        release.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_writer_rollback_of_claim_wake_returns_only_its_provisional_slot() {
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let parent = rig.delegate(root, "fake:chunks=1,steer=1", "!wait").await;
        let child = rig.long_delegate(parent).await;
        rig.end_person_send_wait(parent).await;
        let inner = rig.inner();
        let read_owner = || async {
            inner
                .deps
                .store
                .read(move |conn| owner_snapshot(conn, parent))
                .await
                .unwrap()
                .unwrap()
        };
        let predecessor = read_owner().await;
        assert_eq!(predecessor.phase, OwnerPhase::Waiting);
        assert!(!predecessor.slot_held);
        let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
        db.execute_batch(
            "CREATE TRIGGER refuse_claim_wake BEFORE UPDATE OF phase ON broker_delivery_turn_owners
             WHEN OLD.phase = 'waiting' AND NEW.phase = 'reserved'
             BEGIN SELECT RAISE(ABORT, 'synthetic ClaimWake rollback'); END;",
        )
        .unwrap();
        rig.finish(parent, child).await;
        wait_for("one exact unread report", || async {
            rig.queued(parent).contains(&child).then_some(())
        })
        .await;
        assert_eq!(inner.deliver_now(parent).await, Some(Delivery::ReadRetry));
        assert_eq!(read_owner().await, predecessor);
        assert!(inner.state.lock().runs[&parent].reservation.is_none());
        assert_eq!(rig.mentions(parent, child).await, 0);
        db.execute_batch("DROP TRIGGER refuse_claim_wake").unwrap();
        drop(db);
        assert_eq!(inner.deliver_now(parent).await, Some(Delivery::Delivered));
        wait_for("the sole report prompt", || async {
            (rig.mentions(parent, child).await == 1).then_some(())
        })
        .await;
        rig.actor_idle(parent).await;
        assert_eq!(rig.mentions(parent, child).await, 1);
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_settlement_retries_a_failed_activation_read() {
    use fleet_store::broker_delivery::{GenerationId, GenerationState, generation};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        enable_cutover(&rig).await;
        let child = rig.long_delegate(parent).await;
        let inner = rig.inner();
        inner.persist.receipt.fail_activation.arm(child);
        let (published, release) = inner.gates.settlement_published.arm(child);
        rig.kernel.sessions.stop(child).await.unwrap();
        published.await.unwrap();
        let key = GenerationId {
            parent,
            child,
            generation: 1,
        };
        let committed = inner
            .deps
            .store
            .read(move |conn| generation(conn, key))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(committed.state, GenerationState::Settled);
        assert!(committed.report);
        release.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

async fn assert_late_settlement_receipt_retries_read(timeout: bool, final_receipt: bool) {
    use fleet_store::broker_delivery::{GenerationId, generation};

    let past_budgets = super::persist::SETTLEMENT_ACK_BUDGET + Duration::from_secs(6);
    tokio::time::timeout(WAIT + past_budgets + WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let parent = rig.root().await;
        let child = rig.long_delegate(parent).await;
        rig.set_notice_quiet(0).await;
        let inner = rig.inner();
        let key = GenerationId {
            parent,
            child,
            generation: 1,
        };
        let (settling, commit) = inner.persist.before_settle.arm(child);
        rig.kernel.sessions.stop(child).await.unwrap();
        settling.await.unwrap();

        tokio::time::pause();
        tokio::time::sleep(past_budgets).await;
        tokio::time::resume();
        assert!(accepted_test_report(&inner.deps.store, key).await.is_none());
        let (waking, release_wake) = inner.gates.timer_claim.arm(parent);
        let read = if final_receipt {
            inner.persist.receipt.defer_verdict.arm(child);
            if timeout {
                Some(inner.persist.receipt.read.arm(child))
            } else {
                inner.persist.receipt.fail_read.arm(child);
                None
            }
        } else if timeout {
            Some(inner.gates.late_read.arm(parent))
        } else {
            inner.gates.late_lookup.arm(parent);
            None
        };
        commit.send(()).unwrap();
        inner.persist.flush().await;
        let stored = inner
            .deps
            .store
            .read(move |conn| generation(conn, key))
            .await
            .unwrap()
            .unwrap();
        assert!(stored.report, "the late report was committed");
        if let Some((reading, mut release)) = read {
            reading.await.unwrap();
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(6)).await;
            release.closed().await;
            tokio::time::resume();
        }
        tokio::time::timeout(WAIT, waking)
            .await
            .expect("the late receipt reconciles a live wake after a failed read")
            .unwrap();
        assert_eq!(rig.state(parent).await, SessionState::Idle);
        assert_eq!(rig.queued(parent), [child]);
        let (dispatched, release_dispatch) = rig.kernel.sessions.dispatch_pause().arm(parent);
        release_wake.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), dispatched)
            .await
            .expect("the reconciled wake dispatches the exact late report")
            .unwrap();
        let receipt = accepted_test_report(&inner.deps.store, key).await.unwrap();
        assert_eq!(receipt.reports, [key]);
        release_dispatch.send(()).unwrap();
        tokio::time::timeout(WAIT, rig.kernel.shutdown())
            .await
            .expect("late report dispatch does not block shutdown");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_delayed_normal_settlement_receipt_cannot_requeue_an_accepted_report() {
    use fleet_store::broker_delivery::GenerationId;

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        enable_cutover(&rig).await;
        let child = rig.long_delegate(parent).await;
        let report = GenerationId {
            parent,
            child,
            generation: 1,
        };
        let inner = rig.inner();
        let store = &inner.deps.store;
        let (committed, apply) = inner.gates.settlement_receipt_ready.arm(child);
        rig.kernel.sessions.interrupt(child).await.unwrap();
        committed.await.unwrap();
        rig.kernel.sessions.stop(parent).await.unwrap();
        rig.person_writes(parent, "read the committed report on reopen")
            .await;
        rig.actor_idle(parent).await;
        let first = accepted_test_report(store, report).await.unwrap();
        let child_id = child.to_string();
        let notice = rig
            .user_texts(parent)
            .await
            .into_iter()
            .find(|text| text.contains(&child_id))
            .expect("the committed report in the reopening turn");
        assert!(
            notice.contains("none of your delegates is still running"),
            "{notice}"
        );
        let next = commit_test_report(inner, parent, rig.root().await).await;
        rig.report(parent, next.child);
        let (published, finish) = inner.gates.settlement_published.arm(child);
        apply.send(()).unwrap();
        published.await.unwrap();
        assert_eq!(rig.queued(parent), [next.child]);
        finish.send(()).unwrap();
        rig.person_writes(parent, "read the next report").await;
        assert_eq!(
            accepted_test_report(store, next).await.unwrap().reports,
            [next]
        );
        assert_eq!(
            accepted_test_report(store, report).await.unwrap().target,
            first.target
        );
        assert_eq!(rig.mentions(parent, child).await, 1);
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_late_snapshot_cannot_restore_a_same_life_acceptance() {
    assert_late_snapshot_respects_acceptance(false).await;
}

#[tokio::test]
async fn cutover_late_snapshot_cannot_restore_a_reopened_acceptance() {
    assert_late_snapshot_respects_acceptance(true).await;
}

async fn assert_late_snapshot_respects_acceptance(reopen: bool) {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let parent = rig.root().await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        let report = commit_test_report(inner, parent, rig.root().await).await;
        let (read, publish) = inner.gates.late_snapshot.arm(parent);
        let mut task = tokio::spawn({
            let inner = Arc::clone(inner);
            async move { inner.reconcile_settlement_report(report, true).await }
        });
        read.await.unwrap();
        let next = if reopen {
            rig.kernel.sessions.stop(parent).await.unwrap();
            rig.person_writes(parent, "read the reopened report once")
                .await;
            rig.actor_idle(parent).await;
            let next = commit_test_report(inner, parent, rig.root().await).await;
            rig.report(parent, next.child);
            next
        } else {
            rig.report(parent, report.child);
            inner.interest_changed(&inner.state.lock(), parent);
            let life = inner.state.lock().notices[&parent].life;
            let (writing, accept) = inner.gates.report_acceptance_writing.arm(parent);
            let (turn, next) = tokio::join!(
                Box::pin(rig.send(parent, "read the current report once")),
                async {
                    writing.await.unwrap();
                    let next = commit_test_report(inner, parent, rig.root().await).await;
                    rig.report(parent, next.child);
                    accept.send(()).unwrap();
                    next
                }
            );
            assert_eq!(
                accepted_test_report(store, report)
                    .await
                    .unwrap()
                    .target
                    .turn,
                turn
            );
            rig.turn_ended(parent, turn).await;
            rig.actor_idle(parent).await;
            assert_eq!(inner.state.lock().notices[&parent].life, life);
            next
        };
        let first = accepted_test_report(store, report).await.unwrap();
        let (reread, apply) = inner.gates.late_read.arm(parent);
        publish.send(()).unwrap();
        tokio::select! {
            reached = reread => reached.unwrap(),
            _ = &mut task => panic!("the stale snapshot must start a fresh read"),
        }
        apply.send(()).unwrap();
        task.await.unwrap();
        inner.interest_changed(&inner.state.lock(), parent);
        assert_eq!(rig.queued(parent), [next.child]);
        rig.person_writes(parent, "read the new report").await;
        assert_eq!(
            accepted_test_report(store, next).await.unwrap().reports,
            [next]
        );
        assert_eq!(
            accepted_test_report(store, report).await.unwrap().target,
            first.target
        );
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_delayed_settlement_stays_held_across_stop_and_reopen() {
    use super::state::Hold;
    use fleet_store::broker_delivery::{GenerationId, unread};

    for during_reopen in [false, true] {
        tokio::time::timeout(WAIT, async {
            let rig = Rig::new().await;
            let parent = rig.root().await;
            enable_cutover(&rig).await;
            let child = rig.delegate(parent, "fake:chunks=1,steer=1", "!wait").await;
            let SessionState::Running { turn: first_turn } = rig.state(child).await else {
                panic!("expected the child's first turn");
            };
            let queued = rig.tool(parent, "fleet_delegate_message", json!({"delegate": child, "message": "!wait"})).await;
            assert_eq!(queued["delivery"], "queued_behind_current_run");
            let inner = rig.inner();
            let store = &inner.deps.store;
            wait_for("the reporting child's first wait", || async {
                rig.kernel.sessions.in_native_wait(child).then_some(())
            }).await;
            let (first_settling, commit_first) = inner.persist.before_settle.arm(child);
            rig.kernel.sessions.steer(child, TurnInput::text("finish the first turn")).await.unwrap();
            first_settling.await.unwrap();
            rig.kernel.sessions.stop(parent).await.unwrap();
            assert_eq!(rig.state(parent).await, SessionState::Stopped);
            commit_first.send(()).unwrap();
            wait_for("the reporting child's final follow-up", || async {
                (matches!(rig.state(child).await, SessionState::Running { turn } if turn != first_turn)
                    && rig.kernel.sessions.in_native_wait(child)).then_some(())
            }).await;
            let held = GenerationId { parent, child, generation: 1 };
            let final_report = GenerationId { generation: 2, ..held };
            {
                let state = inner.state.lock();
                let batch = state.notices.get(&parent).expect("a real held-only batch");
                let [entry] = batch.entries() else { panic!("expected one held report") };
                assert_eq!((entry.child, entry.generation, entry.hold), (child, 1, Hold::ForPerson));
                assert!(batch.timer.is_none(), "a held-only batch must not arm a wake");
            }
            let (settling, commit) = inner.persist.before_settle.arm(child);
            let (settled, release_settlement) = inner.gates.settlement_published.arm(child);
            rig.kernel.sessions.steer(child, TurnInput::text("finish the final follow-up")).await.unwrap();
            settling.await.unwrap();

            let mut reopening = Box::pin(rig.send(parent, "read the held report"));
            let publish = if during_reopen {
                let (loaded, publish) = inner.gates.load_read.arm(parent);
                tokio::select! {
                    reached = loaded => reached.unwrap(),
                    _ = &mut reopening => panic!("the reopen must wait after reading the unread page"),
                }
                Some(publish)
            } else {
                None
            };
            commit.send(()).unwrap();
            settled.await.unwrap();
            assert_eq!(rig.state(parent).await, SessionState::Stopped);
            {
                let state = inner.state.lock();
                let batch = state.notices.get(&parent).expect("the held batch survives until reopen");
                let entries: Vec<_> = batch.entries().iter().map(|entry| (entry.child, entry.generation, entry.hold)).collect();
                let mut expected = vec![(child, 1, Hold::ForPerson)];
                if during_reopen {
                    expected.push((child, 2, Hold::UntilOpen));
                }
                assert_eq!(entries, expected);
                assert!(batch.timer.is_none(), "no wake before the receiver reopens");
            }
            let page = store.read(move |conn| unread(conn, parent, None, 3)).await.unwrap();
            assert_eq!(page.iter().map(|owed| GenerationId::from(&owed.record)).collect::<Vec<_>>(), [held, final_report]);
            assert!(accepted_test_report(store, held).await.is_none());
            assert!(accepted_test_report(store, final_report).await.is_none());
            release_settlement.send(()).unwrap();
            if let Some(publish) = publish {
                publish.send(()).unwrap();
            }

            let turn = reopening.await;
            rig.turn_ended(parent, turn).await;
            rig.actor_idle(parent).await;
            for report in [held, final_report] {
                let receipt = accepted_test_report(store, report).await.unwrap();
                assert_eq!(receipt.target.turn, turn);
                assert_eq!(receipt.reports, [held, final_report]);
            }
            rig.person_writes(parent, "do not repeat the report").await;
            assert_eq!(rig.user_texts(parent).await.iter().filter(|text| text.contains(&child.to_string())).count(), 1);
            assert_eq!(rig.queued(parent), []);
            rig.kernel.shutdown().await;
        }).await.unwrap();
    }
}

#[tokio::test]
async fn cutover_exhausted_settlement_recovery_is_visible_and_isolates_the_generation() {
    use fleet_store::broker_delivery::{
        GenerationId, GenerationState, generation, settlement_receipt, unread,
    };

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        let other_root = rig.root().await;
        enable_cutover(&rig).await;
        let refused_child = rig.long_delegate(parent).await;
        let healthy_child = rig.long_delegate(other_root).await;
        let inner = rig.inner();
        {
            let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
            db.execute_batch(
                "CREATE TABLE unavailable_generation (child_id BLOB PRIMARY KEY);
                 CREATE TRIGGER refuse_settlement_and_quarantine
                 BEFORE UPDATE OF state ON broker_delivery_generations
                 WHEN NEW.state IN ('settled', 'quarantined')
                   AND NEW.child_id IN (SELECT child_id FROM unavailable_generation)
                 BEGIN SELECT RAISE(ABORT, 'synthetic generation write refusal'); END;",
            )
            .unwrap();
            db.execute(
                "INSERT INTO unavailable_generation VALUES (?1)",
                [refused_child.as_bytes()],
            )
            .unwrap();
        }

        let (exhausted, retry) = inner.persist.receipt.owned_recovery.arm(refused_child);
        let (committed, release_committed) = inner.gates.settlement_published.arm(healthy_child);
        rig.kernel.sessions.stop(refused_child).await.unwrap();
        let operation = exhausted
            .await
            .expect("the failing generation reaches a bounded verdict");

        rig.kernel.sessions.stop(healthy_child).await.unwrap();
        committed.await.unwrap();
        let healthy = GenerationId {
            parent: other_root,
            child: healthy_child,
            generation: 1,
        };
        let (healthy_result, failed_reports, receipt) = inner
            .deps
            .store
            .read(move |conn| {
                Ok((
                    generation(conn, healthy)?,
                    unread(conn, parent, None, 2)?,
                    settlement_receipt(conn, operation)?,
                ))
            })
            .await
            .unwrap();
        let healthy_result = healthy_result.unwrap();
        assert_eq!(healthy_result.state, GenerationState::Settled);
        assert!(
            healthy_result.report,
            "an unrelated tree still receives its report"
        );
        assert!(
            failed_reports.is_empty(),
            "a failed write cannot create a report"
        );
        assert_eq!(rig.queued(parent), [] as [SessionId; 0]);
        assert!(receipt.is_none(), "the original write did not commit");
        assert_eq!(
            rig.kernel.broker.tree_stats(parent).running,
            1,
            "keep the charge until a matching terminal receipt commits"
        );
        let inspection = rig
            .tool(parent, "fleet_delegates", json!({"status": "delivery"}))
            .await;
        release_committed.send(()).unwrap();

        assert!(
            inspection["delivery"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| {
                    row["child"] == json!(refused_child)
                        && row["generation"] == 1
                        && row["outcome"] == "storage_error"
                }),
            "the exact failed generation has a visible storage_error: {inspection}"
        );
        let (recovered, release_recovered) = inner.gates.settlement_published.arm(refused_child);
        {
            let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
            db.execute("DELETE FROM unavailable_generation", [])
                .unwrap();
        }
        retry.send(()).unwrap();
        recovered
            .await
            .expect("the original operation reconciles live after storage recovers");
        let (receipt, reports, operations) = inner
            .deps
            .store
            .read(move |conn| {
                let operations: u32 = conn.query_row(
                    "SELECT COUNT(*) FROM broker_delivery_owner_operations
                     WHERE session_id = ?1 AND kind = 'end_owner'",
                    [refused_child.as_bytes()],
                    |row| row.get(0),
                )?;
                Ok((
                    settlement_receipt(conn, operation)?,
                    unread(conn, parent, None, 2)?,
                    operations,
                ))
            })
            .await
            .unwrap();
        let receipt = receipt.expect("the committed receipt uses the original operation ID");
        assert_eq!(
            GenerationId::from(&receipt.record),
            GenerationId {
                parent,
                child: refused_child,
                generation: 1
            }
        );
        assert_eq!(receipt.record.status, DelegationStatus::Stopped);
        assert_eq!(reports, [receipt]);
        assert_eq!(operations, 1, "only the original exact end committed");
        assert_eq!(rig.queued(parent), [refused_child]);
        assert_eq!(rig.kernel.broker.tree_stats(parent).running, 0);
        release_recovered.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_settlement_receipt_survives_the_next_generation_projection() {
    use fleet_store::broker_delivery::{GenerationId, Write, cutover, unread};
    use fleet_store::{WriteCmd, delegations};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        let child = rig.root().await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        cutover::activate_store(store).await.unwrap();
        let record = settled_delegate(parent, child);
        let mut active = record.clone();
        active.status = DelegationStatus::Running;
        active.phase = DelegationPhase::Starting;
        active.results.clear();
        store
            .write(WriteCmd::BrokerDelivery(Box::new(Write::Start(active))))
            .await
            .unwrap();
        let mut next = record.clone();
        next.generation += 1;
        next.status = DelegationStatus::Queued;
        next.phase = DelegationPhase::Queued;
        assert!(
            inner
                .persist
                .settle(record.clone(), Some(next))
                .await
                .unwrap()
        );
        let reports = store
            .read(move |conn| unread(conn, parent, None, 2))
            .await
            .unwrap();
        let [report] = reports.as_slice() else {
            panic!("expected one report at acknowledgement");
        };
        assert_eq!(
            GenerationId::from(&report.record),
            GenerationId::from(&record)
        );
        assert_eq!(report.record.results, record.results);
        inner.persist.flush().await;
        assert_eq!(
            store
                .read(move |conn| delegations::get(conn, child))
                .await
                .unwrap()
                .unwrap()
                .generation,
            2
        );
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

fn settled_delegate(parent: SessionId, child: SessionId) -> fleet_core::model::Delegation {
    use fleet_core::model::{Delegation, DelegationResult};

    Delegation {
        parent,
        child,
        root: parent,
        depth: 1,
        generation: 1,
        status: DelegationStatus::Completed,
        phase: DelegationPhase::Idle,
        description: "settlement".into(),
        created_at: Timestamp(1),
        updated_at: Timestamp(2),
        project: None,
        tool_item: None,
        reason: None,
        results: vec![DelegationResult {
            generation: 1,
            status: DelegationStatus::Completed,
            item: None,
            excerpt: "finished".into(),
            reason: None,
            finished_at: Timestamp(2),
        }],
        notified: false,
        waiting_on: None,
    }
}

#[tokio::test]
async fn cutover_commits_attached_reports_before_live_and_reopened_dispatch() {
    use fleet_store::broker_delivery::cutover;

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        inner
            .delivery
            .set(cutover::activate_store(store).await.unwrap())
            .unwrap();
        for reopened in [false, true] {
            let parent = rig.root().await;
            let child = rig.root().await;
            if reopened {
                rig.kernel.sessions.park(parent).await.unwrap();
            }
            let report = commit_test_report(inner, parent, child).await;
            rig.report(parent, child);
            inner.interest_changed(&inner.state.lock(), parent);

            let (dispatching, dispatch) = rig.kernel.sessions.dispatch_pause().arm(parent);
            let (turn, accepted) = tokio::join!(rig.send(parent, "continue my work"), async {
                dispatching.await.unwrap();
                let accepted = accepted_test_report(store, report).await;
                dispatch.send(()).unwrap();
                accepted
            });
            let accepted = accepted.expect("dispatch must have an acceptance receipt");
            assert_eq!(accepted.reports, [report]);
            assert_eq!(accepted.target.turn, turn);
            assert_eq!(accepted.target.steer, None);
            assert!(matches!(accepted.input.content.as_slice(), [
                ContentBlock::Text { text: notice }, ContentBlock::Text { text: request },
            ] if notice.contains(&child.to_string()) && request == "continue my work"));
        }
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_commits_notice_only_reports_before_dispatch() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        let parent = rig.root().await;
        let child = rig.root().await;
        let report = commit_test_report(inner, parent, child).await;
        rig.report(parent, child);

        let (dispatching, dispatch) = rig.kernel.sessions.dispatch_pause().arm(parent);
        let (sent, accepted) = tokio::join!(inner.deliver_now(parent), async {
            dispatching.await.unwrap();
            let accepted = accepted_test_report(store, report).await;
            dispatch.send(()).unwrap();
            accepted
        });
        assert_eq!(sent, Some(Delivery::Delivered));
        let accepted = accepted.expect("the notice has a receipt before dispatch");
        assert_eq!(accepted.reports, [report]);
        assert_eq!(accepted.target.steer, None);
        assert!(
            matches!(accepted.input.content.as_slice(), [ContentBlock::Text { text }]
            if text.contains(&child.to_string()))
        );
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_lost_submission_ack_settles_the_exact_unsent_wake() {
    use fleet_core::event::TurnOutcome;
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    use super::state::Job;

    tokio::time::timeout(WAIT, Box::pin(async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let (dispatch, mut attempts) = tokio::sync::mpsc::unbounded_channel();
        *rig.probe.dispatch.lock() = Some(dispatch);
        let (launched, ()) = tokio::join!(
            rig.tool(root, "fleet_delegate", json!({
                "agent": "fake:dispatch_gate=1", "prompt": "!background shell build"
            })),
            async { attempts.recv().await.unwrap().reply.send(Ok(())).unwrap() }
        );
        let child = launched["delegate"].as_str().unwrap().parse().unwrap();
        background_idle(&rig, root, child).await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        let report = commit_test_report(inner, child, rig.root().await).await;
        rig.report(child, report.child);
        let grant = {
            let mut state = inner.state.lock();
            assert!(state.runs[&child].owned_wait.is_some());
            state.push_job(root, Job::Wake { parent: child }, false);
            inner.pump(&mut state, root, 1).pop().unwrap().reservation
        };
        rig.kernel.sessions.lose_next_submission_ack();
        let (settled, finish) = inner.gates.settlement_published.arm(child);
        let wake = Arc::clone(inner).run_wake(child, grant.clone());
        tokio::pin!(wake);
        tokio::select! {
            attempt = attempts.recv() => panic!("a receipt is not permission to dispatch: {attempt:?}"),
            () = &mut wake => {}
        }
        assert_ne!(
            store.read(move |conn| owner_snapshot(conn, child)).await.unwrap().unwrap().phase,
            OwnerPhase::Submitting,
            "a lost acknowledgement must not strand the exact submission",
        );
        settled.await.unwrap();
        assert_eq!(rig.kernel.broker.tree_stats(root).active, 0);
        assert!(grant.live_id_for(child).is_none());
        finish.send(()).unwrap();
        let acceptance = accepted_test_report(store, report).await.unwrap();
        assert_eq!(acceptance.reports, [report]);
        rig.turn_ended(child, acceptance.target.turn).await;
        let (owner, turn, refusals) = store.read(move |conn| {
            Ok((owner_snapshot(conn, child)?.unwrap(),
                fleet_store::turns::get(conn, child, acceptance.target.turn)?.unwrap(),
                conn.query_row("SELECT count(*) FROM broker_delivery_owner_operations
                    WHERE session_id = ?1 AND kind = 'dispatch' AND outcome = 'definitely_refused'",
                    [child.as_uuid()], |row| row.get::<_, u32>(0))?))
        }).await.unwrap();
        assert_eq!(owner.phase, OwnerPhase::Idle);
        assert!(owner.turn.is_none() && !owner.slot_held);
        assert_eq!(refusals, 1);
        assert!(matches!(turn.outcome, Some(TurnOutcome::Failed { .. })));
        assert!(attempts.try_recv().is_err());
        rig.kernel.shutdown().await;
    })).await.unwrap();
}

#[tokio::test]
async fn review5_scheduled_owned_submit_failure_is_unsent() {
    check_scheduled_owned_dispatch_write_failure("submitting", false).await;
}

#[tokio::test]
async fn review5_scheduled_owned_sent_write_failure_is_accepted() {
    check_scheduled_owned_dispatch_write_failure("running", true).await;
}

#[tokio::test]
async fn gate230_owned_input_cancelled_by_shutdown_is_restartable() {
    use crate::scheduled::outcome::{DeliveryEvidence, DeliveryOutcome, classify_scheduled_send};
    use fleet_core::event::Provenance;
    use fleet_protocol::request::SendOptions;

    tokio::time::timeout(
        WAIT,
        Box::pin(async {
            let rig = Rig::new().await;
            enable_cutover(&rig).await;
            let (submissions, mut observed) = tokio::sync::mpsc::unbounded_channel();
            *rig.probe.dispatch.lock() = Some(submissions);
            let root = rig.root_with("fake:dispatch_gate=1").await;
            let sessions = &rig.kernel.sessions;
            let (before_commit, release) = sessions.before_owned_input_commit().arm(root);
            let ctx = RequestCtx::internal();
            let options = SendOptions::default();
            let send = Box::pin(sessions.send_turn_scheduled(
                &ctx,
                root,
                TurnInput::text("not sent"),
                &options,
                Provenance::Human,
                TurnId::new(),
                None,
            ));
            let (verdict, ()) = tokio::join!(send, async {
                before_commit.await.unwrap();
                rig.kernel.deps.shutdown.cancel();
                release.send(()).unwrap();
            });
            assert!(
                observed.try_recv().is_err(),
                "shutdown must not submit to the adapter"
            );
            let error = verdict.unwrap_err();
            assert_eq!(
                classify_scheduled_send(DeliveryEvidence::Error(&error)),
                DeliveryOutcome::Shutdown
            );
            rig.kernel.shutdown().await;
        }),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn gate230_two_adapter_refusals_with_claimed_reports_do_not_count_as_delivered() {
    use crate::scheduled::outcome::{DeliveryEvidence, DeliveryOutcome, classify_scheduled_send};
    use fleet_core::event::Provenance;
    use fleet_protocol::request::SendOptions;

    tokio::time::timeout(
        WAIT,
        Box::pin(async {
            let rig = Rig::new().await;
            enable_cutover(&rig).await;
            let (submissions, mut observed) = tokio::sync::mpsc::unbounded_channel();
            *rig.probe.dispatch.lock() = Some(submissions);
            let parent = rig.root_with("fake:dispatch_gate=1").await;
            let child = rig.root().await;
            let inner = rig.inner();
            let report = commit_test_report(inner, parent, child).await;
            rig.report(parent, child);
            inner.interest_changed(&inner.state.lock(), parent);
            let turn = TurnId::new();
            let ctx = RequestCtx::internal();
            let options = SendOptions::default();
            let send = Box::pin(rig.kernel.sessions.send_turn_scheduled(
                &ctx,
                parent,
                TurnInput::text("not sent"),
                &options,
                Provenance::Human,
                turn,
                None,
            ));
            tokio::pin!(send);
            for _ in 0..2 {
                let attempt = tokio::select! {
                    verdict = &mut send => panic!("returned before both refusals: {verdict:?}"),
                    attempt = observed.recv() => attempt.unwrap(),
                };
                let accepted = accepted_test_report(&inner.deps.store, report)
                    .await
                    .unwrap();
                assert_eq!(accepted.target.turn, turn);
                assert_eq!(accepted.reports, [report]);
                attempt
                    .reply
                    .send(Err(HarnessError::Closed.not_dispatched()))
                    .unwrap();
            }
            let error = send.await.unwrap_err();
            assert_eq!(
                classify_scheduled_send(DeliveryEvidence::Error(&error)),
                DeliveryOutcome::Rejected
            );
            rig.kernel.shutdown().await;
        }),
    )
    .await
    .unwrap();
}

async fn check_scheduled_owned_dispatch_write_failure(phase: &str, dispatched: bool) {
    use crate::scheduled::outcome::{DeliveryEvidence, DeliveryOutcome, classify_scheduled_send};
    use fleet_core::event::Provenance;
    use fleet_protocol::request::SendOptions;

    tokio::time::timeout(WAIT, Box::pin(async {
            let rig = Rig::new().await;
            enable_cutover(&rig).await;
            let (submissions, mut observed) = tokio::sync::mpsc::unbounded_channel();
            *rig.probe.dispatch.lock() = Some(submissions);
            let root = rig.root_with("fake:dispatch_gate=1").await;
            let db = rusqlite::Connection::open(&rig.kernel.deps.paths.db).unwrap();
            db.busy_timeout(Duration::from_secs(5)).unwrap();
            db.execute_batch(&format!(
                "CREATE TRIGGER reject_dispatch_phase BEFORE UPDATE ON broker_delivery_turn_owners
                 WHEN NEW.phase = '{phase}' AND OLD.phase <> NEW.phase
                 BEGIN SELECT RAISE(ABORT, 'synthetic dispatch write failure'); END;"
            )).unwrap();
            let turn = TurnId::new();
            let ctx = RequestCtx::internal();
            let options = SendOptions::default();
            let send = rig.kernel.sessions.send_turn_scheduled(
                &ctx, root, TurnInput::text("scheduled owned input"), &options,
                Provenance::Human, turn, None,
            );
            tokio::pin!(send);
            let verdict = if dispatched {
                let attempt = tokio::select! {
                    verdict = &mut send => panic!("returned before adapter: {verdict:?}"),
                    attempt = observed.recv() => attempt.unwrap(),
                };
                attempt.reply.send(Ok(())).unwrap();
                send.await
            } else {
                tokio::select! {
                    verdict = &mut send => verdict,
                    attempt = observed.recv() => panic!("unexpected adapter submission: {attempt:?}"),
                }
            };
            db.execute_batch("DROP TRIGGER reject_dispatch_phase").unwrap();
            if dispatched {
                assert_eq!(verdict.unwrap(), turn);
            } else {
                let error = verdict.unwrap_err();
                assert_eq!(classify_scheduled_send(DeliveryEvidence::Error(&error)), DeliveryOutcome::Rejected);
            }
            rig.kernel.shutdown().await;
    })).await.unwrap();
}

#[tokio::test]
async fn review5_removal_after_open_commit_uses_the_same_removal_row() {
    use crate::scheduled::outcome::{DeliveryEvidence, DeliveryOutcome, classify_scheduled_send};
    use fleet_core::event::Provenance;
    use fleet_protocol::request::SendOptions;

    tokio::time::timeout(
        WAIT,
        Box::pin(async {
            let rig = Rig::new().await;
            let root = rig.root().await;
            let sessions = &rig.kernel.sessions;
            sessions.park(root).await.unwrap();
            let (opening, release) = sessions.before_first_turn_dispatch().arm(root);
            let ctx = RequestCtx::internal();
            let options = SendOptions::default();
            let send = sessions.send_turn_scheduled(
                &ctx,
                root,
                TurnInput::text("not sent"),
                &options,
                Provenance::Human,
                TurnId::new(),
                None,
            );
            let (verdict, ()) = tokio::join!(send, async {
                opening.await.unwrap();
                assert_ne!(sessions.cancel_worktree_holds(rig.worktree), 0);
                release.send(()).unwrap();
            });
            let error = verdict.unwrap_err();
            assert_eq!(
                classify_scheduled_send(DeliveryEvidence::Error(&error)),
                DeliveryOutcome::Removed
            );
            rig.kernel.shutdown().await;
        }),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_committed_dispatch_retries_and_ends_on_its_original_turn() {
    use fleet_core::event::TurnOutcome;
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    use super::state::Job;

    tokio::time::timeout(
        WAIT,
        Box::pin(async {
            let rig = Rig::new().await;
            enable_cutover(&rig).await;
            let inner = rig.inner();
            let store = &inner.deps.store;
            let (dispatch, mut attempts) = tokio::sync::mpsc::unbounded_channel();
            *rig.probe.dispatch.lock() = Some(dispatch);
            let root = rig.root().await;

            for (exhaust, charged) in [(false, false), (true, false), (true, true)] {
                let parent = if charged {
                    let (launched, ()) =
                        tokio::join!(
                        rig.tool(root, "fleet_delegate", json!({
                            "agent": "fake:dispatch_gate=1", "prompt": "!background shell build"
                        })),
                        async { attempts.recv().await.unwrap().reply.send(Ok(())).unwrap() }
                    );
                    let parent = launched["delegate"].as_str().unwrap().parse().unwrap();
                    background_idle(&rig, root, parent).await;
                    parent
                } else {
                    rig.root_with("fake:dispatch_gate=1").await
                };
                let child = rig.root().await;
                let report = commit_test_report(inner, parent, child).await;
                rig.report(parent, child);
                let (grant, publication) = if charged {
                    let mut state = inner.state.lock();
                    assert!(state.runs[&parent].owned_wait.is_some());
                    state.push_job(root, Job::Wake { parent }, false);
                    let granted = inner.pump(&mut state, root, 1).pop().unwrap();
                    (
                        Some(granted.reservation),
                        Some(inner.gates.settlement_published.arm(parent)),
                    )
                } else {
                    (None, None)
                };
                let mut send = std::pin::pin!(async {
                    if let Some(grant) = &grant {
                        Arc::clone(inner).run_wake(parent, grant.clone()).await;
                        None
                    } else {
                        inner.deliver_now(parent).await
                    }
                });
                let first = tokio::select! {
                    attempt = attempts.recv() => attempt.unwrap(),
                    result = &mut send => panic!("returned before dispatch: {result:?}"),
                };
                let receipt = accepted_test_report(store, report).await.unwrap();
                assert_eq!(receipt.target.turn, first.turn);
                assert_eq!(receipt.input, first.input);
                let echo = first
                    .input
                    .meta
                    .echo()
                    .expect("the turn has an echo identity");
                let stamp = if charged {
                    None
                } else {
                    let owner = store
                        .read(move |conn| owner_snapshot(conn, parent))
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(owner.phase, OwnerPhase::Submitting);
                    assert_eq!(owner.turn.unwrap().turn, first.turn);
                    assert_eq!(owner.dispatch_attempt, Some(1));
                    owner.turn
                };
                first.reply.send(Err(HarnessError::Busy)).unwrap();
                let retry = tokio::select! {
                    attempt = attempts.recv() => attempt.unwrap(),
                    result = &mut send => panic!("returned before retry: {result:?}"),
                };
                assert_eq!(retry.turn, first.turn);
                assert_eq!(retry.input, first.input);
                if !charged {
                    let owner = store
                        .read(move |conn| owner_snapshot(conn, parent))
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(owner.phase, OwnerPhase::Submitting);
                    assert_eq!(owner.turn, stamp);
                    assert_eq!(owner.dispatch_attempt, Some(2));
                }
                assert_eq!(
                    retry.input.meta.echo(),
                    Some(echo),
                    "a retry of committed input keeps the same echo identity"
                );
                if let Some(grant) = &grant {
                    assert_eq!(rig.kernel.broker.tree_stats(root).active, 1);
                    assert!(grant.live_id_for(parent).is_some());
                }
                retry
                    .reply
                    .send(if exhaust {
                        Err(HarnessError::Busy)
                    } else {
                        Ok(())
                    })
                    .unwrap();
                let sent = tokio::select! {
                    attempt = attempts.recv() => panic!("unexpected extra attempt: {attempt:?}"),
                    result = &mut send => result,
                };
                if let Some((published, finish)) = publication {
                    published.await.unwrap();
                    assert_eq!(rig.kernel.broker.tree_stats(root).active, 0);
                    assert!(grant.as_ref().unwrap().live_id_for(parent).is_none());
                    finish.send(()).unwrap();
                } else {
                    assert_eq!(sent, Some(Delivery::Delivered));
                }
                rig.turn_ended(parent, first.turn).await;
                if !charged {
                    let owner = store
                        .read(move |conn| owner_snapshot(conn, parent))
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(owner.phase, OwnerPhase::Idle);
                    assert!(owner.turn.is_none());
                }
                let record = store
                    .read(move |conn| fleet_store::turns::get(conn, parent, first.turn))
                    .await
                    .unwrap()
                    .unwrap();
                if exhaust {
                    assert!(matches!(
                        record.outcome,
                        Some(TurnOutcome::Failed {
                            retryable: false,
                            ..
                        })
                    ));
                } else {
                    assert!(matches!(record.outcome, Some(TurnOutcome::Completed)));
                }
                assert_eq!(accepted_test_report(store, report).await, Some(receipt));
                assert_eq!(inner.deliver_now(parent).await, None);
            }
            rig.kernel.shutdown().await;
        }),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn watchdog_local_end_keeps_owner_until_exit() {
    use fleet_core::event::{EventKind, TurnOutcome};
    use fleet_protocol::event::{EventBody, SubscriptionFilter};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let sink = rig.probe.sink(root);
        let mut sub = rig
            .kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .unwrap();
        let turn = rig.send(root, "!wait").await;
        restart_event(&mut sub, |body| {
            matches!(body, EventBody::Session { event, .. }
                if event.session == root && matches!(event.kind,
                    EventKind::TurnStarted { turn: id, .. }
                    if id == turn))
        })
        .await;
        let owner = retry_owner(&rig, root).await;
        assert!(owner.has_execution_fence());
        assert_eq!(owner.turn.unwrap().turn, turn);
        sink.send(HarnessEvent::LocalTurnEnd {
            turn,
            outcome: TurnOutcome::Failed {
                message: "run_command timed out".into(),
                retryable: false,
            },
            usage: None,
        })
        .await
        .unwrap();
        restart_event(&mut sub, |body| {
            matches!(body, EventBody::Session { event, .. }
                if event.session == root && matches!(event.kind,
                    EventKind::TurnEnded { turn: id, .. }
                    if id == turn))
        })
        .await;
        rig.actor_idle(root).await;
        assert_eq!(retry_owner(&rig, root).await, owner);
        sink.send(HarnessEvent::Exited { error: None })
            .await
            .unwrap();
        sink.closed().await;
        assert_eq!(rig.state(root).await, SessionState::Parked);
        assert!(!retry_owner(&rig, root).await.has_execution_fence());
        rig.resume(root).await;
        assert_ne!(rig.send(root, "continue").await, turn);
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_confirmed_exit_releases_an_uncharged_turn() {
    assert_uncharged_exit_owner(true).await;
}

#[tokio::test]
async fn cutover_unconfirmed_exit_keeps_an_uncharged_turn_fenced() {
    assert_uncharged_exit_owner(false).await;
}

#[tokio::test]
async fn cutover_only_a_person_can_release_an_uncharged_stale_owner_once() {
    assert_person_releases_stale_owner(false).await;
}

#[tokio::test]
async fn cutover_only_a_person_can_release_a_stale_provider_fence_once() {
    assert_person_releases_stale_owner(true).await;
}

async fn assert_person_releases_stale_owner(provider: bool) {
    use fleet_core::event::{EventKind, Provenance};
    use fleet_protocol::error::ErrorCode;
    use fleet_protocol::request::RequestBody;
    use fleet_protocol::response::ResponseBody;
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let session = rig.root().await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        let snapshot = || store.read(move |conn| owner_snapshot(conn, session));
        let turn = if provider {
            let turn = TurnId::new();
            rig.probe
                .sink(session)
                .emit(EventKind::TurnStarted {
                    turn,
                    provenance: Provenance::Human,
                })
                .await
                .unwrap();
            rig.wait_state(session, &SessionState::Running { turn })
                .await;
            turn
        } else {
            let turn = rig.send(session, "!wait").await;
            rig.finish_start_batch(session, turn).await;
            turn
        };
        let owned = snapshot().await.unwrap().unwrap();
        if provider {
            assert_eq!(owned.provider_fence, Some(turn.as_uuid()));
            assert!(owned.turn.is_none());
        } else {
            assert_eq!(owned.turn.unwrap().turn, turn);
        }
        assert!(!owned.slot_held);
        rig.probe
            .sink(session)
            .send(HarnessEvent::UnconfirmedExit {
                error: Some("no cessation proof".into()),
            })
            .await
            .unwrap();
        wait_for("the unconfirmed actor to unregister", || async {
            (!rig.kernel.sessions.is_live(session)).then_some(())
        })
        .await;
        assert_eq!(snapshot().await.unwrap(), Some(owned));

        let detail = || RequestBody::GetSessionDetail { id: session };
        let stop = || RequestBody::StopSession {
            id: session,
            scope: StopScope::Session,
        };
        let mut ctx = RequestCtx::internal();
        let ResponseBody::SessionDetail(stale) = rig.kernel.handle(&ctx, detail()).await.unwrap()
        else {
            panic!("expected session detail");
        };
        assert!(
            stale.stale_legacy_owner,
            "an uncharged stale turn must be visible"
        );
        rig.kernel.sessions.stop(session).await.unwrap();
        assert_eq!(snapshot().await.unwrap(), Some(owned));

        ctx.caller = crate::ctx::Caller::Session(crate::ctx::SessionCaller {
            session: Some(session),
            harness: None,
            evidence: crate::ctx::Evidence::Credential,
        });
        let refusal = rig.kernel.handle(&ctx, stop()).await.unwrap_err();
        assert_eq!(refusal.code, ErrorCode::Unauthorized);
        assert_eq!(snapshot().await.unwrap(), Some(owned));

        ctx.caller = crate::ctx::Caller::Person;
        ctx.conn = 91;
        for _ in 0..2 {
            assert!(matches!(
                rig.kernel.handle(&ctx, stop()).await.unwrap(),
                ResponseBody::Ok
            ));
        }
        let released = snapshot().await.unwrap().unwrap();
        assert_eq!(released.phase, OwnerPhase::Idle);
        assert!(
            released.turn.is_none() && !released.slot_held && released.provider_fence.is_none()
        );
        let ResponseBody::SessionDetail(detail) = rig.kernel.handle(&ctx, detail()).await.unwrap()
        else {
            panic!("expected session detail");
        };
        assert!(!detail.stale_legacy_owner);
        let audits = store
            .read(move |conn| {
                let mut query = conn.prepare_cached(
                    "SELECT outcome FROM broker_delivery_owner_operations
                     WHERE session_id = ?1 AND kind IN ('end_owner', 'provider_fence')
                       AND json_valid(outcome) AND json_extract(outcome, '$.actor') = 'person'",
                )?;
                Ok(query
                    .query_map([session.as_uuid()], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await
            .unwrap();
        let [audit] = audits.as_slice() else {
            panic!("expected one audited release: {audits:?}");
        };
        let mut expected =
            json!({"actor": "person", "connection": 91, "reason": "stale_owner_released"});
        if provider {
            expected["turn"] = json!(turn);
        }
        assert_eq!(serde_json::from_str::<Value>(audit).unwrap(), expected);
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

async fn assert_uncharged_exit_owner(confirmed: bool) {
    use fleet_core::event::TurnOutcome;
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let session = rig.root().await;
        let turn = rig.send(session, "!wait").await;
        wait_for("the ordinary turn to start", || async {
            (rig.state(session).await == (SessionState::Running { turn })).then_some(())
        })
        .await;
        let store = &rig.inner().deps.store;
        let before = store
            .read(move |conn| owner_snapshot(conn, session))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(before.turn.unwrap().turn, turn);
        assert!(!before.slot_held);
        let error = Some("test harness exited during the turn".into());
        rig.probe
            .sink(session)
            .send(if confirmed {
                HarnessEvent::Exited { error }
            } else {
                HarnessEvent::UnconfirmedExit { error }
            })
            .await
            .unwrap();
        wait_for("the exited actor to unregister", || async {
            (!rig.kernel.sessions.is_live(session)).then_some(())
        })
        .await;
        let (after, ended) = store
            .read(move |conn| {
                Ok((
                    owner_snapshot(conn, session)?.unwrap(),
                    fleet_store::turns::get(conn, session, turn)?.unwrap(),
                ))
            })
            .await
            .unwrap();
        assert!(matches!(ended.outcome, Some(TurnOutcome::Failed { .. })));
        if confirmed {
            assert_eq!(after.phase, OwnerPhase::Idle);
            assert!(after.turn.is_none());
            rig.person_writes(session, "carry on").await;
        } else {
            assert_eq!(after.key, before.key);
            assert_eq!(after.phase, before.phase);
            assert_eq!(after.turn, before.turn);
        }
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

async fn reopen_with_handoff_debt(rig: &Rig, session: SessionId) -> fleet_core::ItemId {
    rig.kernel.sessions.park(session).await.unwrap();
    let mut row = rig.kernel.sessions.get(session).await.unwrap();
    let due = fleet_core::ItemId::new();
    row.handoff = Some(Box::new(fleet_core::handoff::Handoff {
        due: Some(due),
        ..Default::default()
    }));
    row.harness.agent = Some("fake:dispatch_gate=1".into());
    rig.inner()
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(row))
        .await
        .unwrap();
    rig.resume(session).await;
    due
}

#[tokio::test]
async fn cutover_definite_refusals_keep_handoff_context_owed() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let receiver = rig.root().await;
        let child = rig.root().await;
        let (dispatch, mut attempts) = tokio::sync::mpsc::unbounded_channel();
        *rig.probe.dispatch.lock() = Some(dispatch);
        let due = reopen_with_handoff_debt(&rig, receiver).await;
        let inner = rig.inner();
        let report = commit_test_report(inner, receiver, child).await;
        rig.report(receiver, child);
        let delivery = async {
            assert_eq!(inner.deliver_now(receiver).await, Some(Delivery::Delivered));
        };
        let refuse = async {
            let first = attempts.recv().await.unwrap();
            assert!(
                matches!(first.input.content.first(), Some(ContentBlock::Text { text })
                if text.starts_with("Fleet harness handoff."))
            );
            let receipt = accepted_test_report(&inner.deps.store, report)
                .await
                .unwrap();
            assert_eq!(receipt.input, first.input);
            first.reply.send(Err(HarnessError::Busy)).unwrap();
            let retry = attempts.recv().await.unwrap();
            assert_eq!((retry.turn, &retry.input), (first.turn, &first.input));
            retry.reply.send(Err(HarnessError::Busy)).unwrap();
        };
        tokio::join!(delivery, refuse);

        let stored = inner
            .deps
            .store
            .read(move |conn| fleet_store::sessions::get(conn, receiver))
            .await
            .unwrap()
            .unwrap()
            .handoff
            .unwrap();
        assert_eq!((stored.due, stored.due_sent), (Some(due), None));

        let next = async {
            let attempt = attempts.recv().await.unwrap();
            assert!(
                matches!(attempt.input.content.first(), Some(ContentBlock::Text { text })
                    if text.starts_with("Fleet harness handoff.")),
                "the next turn must carry the context that neither attempt sent"
            );
            let durable = inner
                .deps
                .store
                .read(move |conn| fleet_store::sessions::get(conn, receiver))
                .await
                .unwrap()
                .unwrap()
                .handoff
                .unwrap();
            assert_eq!(durable.due, Some(due));
            assert_eq!(durable.due_sent, attempt.input.meta.echo());
            attempt.reply.send(Ok(())).unwrap();
        };
        tokio::join!(rig.send(receiver, "next request"), next);
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_followup_deadline_before_acceptance_leaves_report_unread() {
    assert_followup_acceptance_deadline(DeadlineEdge::BeforeAcceptance).await;
}

#[tokio::test]
async fn cutover_followup_accepted_before_deadline_dispatches_after_expiry() {
    assert_followup_acceptance_deadline(DeadlineEdge::AfterAcceptance).await;
}

#[tokio::test]
async fn cutover_followup_committed_refusal_can_retry_after_expiry() {
    assert_followup_acceptance_deadline(DeadlineEdge::AfterDefiniteRefusal).await;
}

enum DeadlineEdge {
    BeforeAcceptance,
    AfterAcceptance,
    AfterDefiniteRefusal,
}

async fn assert_followup_acceptance_deadline(edge: DeadlineEdge) {
    use fleet_store::WriteCmd;
    use fleet_store::broker_delivery::{
        OwnerPhase, ProviderFence, ProviderFenceUpdate, Write, owner_snapshot,
    };

    const PROMPT: &str = "follow up before the retry deadline";

    tokio::time::timeout(WAIT, Box::pin(async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        enable_cutover(&rig).await;
        let child = rig.long_delegate(parent).await;
        rig.finish(parent, child).await;
        rig.actor_idle(child).await;
        let (dispatch, mut attempts) = tokio::sync::mpsc::unbounded_channel();
        *rig.probe.dispatch.lock() = Some(dispatch);
        let due = reopen_with_handoff_debt(&rig, child).await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        let report = commit_test_report(inner, child, rig.root().await).await;
        rig.report(child, report.child);
        inner.interest_changed(&inner.state.lock(), child);
        let (writing, release_write) = inner.gates.report_acceptance_writing.arm(child);
        let (refused, release_refusal) = inner.gates.report_acceptance_refused.arm(child);
        let (conflict, release_conflict) = inner.gates.resume_conflict_read.arm(child);
        rig.tool(
            parent,
            "fleet_delegate_message",
            json!({"delegate": child, "message": PROMPT}),
        )
        .await;
        tokio::select! {
            _ = attempts.recv() => panic!("dispatched before acceptance reached the writer"),
            reached = writing => reached.unwrap(),
        }
        let owner = store.read(move |conn| owner_snapshot(conn, child))
            .await.unwrap().unwrap();
        assert_eq!(owner.phase, OwnerPhase::Reserved);
        let provider = TurnId::new();
        let fence = |update| WriteCmd::BrokerDelivery(Box::new(Write::ProviderFence(Box::new(
            ProviderFence {
                operation: uuid::Uuid::now_v7(),
                session: child,
                owner: owner.key,
                turn: provider,
                update,
            },
        ))));
        store.write(fence(ProviderFenceUpdate::Start(None))).await.unwrap();
        release_write.send(()).unwrap();
        tokio::select! {
            _ = attempts.recv() => panic!("a writer-refused input reached the adapter"),
            reason = refused => assert_eq!(reason.unwrap(), "receiver_busy"),
        }
        assert!(accepted_test_report(store, report).await.is_none());
        store.write(fence(ProviderFenceUpdate::End)).await.unwrap();
        release_refusal.send(()).unwrap();
        conflict.await.unwrap();
        let (echo, release_echo) = rig.kernel.sessions.handoff_echo_write().arm(child);
        release_conflict.send(()).unwrap();
        echo.await.unwrap();
        let (mut finished, release_finished) = inner.gates.resume_finished.arm(child);
        let accept_before_expiry = !matches!(edge, DeadlineEdge::BeforeAcceptance);
        let release = if accept_before_expiry {
            let (dispatching, release_dispatch) = rig.kernel.sessions.dispatch_pause().arm(child);
            release_echo.send(()).unwrap();
            dispatching.await.unwrap();
            assert!(
                accepted_test_report(&inner.deps.store, report)
                    .await
                    .is_some()
            );
            release_dispatch
        } else {
            release_echo
        };
        tokio::time::sleep(Duration::from_secs(6)).await;
        release.send(()).unwrap();
        if accept_before_expiry {
            let mut attempt = tokio::select! {
                attempt = attempts.recv() => attempt.unwrap(),
                _ = &mut finished => panic!("the deadline vetoed a committed turn"),
            };
            let receipt = accepted_test_report(&inner.deps.store, report)
                .await
                .unwrap();
            assert!(attempt.input.content.len() >= 2, "handoff and prompt");
            assert_eq!(
                (receipt.target.turn, receipt.reports),
                (attempt.turn, vec![report])
            );
            assert_eq!(receipt.input, attempt.input);
            if matches!(edge, DeadlineEdge::AfterDefiniteRefusal) {
                let DispatchAttempt {
                    turn, input, reply, ..
                } = attempt;
                reply.send(Err(HarnessError::Busy)).unwrap();
                attempt = tokio::select! {
                    attempt = attempts.recv() => attempt.unwrap(),
                    _ = &mut finished => panic!("the deadline vetoed a committed adapter retry"),
                };
                assert_eq!((attempt.turn, &attempt.input), (turn, &input));
            }
            attempt.reply.send(Ok(())).unwrap();
            tokio::select! {
                _ = attempts.recv() => panic!("dispatched the committed turn twice"),
                result = finished => result.unwrap(),
            }
            release_finished.send(()).unwrap();
            rig.turn_ended(child, attempt.turn).await;
            let rec = wait_for("the committed turn's terminal result", || async {
                let rec = record(&rig, parent, child).await;
                (rec.generation == 2 && rec.status.is_terminal()).then_some(rec)
            })
            .await;
            assert_eq!(rec.status, DelegationStatus::Completed);
            assert_eq!(
                rig.user_texts(child)
                    .await
                    .iter()
                    .filter(|text| text.contains(PROMPT))
                    .count(),
                1
            );
            rig.kernel.shutdown().await;
            return;
        }
        tokio::select! {
            _ = attempts.recv() => panic!("dispatched after the deadline"),
            result = finished => result.unwrap(),
        }
        release_finished.send(()).unwrap();
        wait_for("the retry deadline settlement", || async {
            let rec = record(&rig, parent, child).await;
            (rec.generation == 2 && rec.status.is_terminal()).then_some(rec)
        })
        .await;
        let rec = record(&rig, parent, child).await;
        assert_eq!(rec.status, DelegationStatus::Failed);
        assert_eq!(
            rec.results.last().unwrap().reason.as_deref(),
            Some("reopen_timeout")
        );
        assert_eq!(rig.kernel.broker.tree_stats(parent).active, 0);
        let handoff = rig
            .kernel
            .sessions
            .get(child)
            .await
            .unwrap()
            .handoff
            .unwrap();
        assert_eq!((handoff.due, handoff.due_sent), (Some(due), None));
        assert!(
            accepted_test_report(&inner.deps.store, report)
                .await
                .is_none()
        );
        assert!(
            !rig.user_texts(child)
                .await
                .iter()
                .any(|text| text.contains(PROMPT))
        );
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_writer_replacement_refuses_the_old_acceptance() {
    assert_writer_acceptance_order(false).await;
}

#[tokio::test]
async fn cutover_writer_acceptance_makes_the_replacement_wait_for_the_exact_end() {
    assert_writer_acceptance_order(true).await;
}

#[tokio::test]
async fn mail_cancelled_caller_keeps_queued_mail() {
    let (rig, mut attempts) = Box::pin(retry_rig(1)).await;
    let parent = Box::pin(rig.root_with("fake:dispatch_gate=1")).await;
    let inner = rig.inner();
    let report = commit_test_report(inner, parent, Box::pin(rig.root()).await).await;
    rig.report(parent, report.child);
    queue_peer_mail(&rig, parent, "queued mail");
    let (writing, release) = inner.gates.report_acceptance_writing.arm(parent);
    let ctx = RequestCtx::internal();
    let input = TurnInput::text("cancel this input");
    let send = Box::pin(rig.kernel.sessions.send_turn(&ctx, parent, input));
    let (result, ()) = tokio::join!(tokio::time::timeout(WAIT, send), async {
        mail_step("the writer starts", writing).await.unwrap();
        assert!(!inner.state.lock().mail_input_committed(parent));
        ctx.cancel.cancel();
        release.send(()).unwrap();
    });
    assert!(attempts.try_recv().is_err());
    assert!(result.unwrap().unwrap_err().not_sent);
    let store = &inner.deps.store;
    assert!(accepted_test_report(store, report).await.is_none());
    assert_eq!(mail_queue(&rig, parent), ["queued mail"]);
    let carrier = prepare_mail_carrier(&rig, parent);
    assert!(carrier.claim.unwrap().mail_claim().is_some());
    Box::pin(rig.kernel.shutdown()).await;
}

#[tokio::test]
async fn mail_writer_commits_while_broker_state_is_locked() {
    let committed = mail_commit_under_lock().await;
    assert!(committed, "mail writer waited for broker state");
}

async fn mail_commit_under_lock() -> bool {
    use fleet_store::broker_delivery::{acceptance_receipt, generation};

    const MAIL: &str = "queued peer mail";

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let parent = rig.root().await;
        let inner = Arc::clone(rig.inner());
        let report = commit_test_report(&inner, parent, rig.root().await).await;
        rig.report(parent, report.child);
        queue_peer_mail(&rig, parent, MAIL);
        let (writing, accept) = inner.gates.report_acceptance_writing.arm(parent);
        let (accepted, resume) = inner.gates.report_acceptance_committed.arm(parent);
        let path = rig.kernel.deps.paths.db.clone();
        let state = &rig.inner().state;
        let check = async move {
            writing.await.unwrap();
            let committed = tokio::task::spawn_blocking(move || {
                let conn = fleet_store::Store::open_read_only(path).unwrap().unwrap();
                conn.busy_timeout(Duration::ZERO).unwrap();
                let _state = inner.state.try_lock_for(Duration::from_secs(2)).unwrap();
                accept.send(()).unwrap();
                let start = Instant::now();
                while start.elapsed() < Duration::from_secs(2) {
                    let row = generation(&conn, report).unwrap().unwrap();
                    if let Some(operation) = row.accepted_by {
                        let receipt = acceptance_receipt(&conn, operation).unwrap().unwrap();
                        return receipt.input.content.iter().any(|block| {
                            matches!(block, ContentBlock::Text { text } if text.contains(MAIL))
                        });
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                false
            })
            .await
            .unwrap();
            accepted.await.unwrap();
            assert!(state.lock().mail_input_committed(parent));
            resume.send(()).unwrap();
            committed
        };
        let (_, committed) = tokio::join!(Box::pin(rig.send(parent, "read the report")), check);
        rig.kernel.shutdown().await;
        committed
    })
    .await
    .unwrap()
}

async fn assert_writer_acceptance_order(acceptance_first: bool) {
    use fleet_store::broker_delivery::{OwnerPhase, Write, owner_snapshot};
    use fleet_store::{StoreError, WriteCmd};

    use super::state::{GrantedJob, Job, ResumeJob};

    const OLD: &str = "old follow-up";
    const NEW: &str = "replacement follow-up";

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let (parent, child, mut attempts) = live_followup_fixture(&rig).await;
        let inner = rig.inner();
        let report = commit_test_report(inner, child, rig.root().await).await;
        rig.report(child, report.child);
        inner.interest_changed(&inner.state.lock(), child);
        let (acceptance, release_acceptance) = if acceptance_first {
            inner.gates.report_acceptance_committed.arm(child)
        } else {
            inner.gates.report_acceptance_writing.arm(child)
        };
        rig.tool(
            parent,
            "fleet_delegate_message",
            json!({"delegate": child, "message": OLD}),
        )
        .await;
        acceptance.await.unwrap();
        let store = &inner.deps.store;
        let owner = store
            .read(move |conn| owner_snapshot(conn, child))
            .await
            .unwrap()
            .unwrap();
        let receipt = accepted_test_report(store, report).await;
        let replacement = {
            let state = inner.state.lock();
            let issuer = inner.reservation_issuer.read();
            issuer.as_ref().unwrap().grant(&state.runs[&child].rec)
        };
        let proof = replacement.proof();
        let verdict = store
            .write(WriteCmd::BrokerDelivery(Box::new(
                Write::ReplaceUnusedReservation {
                    operation: uuid::Uuid::now_v7(),
                    child,
                    expected: owner.key,
                    replacement: replacement.id(),
                    proof: proof.clone(),
                },
            )))
            .await;
        let replacement_generation = if acceptance_first {
            assert_eq!(owner.phase, OwnerPhase::InputCommitted);
            assert!(
                matches!(verdict, Err(StoreError::Refused(reason)) if reason == "receiver_busy")
            );
            let receipt = receipt.expect("the old input committed first");
            rig.tool(
                parent,
                "fleet_delegate_message",
                json!({"delegate": child, "message": NEW}),
            )
            .await;
            assert!(attempts.try_recv().is_err());
            let (ended, apply_end) = inner.gates.turn.arm(child);
            release_acceptance.send(()).unwrap();
            let original = attempts.recv().await.unwrap();
            assert_eq!(original.turn, receipt.target.turn);
            assert_eq!(original.input, receipt.input);
            original.reply.send(Ok(())).unwrap();
            ended.await.unwrap();
            assert!(
                attempts.try_recv().is_err(),
                "the replacement still waits for the exact end"
            );
            apply_end.send(()).unwrap();
            3
        } else {
            assert_eq!(owner.phase, OwnerPhase::Reserved);
            assert!(receipt.is_none());
            verdict.unwrap();
            inner.state.lock().runs.get_mut(&child).unwrap().reservation = Some(replacement);
            let (refused, release_refusal) = inner.gates.report_acceptance_refused.arm(child);
            let (mut finished, release_finished) = inner.gates.resume_finished.arm(child);
            release_acceptance.send(()).unwrap();
            tokio::select! {
                _ = attempts.recv() => panic!("the old input crossed the transport"),
                reason = refused => assert_eq!(reason.unwrap(), "reservation_stale"),
                _ = &mut finished => panic!("the stale attempt ended without a named writer refusal"),
            }
            release_refusal.send(()).unwrap();
            finished.await.unwrap();
            release_finished.send(()).unwrap();
            assert!(accepted_test_report(store, report).await.is_none());
            inner.launch(vec![GrantedJob {
                job: Job::Resume(Box::new(ResumeJob {
                    retry: None,
                    restart: None,
                    child,
                    from: parent,
                    text: NEW.into(),
                    authority: None,
                })),
                reservation: proof,
            }]);
            2
        };
        let started = attempts.recv().await.unwrap();
        assert!(
            started
                .input
                .content
                .iter()
                .any(|block| matches!(block, ContentBlock::Text { text } if text.contains(NEW)))
        );
        if !acceptance_first {
            assert_eq!(
                accepted_test_report(store, report)
                    .await
                    .unwrap()
                    .target
                    .turn,
                started.turn
            );
        }
        started.reply.send(Ok(())).unwrap();
        rig.turn_ended(child, started.turn).await;
        let rec = wait_for("the replacement's terminal result", || async {
            let rec = record(&rig, parent, child).await;
            (rec.generation == replacement_generation && rec.status.is_terminal()).then_some(rec)
        })
        .await;
        assert_eq!(rec.status, DelegationStatus::Completed);
        let texts = rig.user_texts(child).await;
        assert_eq!(
            texts.iter().filter(|text| text.contains(OLD)).count(),
            usize::from(acceptance_first)
        );
        assert_eq!(texts.iter().filter(|text| text.contains(NEW)).count(), 1);
        assert!(attempts.try_recv().is_err());
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_cancelled_acceptance_restores_and_arms_one_wake() {
    tokio::time::timeout(
        WAIT,
        Box::pin(async {
            let rig = Rig::new().await;
            enable_cutover(&rig).await;
            let inner = rig.inner();
            let store = &inner.deps.store;
            let parent = rig.root().await;
            let child = rig.root().await;
            rig.set_notice_quiet(0).await;
            let report = commit_test_report(inner, parent, child).await;
            rig.report(parent, child);
            inner.interest_changed(&inner.state.lock(), parent);
            let ctx = RequestCtx::internal();

            let (checking, check) = rig.kernel.sessions.turn_checks_pause().arm(parent);
            let (waking, wake) = inner.gates.timer_claim.arm(parent);
            let (failed, ()) = tokio::join!(
                rig.kernel
                    .sessions
                    .send_turn(&ctx, parent, TurnInput::text("cancel this input")),
                async {
                    checking.await.unwrap();
                    inner.try_deliver(parent).await;
                    ctx.cancel.cancel();
                    check.send(()).unwrap();
                }
            );
            assert!(failed.unwrap_err().not_sent);
            assert!(accepted_test_report(store, report).await.is_none());
            {
                let state = inner.state.lock();
                let batch = &state.notices[&parent];
                assert!(!batch.delivering);
                assert!(
                    batch.timer.is_some(),
                    "the restored batch has a successor wake"
                );
            }

            waking.await.unwrap();
            let (dispatching, dispatch) = rig.kernel.sessions.dispatch_pause().arm(parent);
            wake.send(()).unwrap();
            dispatching.await.unwrap();
            let accepted = accepted_test_report(store, report).await.unwrap();
            assert_eq!(accepted.reports, [report]);
            assert!(
                matches!(accepted.input.content.as_slice(), [ContentBlock::Text { text }]
            if text.contains(&child.to_string()) && !text.contains("cancel this input"))
            );
            dispatch.send(()).unwrap();
            rig.kernel.shutdown().await;
        }),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_first_person_send_to_a_parked_waiter_reopens_and_dispatches_once() {
    use fleet_protocol::{
        RequestBody, ResponseBody,
        request::{SendOptions, SendTurnIfBusy},
    };

    Box::pin(tokio::time::timeout(WAIT, async {
        for key in [None, Some("parked-waiter")] {
            let rig = Rig::new().await;
            enable_cutover(&rig).await;
            let root = rig.root().await;
            let receiver = rig.idle_waiting_delegate(root).await;
            rig.kernel.sessions.park(receiver).await.unwrap();
            rig.wait_state(receiver, &SessionState::Parked).await;
            assert!(!rig.kernel.sessions.is_live(receiver));
            let mut ctx = RequestCtx::internal();
            ctx.meta.idempotency_key = key.map(Into::into);
            let reply = rig
                .kernel
                .handle(
                    &ctx,
                    RequestBody::SendTurn {
                        session: receiver,
                        input: TurnInput::text("first input after parking"),
                        options: SendOptions::default(),
                        if_busy: SendTurnIfBusy::Queue,
                        source_label: None,
                    },
                )
                .await
                .unwrap();
            let ResponseBody::TurnStarted { turn } = reply else {
                panic!("a waiting delegate with a free slot must start: {reply:?}");
            };
            rig.turn_ended(receiver, turn).await;
            assert_eq!(
                rig.user_texts(receiver)
                    .await
                    .iter()
                    .filter(|text| *text == "first input after parking")
                    .count(),
                1
            );
            rig.kernel.shutdown().await;
        }
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn person_send_releases_a_refused_start() {
    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let refused = rig.probe.refused_start.get_or_init(Arc::default);
        let receiver = rig.idle_waiting_delegate(rig.root().await).await;
        let (accepted, proceed) = rig.kernel.sessions.dispatch_pause().arm(receiver);
        let send = retry_person_send_input(&rig, receiver, "!fail thread busy");
        accepted.await.unwrap();
        let turn = retry_owner(&rig, receiver).await.turn.unwrap().turn;
        *refused.lock() = Some(turn);
        proceed.send(()).unwrap();
        assert!(matches!(send.await.unwrap().unwrap(), ResponseBody::TurnStarted { turn: id } if id == turn));
        rig.turn_ended(receiver, turn).await;
        let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
        let record = fleet_store::turns::get(&db, receiver, turn).unwrap().unwrap();
        assert!(matches!(record.outcome, Some(fleet_core::event::TurnOutcome::Failed { message, retryable: false }) if message.contains("thread busy")));
        assert!(!db.prepare("SELECT 1 FROM broker_delivery_owner_operations WHERE person_turn = ?1").unwrap().exists([turn.as_uuid()]).unwrap());
        wait_for("refused key released", || async {
            rig.inner().state.lock().person_receipts.is_empty().then_some(())
        }).await;
        rig.kernel.shutdown().await;
    })).await.unwrap();
}

#[tokio::test]
async fn keyed_steer_replays_only_an_accepted_item() {
    use fleet_protocol::SessionStateKind::{AwaitingApproval, Running};
    use fleet_protocol::request::{RequestMeta, SendOptions};
    Box::pin(tokio::time::timeout(WAIT, async {
        for ended_before_handoff in [true, false] {
            let mut rig = Rig::new().await;
            enable_cutover(&rig).await;
            let session = rig.root_with(if ended_before_handoff { "fake:steer=1" } else { "fake:steer=1,retry_failures=1" }).await;
            let turn = rig.send_into_wait(session, "!wait").await;
            let ctx = RequestCtx { replayed_turn_replies: true, caller: crate::ctx::Caller::Person,
                meta: RequestMeta::idempotent("guidance"), ..RequestCtx::internal() };
            let input = TurnInput::text("guide");
            let body = RequestBody::Steer { session, input: input.clone(), source_label: None };
            let (bound, release) = crate::sessions::BEFORE_KEYED_STEER.arm(session);
            let first = rig.kernel.handle(&ctx, body.clone());
            let handoff = async {
                let handle = bound.await.unwrap().unwrap();
                if ended_before_handoff {
                    handle.interrupt().await.unwrap();
                    wait_for("adapter turn ended", || async { handle.parkable().then_some(()) }).await;
                }
                release.send(()).unwrap();
            };
            let error = tokio::join!(first, handoff).0.unwrap_err();
            assert_eq!(error.not_sent, !ended_before_handoff);
            if !ended_before_handoff { rig.kernel.handle(&ctx, body.clone()).await.unwrap(); }
            rig.turn_ended(session, turn).await;
            rig.actor_idle(session).await;
            let options = SendOptions { steer: true, if_state: Some(vec![Running, AwaitingApproval]) };
            let repeat = RequestBody::SendTurn { session, input, options, source_label: None, if_busy: fleet_protocol::request::SendTurnIfBusy::default() };
            for restart in [false, true] {
                if restart { rig.restart().await; }
                let changed = RequestBody::Steer { session, input: TurnInput::text("other"), source_label: None };
                let error = rig.kernel.handle(&ctx, changed).await.unwrap_err();
                assert!(error.message.contains("operation_mismatch"));
                for request in [body.clone(), repeat.clone()] {
                    let answer = rig.kernel.handle(&ctx, request).await;
                    if ended_before_handoff {
                        assert!(answer.unwrap_err().message.contains("Look at the chat first"));
                    } else {
                        assert!(matches!(answer, Ok(ResponseBody::TurnReplayed { turn: id, added: true, .. }) if id == turn));
                    }
                }
            }
            rig.kernel.shutdown().await;
        }
    })).await.unwrap();
}

#[tokio::test]
async fn keyed_send_returns_the_winner_of_either_route() {
    Box::pin(mail_step("broker wins", race_person_send(true))).await;
    Box::pin(mail_step("ordinary wins", race_person_send(false))).await;
}

async fn race_person_send(broker_first: bool) {
    use fleet_protocol::response::TurnReplay;

    let rig = Rig::with(Limits {
        max_tree_concurrency: 1,
        ..quiet()
    })
    .await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = rig.delegate(root, "fake:chunks=1", "!wait").await;
    let (paused, release) = if broker_first {
        rig.inner().gates.person_key_read.arm(child)
    } else {
        crate::sessions::BEFORE_ORDINARY_SEND.arm(child)
    };
    let input = || TurnInput::text("!background clear\nkeyed input");
    let send = || person_send_input(&rig, child, input(), true);
    let winner = send();
    paused.await.unwrap();
    rig.finish(root, child).await;
    rig.actor_idle(child).await;
    let followup = async || {
        let args = json!({"delegate": child, "message": "!background shell build"});
        rig.tool(root, "fleet_delegate_message", args).await;
        background_idle(&rig, root, child).await;
        rig.actor_idle(child).await;
    };
    if broker_first {
        followup().await;
    }
    let (blocked, retry) = rig.inner().gates.person_key_busy.arm(child);
    let mut loser = send();
    tokio::select! {
        result = &mut loser => panic!("second owner: {result:?}"),
        gate = blocked => gate.unwrap(),
    }
    release.send(()).unwrap();
    let ResponseBody::TurnStarted { turn } = winner.await.unwrap().unwrap() else {
        panic!("the winning send must start a turn")
    };
    rig.turn_ended(child, turn).await;
    rig.actor_idle(child).await;
    if broker_first {
        settled_record(&rig, root, child).await;
    } else {
        followup().await;
        rig.long_delegate(root).await;
    }
    let inputs = delivery_input_count(rig.inner(), child).await;
    retry.send(()).unwrap();
    let answer = loser.await;
    let receipts = rig.inner().state.lock().person_receipts.len();
    assert_eq!(receipts, usize::from(broker_first));
    for request in [answer, send().await] {
        let state = TurnReplay::Ended {
            outcome: fleet_core::event::TurnOutcome::Completed,
        };
        let reply = request.unwrap().unwrap();
        let expected = ResponseBody::TurnReplayed {
            turn,
            state,
            added: false,
        };
        assert_eq!(reply, expected);
    }
    assert_eq!(delivery_input_count(rig.inner(), child).await, inputs);
    let transcript = rig.user_texts(child).await.concat();
    assert_eq!(transcript.matches("keyed input").count(), 1);
    assert!(!retry_owner(&rig, child).await.slot_held);
    let running = rig.kernel.broker.tree_stats(root).running;
    assert_eq!(running, u32::from(!broker_first));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn person_send_replays_after_a_missing_reply() {
    Box::pin(tokio::time::timeout(WAIT, async {
        let mut rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let receiver = rig.idle_waiting_delegate(root).await;
        let (accepted, proceed) = rig.kernel.sessions.dispatch_pause().arm(receiver);
        let send = retry_person_send(&rig, receiver);
        accepted.await.unwrap();
        let turn = retry_owner(&rig, receiver).await.turn.unwrap().turn;
        send.abort();
        assert!(send.await.unwrap_err().is_cancelled());
        proceed.send(()).unwrap();
        rig.finish_start_batch(receiver, turn).await;
        rig.end_person_send_wait(receiver).await;
        rig.kernel.sessions.stop(receiver).await.unwrap();
        wait_for("the receiver can take ordinary sends", || async {
            rig.delegation_settled(root, receiver).await.then_some(())
        })
        .await;
        rig.restart().await;
        rig.resume(receiver).await;
        rig.actor_idle(receiver).await;
        assert!(!rig.inner().state.lock().runs.contains_key(&receiver));
        let inputs = delivery_input_count(rig.inner(), receiver).await;
        let first = retry_person_send(&rig, receiver);
        let second = retry_person_send(&rig, receiver);
        let (first, second) = tokio::join!(first, second);
        assert_eq!(delivery_input_count(rig.inner(), receiver).await, inputs);
        for retry in [first, second] {
            let result = retry.unwrap().unwrap();
            assert!(matches!(result, ResponseBody::TurnStarted { turn: id } if id == turn));
        }
        let error = retry_person_send_input(&rig, receiver, "different")
            .await
            .unwrap()
            .unwrap_err();
        assert!(error.message.contains("operation_mismatch"));
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn person_send_expires_seven_days_after_end() {
    use crate::scheduled::Clock;
    use fleet_protocol::response::TurnReplay;

    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let receiver = rig.idle_waiting_delegate(root).await;
        let sessions = &rig.kernel.sessions;
        sessions.park(receiver).await.unwrap();
        let (starting, start) = sessions.local_end_batch_gate().arm(receiver);
        let ResponseBody::TurnStarted { turn } = retry_person_send(&rig, receiver)
            .await
            .unwrap()
            .unwrap()
        else {
            panic!("expected a turn");
        };
        let check = async |state| {
            let reply = person_send_input(&rig, receiver, TurnInput::text("!wait"), true).await.unwrap().unwrap();
            assert_eq!(reply, ResponseBody::TurnReplayed { turn, state, added: false });
        };
        starting.await.unwrap();
        check(TurnReplay::Running).await;
        start.send(()).unwrap();
        rig.finish_start_batch(receiver, turn).await;
        check(TurnReplay::Running).await;
        let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
        let ended = || {
            db.query_row(
                "SELECT person_ended_at FROM broker_delivery_owner_operations WHERE person_turn = ?1",
                [turn.as_uuid()],
                |row| row.get::<_, Option<i64>>(0),
            )
            .unwrap()
        };
        assert_eq!(ended(), None);
        let running = sessions.get(receiver).await.unwrap();
        let (published, resume) = sessions.turn_idle_pause().arm(receiver);
        tokio::join!(rig.end_person_send_wait(receiver), async {
            published.await.unwrap();
            sessions.show_replay_row(receiver, Some(Box::new(running)));
            check(TurnReplay::Ended { outcome: fleet_core::event::TurnOutcome::Completed }).await;
            sessions.show_replay_row(receiver, None);
            resume.send(()).unwrap();
        });
        let end = ended().unwrap();
        let session = receiver;
        let hit = crate::sessions::UsageLimitHit {
            session,
            turn: TurnId::new(),
            stop_at: Timestamp::now(),
            resets_at: Some(Timestamp::now().0 / 1000 + 3600),
            limit_kind: fleet_core::model::UsageLimitKind::Account,
            endpoint: None,
            short_retry_after: false,
        };
        rig.kernel.scheduled.mark_usage_limit(hit);
        rig.kernel.scheduled.usage_limited(hit);
        let snapshot = || {
            (
                fleet_store::sessions::get(&db, session).unwrap().unwrap(),
                fleet_store::scheduled::open(&db).unwrap(),
                fleet_store::broker_delivery::owner_snapshot(&db, session)
                    .unwrap()
                    .unwrap(),
            )
        };
        wait_for("scheduled resume", || async {
            (!snapshot().1.is_empty()).then_some(())
        })
        .await;
        let before = snapshot();
        for _ in 0..2 {
            let reply = retry_person_send(&rig, session).await.unwrap().unwrap();
            assert!(matches!(reply, ResponseBody::TurnStarted { turn: id } if id == turn));
            check(TurnReplay::Ended { outcome: fleet_core::event::TurnOutcome::Completed }).await;
            assert_eq!(snapshot(), before);
            rig.inner().state.lock().person_receipts.clear();
        }
        db.execute("UPDATE turns SET native_end = '\"Local\"' WHERE turn_id = ?1", [turn.as_uuid()]).unwrap();
        check(TurnReplay::EndUnknown).await;
        let clock = ManualClock::new(Timestamp(0));
        for advance in [167, 1] {
            clock.advance(Duration::from_hours(advance));
            db.execute(
                "UPDATE broker_delivery_owner_operations SET person_ended_at = ?1 WHERE person_turn = ?2",
                rusqlite::params![end - clock.now().0, turn.as_uuid()],
            )
            .unwrap();
            rig.inner().state.lock().person_receipts.clear();
            let result = retry_person_send(&rig, receiver).await.unwrap().unwrap();
            let ResponseBody::TurnStarted { turn: replay } = result else {
                panic!("expected a turn");
            };
            assert_eq!(replay == turn, advance == 167);
        }
        assert_eq!(db.query_row(
            "SELECT count(*) FROM broker_delivery_owner_operations WHERE person_key IS NOT NULL",
            [], |row| row.get::<_, u32>(0),
        ).unwrap(), 1);
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn keyed_send_preserves_the_first_refusal() {
    let (rig, mut attempts) = Box::pin(retry_rig(1)).await;
    let root = Box::pin(rig.root_with("fake:dispatch_gate=1")).await;
    let send = retry_person_send(&rig, root);
    let refusal = HarnessError::Unsupported("model unavailable").not_dispatched();
    let attempt = retry_dispatch(&mut attempts).await;
    attempt.reply.send(Err(refusal)).unwrap();
    let error = send.await.unwrap().unwrap_err();
    assert_eq!(error.code, fleet_protocol::ErrorCode::Unsupported);
    assert!(error.not_sent && error.message.contains("model unavailable"));
    assert!(!error.message.contains("new key"));
    let retry = retry_person_send(&rig, root).await.unwrap().unwrap_err();
    assert!(retry.message.contains("Look at the chat first") && !retry.not_sent);
    let unused = fleet_store::broker_delivery::SendBinding {
        key: [9; 32],
        request: [0; 32],
    };
    let busy = crate::error::ServiceError::conflict("receiver_busy").not_sent();
    let stored = rig.kernel.broker.stored_send(root, unused, Some(&busy));
    assert_eq!(stored.await.unwrap_err(), busy);
    assert!(attempts.try_recv().is_err());
    Box::pin(rig.kernel.shutdown()).await;
}

#[tokio::test]
async fn ordinary_send_retries_across_instance_restart() {
    use fleet_protocol::response::TurnReplay;

    Box::pin(tokio::time::timeout(WAIT, async {
        let (mut rig, mut attempts) = retry_rig(1).await;
        let root = rig.root_with("fake:steer=1,dispatch_gate=1").await;
        let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
        let snapshot = || {
            let copy = TempDir::new().unwrap();
            let paths = Paths::new(copy.path());
            db.execute("VACUUM INTO ?1", [paths.db.to_str().unwrap()]).unwrap();
            copy
        };
        let (pending, commit) = rig.kernel.sessions.before_owned_input_commit().arm(root);
        let (accepted, dispatch) = rig.kernel.sessions.dispatch_pause().arm(root);
        let send = retry_person_send(&rig, root);
        pending.await.unwrap();
        let before = snapshot();
        commit.send(()).unwrap();
        accepted.await.unwrap();
        let committed = snapshot();
        dispatch.send(()).unwrap();
        let attempt = retry_dispatch(&mut attempts).await;
        let original = attempt.turn;
        let submitting = snapshot();
        let refused = snapshot();
        let missing = rusqlite::Connection::open(Paths::new(refused.path()).db).unwrap();
        assert_eq!(missing.execute(
            "UPDATE broker_delivery_turn_owners SET phase = 'input_committed' WHERE phase = 'submitting'",
            [],
        ).unwrap(), 1);
        drop(missing);
        send.abort();
        assert!(send.await.unwrap_err().is_cancelled());
        attempt.reply.send(Ok(())).unwrap();
        rig.finish_start_batch(root, original).await;
        rig.kernel.deps.store.flush().await.unwrap();
        let sent = snapshot();
        rig.end_person_send_turn(root, original).await;
        rig.actor_idle(root).await;
        let ended = snapshot();
        rig.kernel.shutdown().await;

        for (stage, copy) in [
            ("sent", sent), ("ended", ended), ("submitting", submitting),
            ("no process proof", refused), ("committed", committed), ("before", before),
        ] {
            let paths = Paths::new(copy.path());
            let instance = crate::server::InstanceLock::acquire(&paths).await.unwrap();
            rig.kernel = Kernel::open_after_sweep(
                paths,
                DaemonConfig {
                    vault_keys: crate::secrets::sealed::VaultKeys::Ephemeral,
                    limits: rig.limits.into(),
                    ..DaemonConfig::default()
                },
                DriverRegistry::new().with(Arc::clone(&rig.probe) as Arc<dyn HarnessDriver>),
                Supervisor::new(),
                crate::endpoints::RoutingConfig::default(),
                &fleet_proc::SweepReport::default(),
                &instance,
            )
            .await
            .unwrap();
            rig.kernel.worktrees.wait_ready().await.unwrap();
            let expected = if matches!(stage, "before" | "committed") {
                let retry = retry_person_send(&rig, root);
                let next = retry_dispatch(&mut attempts).await;
                assert_ne!(next.turn, original);
                next.reply.send(Ok(())).unwrap();
                assert!(matches!(retry.await.unwrap().unwrap(), ResponseBody::TurnStarted { turn } if turn == next.turn));
                rig.finish_start_batch(root, next.turn).await;
                rig.kernel.deps.store.flush().await.unwrap();
                next.turn
            } else { original };
            rig.probe.sinks.lock().clear();
            let first = retry_person_send(&rig, root);
            let second = person_send_input(&rig, root, TurnInput::text("!wait"), true);
            for (typed, result) in [(false, first.await.unwrap()), (true, second.await.unwrap())] {
                if matches!(stage, "submitting" | "no process proof") {
                    let message = result.unwrap_err().message;
                    assert!(message.contains("Look at the chat first") && !message.contains("new key"));
                } else if typed {
                    let state = match stage {
                        "sent" => TurnReplay::EndUnknown,
                        "ended" => TurnReplay::Ended { outcome: fleet_core::event::TurnOutcome::Completed },
                        _ => TurnReplay::Running,
                    };
                    assert_eq!(result.unwrap(), ResponseBody::TurnReplayed { turn: expected, state, added: false });
                } else {
                    assert!(matches!(result, Ok(ResponseBody::TurnStarted { turn }) if turn == expected), "{stage}");
                }
            }
            let changed = retry_person_send_input(&rig, root, "different").await.unwrap();
            assert!(changed.unwrap_err().message.contains("different"));
            assert!(rig.probe.sinks.lock().is_empty(), "unexpected reopen at {stage}");
            assert!(attempts.try_recv().is_err());
            rig.kernel.shutdown().await;
        }
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn person_send_checks_crash_receipts_before_routing() {
    use super::person_send::PersonSendResponse;
    use fleet_protocol::request::{RequestMeta, SendOptions, SendTurnIfBusy};
    use fleet_store::broker_delivery::cutover;

    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let receiver = rig.idle_waiting_delegate(root).await;
        let (record, wait) = {
            let state = rig.inner().state.lock();
            let run = &state.runs[&receiver];
            (run.rec.clone(), run.wait_completion.clone().unwrap())
        };
        let snapshot = || {
            let copy = TempDir::new().unwrap();
            let paths = Paths::new(copy.path());
            rusqlite::Connection::open(Paths::new(&rig.home).db)
                .unwrap()
                .execute("VACUUM INTO ?1", [paths.db.to_str().unwrap()])
                .unwrap();
            copy
        };
        let before = snapshot();
        let (claimed, accept) = rig.inner().gates.person_wake_claimed.arm(receiver);
        let (accepted, dispatch) = rig.kernel.sessions.dispatch_pause().arm(receiver);
        let send = retry_person_send(&rig, receiver);
        claimed.await.unwrap();
        let reserved = snapshot();
        accept.send(()).unwrap();
        accepted.await.unwrap();
        let committed = snapshot();
        let unsent = snapshot();
        let turn = retry_owner(&rig, receiver).await.turn.unwrap().turn;
        send.abort();
        assert!(send.await.unwrap_err().is_cancelled());
        dispatch.send(()).unwrap();
        rig.finish_start_batch(receiver, turn).await;
        rig.kernel.deps.store.flush().await.unwrap();
        let sent = snapshot();
        rig.end_person_send_wait(receiver).await;
        let ended = snapshot();
        let missing = snapshot();
        let local = snapshot();
        for copy in [&missing, &local] {
            let db = rusqlite::Connection::open(Paths::new(copy.path()).db).unwrap();
            assert_eq!(db.execute("UPDATE broker_delivery_owner_operations SET person_verdict = NULL WHERE person_turn = ?1", [turn.as_uuid()]).unwrap(), 1);
        }
        rusqlite::Connection::open(Paths::new(local.path()).db).unwrap()
            .execute("UPDATE turns SET native_end = '\"Local\"' WHERE turn_id = ?1", [turn.as_uuid()]).unwrap();
        rig.kernel.shutdown().await;

        let db = Paths::new(unsent.path()).db;
        let store = fleet_store::Store::open(db, fleet_store::StoreConfig::default()).unwrap();
        let import = cutover::activate_store(&store).await.unwrap();
        let errors =
            cutover::recover_generations_after_restart(&store, import, Timestamp::now(), [])
                .await
                .unwrap();
        store.close().await.unwrap();
        assert_eq!(errors.len(), 0);

        let ctx = RequestCtx {
            caller: crate::ctx::Caller::Person,
            meta: RequestMeta::idempotent("stopped-send"),
            ..RequestCtx::internal()
        };
        let mut input = TurnInput::text("!wait");
        input.meta.set_source(ctx.sent_source(None).unwrap());
        for (stage, copy) in [
            ("sent", sent),
            ("missing", missing),
            ("local", local),
            ("ended", ended),
            ("claimed", reserved),
            ("committed", committed),
            ("unsent", unsent),
            ("before", before),
        ] {
            let kernel = open_kernel_with_clock(copy.path(), quiet(), Arc::default(), None).await;
            let inner = &kernel.broker.inner;
            let inputs = delivery_input_count(inner, receiver).await;
            let parked = kernel.sessions.get(receiver).await.unwrap().state == SessionState::Parked;
            for waiting in [false, true] {
                if waiting {
                    let mut run = super::state::Run::new(record.clone());
                    run.wait_completion = Some(wait.clone());
                    run.reserve_slot(inner.reservation_issuer.read().as_ref().unwrap());
                    inner.state.lock().insert_run(run);
                } else {
                    inner.state.lock().remove_run(receiver);
                }
                let result = kernel
                    .broker
                    .route_send(
                        &ctx,
                        receiver,
                        &input,
                        &SendOptions::default(),
                        SendTurnIfBusy::Reject,
                        (&mut None, None),
                    )
                    .await;
                match stage {
                    "before" | "claimed" | "unsent" if waiting && parked => {
                        assert!(matches!(result,
                        Err(error) if error.message.starts_with("receiver_busy:")));
                    }
                    "before" | "claimed" | "unsent" => assert!(matches!(result, Ok(None))),
                    "committed" | "local" => assert!(matches!(result,
                        Err(error) if !error.not_sent && error.message.contains("Look at the chat first"))),
                    _ => assert!(
                        matches!(result, Ok(Some(PersonSendResponse::Replayed(id, false))) if id == turn)
                    ),
                }
            }
            inner.state.lock().remove_run(receiver);
            assert_eq!(delivery_input_count(inner, receiver).await, inputs);
            kernel.shutdown().await;
        }
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn person_send_reclaims_only_an_undone_key() {
    use fleet_store::broker_delivery::{WakeReservation, Write};
    use fleet_store::{StoreError, WriteCmd};

    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let receiver = rig.idle_waiting_delegate(root).await;
        let inner = rig.inner();
        let inputs = delivery_input_count(inner, receiver).await;
        let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
        let open_claim = || {
            let (json, key, request, turn): (String, Vec<u8>, Vec<u8>, uuid::Uuid) = db
                .query_row(
                    "SELECT outcome, person_key, person_request, person_turn
                     FROM broker_delivery_owner_operations WHERE session_id = ?1
                       AND kind = 'claim_wake' AND json_valid(outcome)",
                    [receiver.as_uuid()],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .unwrap();
            (
                serde_json::from_str::<WakeReservation>(&json).unwrap(),
                key,
                request,
                turn,
            )
        };
        let (claimed, late) = inner.gates.person_wake_claimed.arm(receiver);
        let original = retry_person_send(&rig, receiver);
        claimed.await.unwrap();
        let first = open_claim();
        let wake = first.0;
        let owner = retry_owner(&rig, receiver).await;
        let mut stale = owner.key;
        stale.revision -= 1;
        let refused = inner
            .deps
            .store
            .write(WriteCmd::BrokerDelivery(Box::new(Write::UndoWake {
                operation: uuid::Uuid::now_v7(),
                wake,
                owner: stale,
            })))
            .await;
        assert!(matches!(refused, Err(StoreError::Refused(_))));
        assert_eq!(open_claim(), first);
        assert_eq!(retry_owner(&rig, receiver).await, owner);

        inner.restore_continuation(&wake, None).await.unwrap();
        let jobs = inner.undo_wake_locked(&mut inner.state.lock(), receiver, wake.reservation);
        assert!(jobs.is_empty());
        assert!(
            db.query_row(
                "SELECT outcome = 'unused' AND person_key IS NULL AND person_request IS NULL
                    AND person_turn IS NULL AND person_verdict IS NULL AND person_ended_at IS NULL
             FROM broker_delivery_owner_operations WHERE operation_id = ?1",
                [wake.operation],
                |row| row.get::<_, bool>(0),
            )
            .unwrap()
        );
        inner.state.lock().person_receipts.clear();
        let (reclaimed, submit) = inner.gates.person_wake_claimed.arm(receiver);
        let left = retry_person_send(&rig, receiver);
        let right = retry_person_send(&rig, receiver);
        reclaimed.await.unwrap();
        wait_for("both callers joined the new claim", || async {
            let state = inner.state.lock();
            let receipt = state.person_receipts.values().next()?;
            (Arc::strong_count(receipt) >= 4).then_some(())
        })
        .await;
        let second = open_claim();
        assert_ne!(second.0.reservation, wake.reservation);
        assert_eq!(second.1, first.1);
        assert_eq!(second.2, first.2);
        assert_ne!(second.3, first.3);
        let replacement = retry_owner(&rig, receiver).await;
        late.send(()).unwrap();
        assert!(original.await.unwrap().is_err());
        assert_eq!(delivery_input_count(inner, receiver).await, inputs);
        assert_eq!(retry_owner(&rig, receiver).await, replacement);
        assert_eq!(open_claim(), second);
        submit.send(()).unwrap();
        for send in [left, right] {
            let result = send.await.unwrap().unwrap();
            assert!(
                matches!(result, ResponseBody::TurnStarted { turn } if turn.as_uuid() == second.3)
            );
        }
        assert_eq!(delivery_input_count(inner, receiver).await, inputs + 1);
        let claims: u32 = db
            .query_row(
                "SELECT count(*) FROM broker_delivery_owner_operations
             WHERE session_id = ?1 AND kind = 'claim_wake' AND sequence >
                   (SELECT sequence FROM broker_delivery_owner_operations WHERE operation_id = ?2)",
                rusqlite::params![receiver.as_uuid(), wake.operation],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(claims, 1);
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_person_send_restores_wait_on_mailbox_close() {
    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let receiver = rig.idle_waiting_delegate(root).await;
        let sessions = &rig.kernel.sessions;
        let (closing, queued) = sessions.start_mailbox_gates();
        let (at_close, close) = closing.arm(receiver);
        let (enqueued, _release) = queued.arm(receiver);
        let (claimed, proceed) = rig.inner().gates.person_wake_claimed.arm(receiver);
        let inner = rig.inner();
        let before = retry_owner(&rig, receiver).await;
        let inputs = delivery_input_count(inner, receiver).await;
        let send = retry_person_send_input(&rig, receiver, "message across park");
        claimed.await.unwrap();
        assert!(retry_owner(&rig, receiver).await.slot_held);
        let (parked, ()) = tokio::join!(sessions.park(receiver), async {
            at_close.await.unwrap();
            proceed.send(()).unwrap();
            enqueued.await.unwrap();
            close.send(()).unwrap();
        });
        parked.unwrap();
        let error = send.await.unwrap().unwrap_err();
        assert!(error.not_sent);
        assert_eq!(
            error.unsent_cause,
            Some(crate::error::UnsentCause::ParkBeforeDispatch)
        );
        assert_eq!(delivery_input_count(inner, receiver).await, inputs);
        wait_for_wake_restore(inner, receiver).await;
        let restored = retry_owner(&rig, receiver).await;
        assert_eq!(restored.turn, before.turn);
        assert_eq!(restored.wait, before.wait);
        assert_eq!(restored.key.reservation, before.key.reservation);
        assert!(!restored.slot_held);
        assert!(inner.state.lock().runs[&receiver].reservation.is_none());
        let replay = retry_person_send_input(&rig, receiver, "message across park")
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(replay.unsent_cause, error.unsent_cause);
        let conflict = retry_person_send(&rig, receiver)
            .await
            .unwrap()
            .unwrap_err();
        assert!(conflict.message.contains("operation_mismatch"));
        inner.state.lock().person_receipts.clear();
        let next = retry_person_send(&rig, receiver).await.unwrap().unwrap();
        assert!(matches!(next, ResponseBody::TurnStarted { .. }));
        assert_eq!(delivery_input_count(inner, receiver).await, inputs + 1);
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

async fn wait_for_wake_restore(inner: &Inner, receiver: SessionId) {
    wait_for("the unused wake returns its slot", || async {
        let state = inner.state.lock();
        state.runs[&receiver].reservation.is_none().then_some(())
    })
    .await;
}

async fn delivery_input_count(inner: &Inner, receiver: SessionId) -> u32 {
    inner
        .deps
        .store
        .read(move |conn| {
            Ok(conn.query_row(
                "SELECT count(*) FROM broker_delivery_inputs WHERE parent_id = ?1",
                [receiver.as_uuid()],
                |row| row.get(0),
            )?)
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn cutover_cold_person_send_restores_wait_on_open_failure() {
    cold_person_open_error(false, false).await;
}

#[tokio::test]
async fn cutover_cold_person_send_restores_wait_on_open_timeout() {
    cold_person_open_error(true, false).await;
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[tokio::test]
async fn cutover_cold_person_send_restores_wait_on_attachment_rollback_error() {
    cold_person_open_error(false, true).await;
}

async fn cold_person_open_error(timeout: bool, rollback: bool) {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let receiver = rig.idle_waiting_delegate(root).await;
    rig.kernel.sessions.park(receiver).await.unwrap();
    let inner = rig.inner();
    let before = retry_owner(&rig, receiver).await;
    let (opening, proceed) = rig.probe.opening.arm(receiver);
    let mut input = TurnInput::text("after parking");
    let staged = if rollback {
        let store = rig.kernel.sessions.attachment_store();
        let file = store
            .stage(receiver, "note.txt".into(), vec![1])
            .await
            .unwrap();
        input
            .attachments
            .push(fleet_core::attachment::AttachmentRequest::new(&file.path));
        Some(file.path)
    } else {
        None
    };
    let send = retry_person_turn(&rig, receiver, input);
    tokio::time::timeout(WAIT, opening).await.unwrap().unwrap();
    if let Some(path) = staged {
        std::fs::File::create_new(path).unwrap();
        *rig.probe.refuse_open_launch.lock() = Some(receiver);
    } else if !timeout {
        *rig.probe.fail_open.lock() = Some(receiver);
    }
    if timeout {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(121)).await;
        tokio::time::resume();
    } else {
        proceed.send(()).unwrap();
    }
    let error = tokio::time::timeout(WAIT, send)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(!error.not_sent, "{error:?}");
    if timeout {
        assert_eq!(error.code, fleet_protocol::ErrorCode::Timeout);
    } else if rollback {
        assert!(error.message.contains("attachment rollback"), "{error:?}");
    } else {
        assert!(error.message.contains("open failed in test"));
    }
    wait_for_wake_restore(inner, receiver).await;
    let restored = retry_owner(&rig, receiver).await;
    assert_eq!(restored.turn, before.turn);
    assert_eq!(restored.wait, before.wait);
    assert_eq!(restored.key.reservation, before.key.reservation);
    assert!(!restored.slot_held);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_cold_person_send_keeps_slot_after_lost_dispatch_reply() {
    lost_dispatch_reply(false).await;
}

#[tokio::test]
async fn cutover_stop_during_lost_dispatch_reply_undo() {
    lost_dispatch_reply(true).await;
}

async fn lost_dispatch_reply(stop_during_undo: bool) {
    use fleet_store::broker_delivery::OwnerPhase;

    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let receiver = rig
            .delegate(root, "fake:chunks=1,steer=1,dispatch_gate=1", "!wait")
            .await;
        rig.long_delegate(receiver).await;
        rig.end_person_send_wait(receiver).await;
        rig.kernel.sessions.park(receiver).await.unwrap();
        let inner = rig.inner();
        let inputs = delivery_input_count(inner, receiver).await;
        let (dispatch, mut attempts) = tokio::sync::mpsc::unbounded_channel();
        *rig.probe.dispatch.lock() = Some(dispatch);
        let (probing, proceed) = inner.gates.wake_probing.arm(receiver);
        let send = retry_person_send_input(&rig, receiver, "first input after parking");
        let attempt = attempts.recv().await.unwrap();
        let accepted = retry_owner(&rig, receiver).await;
        assert_eq!(accepted.phase, OwnerPhase::Submitting);
        assert_eq!(accepted.turn.unwrap().turn, attempt.turn);
        assert_eq!(delivery_input_count(inner, receiver).await, inputs + 1);
        drop(attempt.reply);
        let error = send.await.unwrap().unwrap_err();
        assert!(!error.not_sent, "{error:?}");
        assert_eq!(error.message, "session closed");
        probing.await.unwrap();
        let mut proceed = Some(proceed);
        if !stop_during_undo {
            proceed.take().unwrap().send(()).unwrap();
            wait_for_undo_exit(inner, receiver).await;
        }
        let current = retry_owner(&rig, receiver).await;
        assert_eq!(current.phase, OwnerPhase::Unresolved);
        assert_eq!(current.turn, accepted.turn);
        assert_eq!(current.key, accepted.key);
        assert!(current.slot_held);
        assert!(inner.state.lock().runs[&receiver].matches_owner(current.key));
        rig.kernel.sessions.stop(receiver).await.unwrap();
        wait_for_retry_settlement(&rig, root, receiver).await;
        drop(proceed);
        assert!(!retry_owner(&rig, receiver).await.slot_held);
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_cold_person_send_restores_wait_on_owner_read_error() {
    use fleet_core::Change::{Keep, Set};
    use fleet_protocol::request::{SendOptions, SendTurnIfBusy};
    use fleet_store::broker_delivery::OwnerPhase;

    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        rig.probe.close_refusal.get_or_init(Arc::default);
        let receiver = rig.idle_waiting_delegate(root).await;
        let sessions = &rig.kernel.sessions;
        sessions
            .update_settings(receiver, Set("fake-deep".into()), Keep, None, None)
            .await
            .unwrap();
        let inner = rig.inner();
        let before = retry_owner(&rig, receiver).await;
        let inputs = delivery_input_count(inner, receiver).await;
        let (cold, dispatch) = sessions.before_first_turn_dispatch().arm(receiver);
        let ctx = RequestCtx::internal();
        let send = rig.kernel.handle(
            &ctx,
            RequestBody::SendTurn {
                session: receiver,
                input: TurnInput::text("first input after settings change"),
                options: SendOptions::default(),
                if_busy: SendTurnIfBusy::Reject,
                source_label: None,
            },
        );
        let (result, ()) = tokio::join!(send, async {
            cold.await.unwrap();
            crate::sessions::FAIL_INPUT_OWNER_READ.arm(receiver);
            dispatch.send(()).unwrap();
        });
        let error = result.unwrap_err();
        assert_eq!(error.message, fleet_store::StoreError::Closed.to_string());
        assert!(error.not_sent);
        assert_eq!(delivery_input_count(inner, receiver).await, inputs);
        wait_for_wake_restore(inner, receiver).await;
        let restored = retry_owner(&rig, receiver).await;
        assert_eq!(restored.phase, OwnerPhase::Waiting);
        assert_eq!(restored.turn, before.turn);
        assert_eq!(restored.wait, before.wait);
        assert_eq!(restored.key.reservation, before.key.reservation);
        assert!(!restored.slot_held);
        assert!(inner.state.lock().runs[&receiver].reservation.is_none());
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_stale_person_reservation_cannot_park_an_idle_waiter() {
    use super::state::{Continuation, ResumeAttempt};
    use fleet_core::Change::{Keep, Set};

    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        rig.probe.close_refusal.get_or_init(Arc::default);
        let receiver = rig.idle_waiting_delegate(root).await;
        let sessions = &rig.kernel.sessions;
        let actor = sessions.mail_actor(receiver).unwrap();
        sessions
            .update_settings(receiver, Set("fake-deep".into()), Keep, None, None)
            .await
            .unwrap();
        let inner = rig.inner();
        let attempt = {
            let mut state = inner.state.lock();
            let issuer = inner.reservation_issuer.read();
            let run = state.runs.get_mut(&receiver).unwrap();
            let id = run.reserve_slot(issuer.as_ref().unwrap()).id();
            let attempt = ResumeAttempt::new(run, id).unwrap();
            state.trees.get_mut(&root).unwrap().running += 1;
            attempt
        };
        let wake = inner
            .claim_continuation(attempt, Some(Continuation::Person))
            .await
            .unwrap()
            .unwrap();
        let (parking, proceed) = sessions.close_pauses().observed.arm(receiver);
        let ctx = RequestCtx::internal();
        let options = fleet_protocol::request::SendOptions::default();
        let send = sessions.send_person_continuation(
            (&ctx, ctx.caller.open_origin()),
            receiver,
            TurnId::new(),
            TurnInput::text("obsolete input"),
            &options,
            Arc::new(super::FollowupDispatch {
                owner: Arc::downgrade(inner),
                attempt,
                capacity: None,
                retry_cancel: None,
                deadline: None,
                followups: Arc::default(),
            }),
        );
        let (result, ()) = tokio::join!(Box::pin(send), async {
            parking.await.unwrap();
            inner.restore_continuation(&wake, None).await.unwrap();
            let jobs =
                inner.undo_wake_locked(&mut inner.state.lock(), receiver, attempt.reservation);
            assert!(jobs.is_empty());
            queue_peer_mail(&rig, receiver, "pending mail");
            proceed.send(()).unwrap();
        });
        let error = result.unwrap_err();
        assert!(error.not_sent);
        assert_eq!(error.code, fleet_protocol::ErrorCode::Conflict);
        assert_eq!(rig.state(receiver).await, SessionState::Idle);
        assert_eq!(sessions.mail_actor(receiver), Some(actor));
        assert_eq!(sessions.activity(receiver), crate::sessions::Activity::Free);
        assert_eq!(mail_queue(&rig, receiver), ["pending mail"]);
        let (ended, release) = inner.gates.turn.arm(receiver);
        let next = retry_person_send_input(&rig, receiver, "current input")
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(next, ResponseBody::TurnStarted { .. }));
        ended.await.unwrap();
        release.send(()).unwrap();
        let text = rig.user_texts(receiver).await.join("\n");
        assert!(!text.contains("obsolete input"));
        assert_eq!(text.matches("pending mail").count(), 1);
        assert_eq!(text.matches("current input").count(), 1);
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[tokio::test]
async fn cutover_reserved_restart_ignores_an_unrelated_cold_permission_lowering() {
    use fleet_core::Change::{Keep, Set};

    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let sessions = &rig.kernel.sessions;
        let other = rig
            .root_with_mode(
                HarnessKind::Fake,
                "fake:chunks=1",
                Some(PermissionMode::FullAccess),
            )
            .await;
        sessions.park(other).await.unwrap();
        let root = rig.root().await;
        rig.probe.close_refusal.get_or_init(Arc::default);
        let receiver = rig.idle_waiting_delegate(root).await;
        sessions
            .update_settings(receiver, Set("fake-deep".into()), Keep, None, None)
            .await
            .unwrap();

        let (parking, proceed) = sessions.close_pauses().observed.arm(receiver);
        let (closing, finish) = sessions.close_started_gate().arm(receiver);
        let (undoing, undo) = rig.inner().gates.before_wake_undo.arm(receiver);
        let text = "restart during permission change";
        let send = retry_person_send_input(&rig, receiver, text);
        parking.await.unwrap();
        let db = rusqlite::Connection::open(&rig.kernel.deps.paths.db).unwrap();
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        let lowering = sessions.update_settings(other, Keep, Keep, Some(PermissionMode::Ask), None);
        tokio::pin!(lowering);
        let credentials = &rig.kernel.deps.credentials;
        tokio::select! {
            result = &mut lowering => panic!("cold edit did not wait for the writer: {result:?}"),
            () = async {
                while credentials.authority_settled(credentials.authority_generation()) {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
        proceed.send(()).unwrap();
        let release = tokio::select! {
            Ok(()) = closing => finish,
            Ok(()) = undoing => undo,
        };
        db.execute_batch("COMMIT").unwrap();
        lowering.await.unwrap();
        release.send(()).unwrap();

        let ResponseBody::TurnStarted { turn } = send.await.unwrap().unwrap() else {
            panic!("the reserved send must start");
        };
        rig.turn_ended(receiver, turn).await;
        let replay = retry_person_send_input(&rig, receiver, text)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(replay, ResponseBody::TurnStarted { turn: same } if same == turn));
        assert_eq!(
            rig.user_texts(receiver)
                .await
                .iter()
                .filter(|item| *item == text)
                .count(),
            1
        );
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_person_send_restarts_an_idle_waiter_and_dispatches_once() {
    use fleet_protocol::{
        RequestBody, ResponseBody,
        request::{SendOptions, SendTurnIfBusy},
    };

    Box::pin(tokio::time::timeout(WAIT, async {
        for steer in [false, true] {
            let rig = Rig::new().await;
            enable_cutover(&rig).await;
            let root = rig.root().await;
            rig.probe.close_refusal.get_or_init(Arc::default);
            let receiver = rig
                .delegate(root, "fake:chunks=1,steer=1,dispatch_gate=1", "!wait")
                .await;
            let _child = rig.long_delegate(receiver).await;
            rig.end_person_send_wait(receiver).await;
            rig.kernel
                .sessions
                .update_settings(
                    receiver,
                    fleet_core::Change::Set("fake-deep".into()),
                    fleet_core::Change::Keep,
                    None,
                    None,
                )
                .await
                .unwrap();

            let (transport, mut attempts) = tokio::sync::mpsc::unbounded_channel();
            *rig.probe.dispatch.lock() = Some(transport);
            let ctx = RequestCtx::internal();
            let sending = rig.kernel.handle(
                &ctx,
                RequestBody::SendTurn {
                    session: receiver,
                    input: TurnInput::text("first input after restart"),
                    options: SendOptions {
                        steer,
                        ..SendOptions::default()
                    },
                    if_busy: SendTurnIfBusy::Queue,
                    source_label: None,
                },
            );
            tokio::pin!(sending);
            let attempt = tokio::select! {
                reply = &mut sending => panic!("no dispatch on the new harness: {reply:?}"),
                attempt = attempts.recv() => attempt.unwrap(),
            };
            attempt.reply.send(Ok(())).unwrap();
            let ResponseBody::TurnStarted { turn } = sending.await.unwrap() else {
                panic!("the waiting delegate must start");
            };
            assert_eq!(turn, attempt.turn);
            rig.turn_ended(receiver, turn).await;
            rig.actor_idle(receiver).await;
            assert!(attempts.try_recv().is_err());
            assert_eq!(
                rig.user_texts(receiver)
                    .await
                    .iter()
                    .filter(|text| *text == "first input after restart")
                    .count(),
                1
            );
            rig.kernel.shutdown().await;
        }
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_unkeyed_person_send_never_queues_but_uses_a_free_slot() {
    use fleet_protocol::{ErrorCode, RequestBody, ResponseBody, request::SendOptions};

    tokio::time::timeout(WAIT, async {
        for full in [true, false] {
            let rig = Rig::with(Limits {
                max_tree_concurrency: 2,
                ..quiet()
            })
            .await;
            let root = rig.root().await;
            enable_cutover(&rig).await;
            let parent = rig.idle_waiting_delegate(root).await;
            let _blocker = if full {
                Some(rig.long_delegate(root).await)
            } else {
                None
            };

            let reply = rig
                .kernel
                .handle(
                    &RequestCtx::internal(),
                    RequestBody::SendTurn {
                        if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
                        session: parent,
                        input: TurnInput::text("!wait"),
                        options: SendOptions::default(),
                        source_label: None,
                    },
                )
                .await;
            if full {
                let error = reply.expect_err("nothing may be dispatched without a slot");
                assert_eq!(error.code, ErrorCode::ResourceExhausted);
                assert!(error.message.contains("receiver_busy"), "{error}");
                assert!(error.message.contains("update"), "{error}");
                assert!(error.retry_after_ms.is_some());
                assert!(rig.inner().state.lock().trees[&root].queue.is_empty());
                rig.actor_idle(parent).await;
            } else {
                let ResponseBody::TurnStarted { turn } = reply.unwrap() else {
                    panic!("a free slot starts the turn");
                };
                rig.finish_start_batch(parent, turn).await;
                assert!(rig.inner().state.lock().runs[&parent].reservation.is_some());
                assert_eq!(rig.kernel.broker.tree_stats(root).running, 2);
            }
            rig.kernel.shutdown().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_person_continuation_has_priority_after_a_fork_drains() {
    use fleet_protocol::{
        RequestBody, ResponseBody,
        error::RetryHolder,
        request::{SendOptions, SendTurnIfBusy},
    };

    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let source = rig.idle_waiting_delegate(root).await;
        let sessions = &rig.kernel.sessions;
        let fork_hold = sessions.test_hold_fork_source(source).unwrap();
        let person = RequestCtx {
            caller: crate::ctx::Caller::Person,
            ..RequestCtx::internal()
        };
        let request = || RequestBody::SendTurn {
            session: source,
            input: TurnInput::text("person continuation after fork"),
            options: SendOptions::default(),
            if_busy: SendTurnIfBusy::Queue,
            source_label: None,
        };
        let refused = rig.kernel.handle(&person, request()).await.unwrap_err();
        assert_eq!(refused.holder, Some(RetryHolder::Person));
        assert!(refused.not_sent);
        assert_eq!(rig.kernel.broker.tree_stats(root).running, 1);
        assert!(
            !rig.user_texts(source)
                .await
                .iter()
                .any(|text| text == "person continuation after fork")
        );
        drop(fork_hold);
        let next_fork = sessions.test_hold_fork_source(source);
        assert_eq!(
            next_fork
                .err()
                .expect("the person has retry priority")
                .holder,
            Some(RetryHolder::Person)
        );
        let reply = rig.kernel.handle(&person, request()).await.unwrap();
        let ResponseBody::TurnStarted { turn } = reply else {
            panic!("the person retry must start: {reply:?}");
        };
        rig.turn_ended(source, turn).await;
        assert_eq!(
            rig.user_texts(source)
                .await
                .iter()
                .filter(|text| *text == "person continuation after fork")
                .count(),
            1
        );
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_keyed_person_sends_share_retries_but_keep_distinct_requests() {
    use fleet_protocol::{
        RequestBody, ResponseBody,
        request::{RequestMeta, SendOptions},
    };

    tokio::time::timeout(WAIT, async {
        let rig = Rig::with(Limits {
            max_tree_concurrency: 2,
            ..quiet()
        })
        .await;
        let root = rig.root().await;
        enable_cutover(&rig).await;
        let parent = rig.idle_waiting_delegate(root).await;
        let blocker = rig.long_delegate(root).await;

        let send = |key: &'static str, cancel| {
            let kernel = Arc::clone(&rig.kernel);
            tokio::spawn(async move {
                kernel
                    .handle(
                        &RequestCtx {
                            meta: RequestMeta::idempotent(key),
                            cancel,
                            ..RequestCtx::internal()
                        },
                        RequestBody::SendTurn {
                            if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
                            session: parent,
                            input: TurnInput::text("!wait"),
                            options: SendOptions::default(),
                            source_label: None,
                        },
                    )
                    .await
            })
        };
        let disconnect = tokio_util::sync::CancellationToken::new();
        let first = send("first", disconnect.clone());
        wait_for("keyed legacy send entered the FIFO", || async {
            assert!(
                !first.is_finished(),
                "the legacy reply must wait for dispatch"
            );
            (rig.inner().state.lock().trees[&root].queue.len() == 1).then_some(())
        })
        .await;
        disconnect.cancel();
        assert!(first.await.unwrap().is_err());
        assert_eq!(rig.inner().state.lock().trees[&root].queue.len(), 1);
        let retry = send("first", tokio_util::sync::CancellationToken::new());
        let distinct = send("second", tokio_util::sync::CancellationToken::new());
        wait_for("the second key takes its own FIFO place", || async {
            assert!(!retry.is_finished());
            assert!(!distinct.is_finished());
            (rig.inner().state.lock().trees[&root].queue.len() == 2).then_some(())
        })
        .await;
        rig.finish(root, blocker).await;
        let ResponseBody::TurnStarted { turn: first_turn } = retry.await.unwrap().unwrap() else {
            panic!("legacy retry learns the original dispatch");
        };
        rig.finish_start_batch(parent, first_turn).await;
        rig.end_person_send_turn(parent, first_turn).await;
        let ResponseBody::TurnStarted { turn: second_turn } = distinct.await.unwrap().unwrap()
        else {
            panic!("the other key dispatches its own turn");
        };
        assert_ne!(first_turn, second_turn);
        rig.finish_start_batch(parent, second_turn).await;
        rig.end_person_send_wait(parent).await;
        assert_eq!(
            rig.user_texts(parent)
                .await
                .iter()
                .filter(|text| *text == "!wait")
                .count(),
            3
        );
        assert!(rig.inner().state.lock().trees[&root].queue.is_empty());
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_definite_input_refusal_releases_the_restart_continuation_claim() {
    use fleet_core::{
        Timestamp,
        model::{Interruption, InterruptionCause},
    };
    use fleet_store::{WriteCmd, sessions::restart_turn};

    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let (transport, mut sends) = tokio::sync::mpsc::unbounded_channel();
        *rig.probe.dispatch.lock() = Some(transport);
        let session = rig.root_with("fake:dispatch_gate=1").await;
        let sessions = &rig.kernel.sessions;
        sessions.park(session).await.unwrap();
        let mut row = sessions.get(session).await.unwrap();
        assert_eq!(row.state, SessionState::Parked);
        let at = Timestamp::now();
        row.interrupted = Some(Box::new(Interruption {
            at,
            cause: InterruptionCause::Crash,
            mid_turn: true,
            cancelled_approvals: 0,
            continued: false,
            resume_error: None,
            limit: None,
        }));
        let store = &rig.inner().deps.store;
        store.write(WriteCmd::UpsertSession(row)).await.unwrap();
        let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
        db.execute_batch(
            "CREATE TRIGGER refuse_continuation BEFORE UPDATE OF phase ON broker_delivery_turn_owners
             WHEN NEW.phase = 'input_committed'
             BEGIN SELECT RAISE(ABORT, 'synthetic precommit input refusal'); END;",
        ).unwrap();
        let ctx = RequestCtx::internal();
        let refused = sessions.continue_interrupted_guarded(&ctx, session, at, None, None).await.unwrap_err();
        assert!(refused.not_sent, "{refused}");
        assert!(sends.try_recv().is_err());
        assert_eq!(store.read(move |conn| restart_turn(conn, session)).await.unwrap(), None);
        db.execute_batch("DROP TRIGGER refuse_continuation").unwrap();
        drop(db);
        let retry = sessions.continue_interrupted_guarded(&ctx, session, at, None, None);
        tokio::pin!(retry);
        let sent = tokio::select! {
            sent = sends.recv() => sent.unwrap(),
            early = &mut retry => panic!("the definitely refused claim blocks a retry: {early:?}"),
        };
        sent.reply.send(Ok(())).unwrap();
        assert_eq!(retry.await.unwrap(), sent.turn);
        rig.turn_ended(session, sent.turn).await;
        assert!(sends.try_recv().is_err());
        rig.kernel.shutdown().await;
    })).await.unwrap();
}

#[tokio::test]
async fn cutover_stopping_a_delegate_cancels_a_queued_person_send() {
    use fleet_protocol::{
        RequestBody,
        request::{RequestMeta, SendOptions},
    };

    tokio::time::timeout(WAIT, async {
        let rig = Rig::with(Limits {
            max_tree_concurrency: 2,
            ..quiet()
        })
        .await;
        let root = rig.root().await;
        enable_cutover(&rig).await;
        let parent = rig.idle_waiting_delegate(root).await;
        let blocker = rig.long_delegate(root).await;
        let kernel = Arc::clone(&rig.kernel);
        let send = tokio::spawn(async move {
            kernel
                .handle(
                    &RequestCtx {
                        meta: RequestMeta::idempotent("stopped-send"),
                        ..RequestCtx::internal()
                    },
                    RequestBody::SendTurn {
                        if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
                        session: parent,
                        input: TurnInput::text("must not dispatch"),
                        options: SendOptions::default(),
                        source_label: None,
                    },
                )
                .await
        });
        wait_for("the send is queued", || async {
            assert!(!send.is_finished());
            (rig.inner().state.lock().trees[&root].queue.len() == 1).then_some(())
        })
        .await;
        rig.kernel.sessions.stop(parent).await.unwrap();
        let refused = send.await.unwrap().unwrap_err();
        assert!(refused.to_string().contains("send_cancelled"), "{refused}");
        assert!(rig.inner().state.lock().trees[&root].queue.is_empty());
        rig.finish(root, blocker).await;
        assert_eq!(
            rig.user_texts(parent)
                .await
                .iter()
                .filter(|text| *text == "must not dispatch")
                .count(),
            0
        );
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_send_reject_leaves_the_fifo_empty_but_default_queues() {
    use fleet_protocol::{
        RequestBody, ResponseBody,
        request::{RequestMeta, SendOptions, SendTurnIfBusy},
    };

    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::with(Limits {
            max_tree_concurrency: 2,
            ..quiet()
        })
        .await;
        let root = rig.root().await;
        enable_cutover(&rig).await;
        let parent = rig.idle_waiting_delegate(root).await;
        let blocker = rig.long_delegate(root).await;
        let mut ctx = RequestCtx::internal();
        ctx.meta = RequestMeta::idempotent("negotiated-send");
        ctx.queued_turn_replies = true;
        let refused = rig
            .kernel
            .handle(
                &ctx,
                RequestBody::SendTurn {
                    session: parent,
                    input: TurnInput::text("!wait"),
                    options: SendOptions::default(),
                    if_busy: SendTurnIfBusy::Reject,
                    source_label: None,
                },
            )
            .await
            .expect_err("reject must refuse before enqueueing");
        assert!(refused.message.starts_with("receiver_busy:"), "{refused:?}");
        assert!(refused.retry_after_ms.is_some());
        assert!(refused.not_sent);
        assert!(rig.inner().state.lock().trees[&root].queue.is_empty());
        let request = RequestBody::SendTurn {
            if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
            session: parent,
            input: TurnInput::text("!wait"),
            options: SendOptions::default(),
            source_label: None,
        };
        let response = rig.kernel.handle(&ctx, request.clone()).await.unwrap();
        let ResponseBody::TurnQueued {
            turn,
            queue_position,
        } = response
        else {
            panic!("a negotiated client gets a queue receipt while all slots are held");
        };
        assert_eq!(queue_position, 1);
        assert_eq!(rig.kernel.handle(&ctx, request).await.unwrap(), response);
        assert_eq!(rig.inner().state.lock().trees[&root].queue.len(), 1);
        assert_eq!(
            rig.user_texts(parent)
                .await
                .iter()
                .filter(|text| *text == "!wait")
                .count(),
            1
        );
        rig.finish(root, blocker).await;
        rig.finish_start_batch(parent, turn).await;
        rig.end_person_send_wait(parent).await;
        assert_eq!(
            rig.user_texts(parent)
                .await
                .iter()
                .filter(|text| *text == "!wait")
                .count(),
            2
        );
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn cutover_restored_wait_uses_the_reopened_owner() {
    use fleet_protocol::request::{SendOptions, SendTurnIfBusy, SessionStateKind};

    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let receiver = rig.idle_waiting_delegate(root).await;
        let inner = rig.inner();
        let (restored, publish) = inner.gates.wake_restored.arm(receiver);
        let ctx = RequestCtx::internal();
        let send = rig.kernel.handle(
            &ctx,
            RequestBody::SendTurn {
                session: receiver,
                input: TurnInput::text("conditional input"),
                options: SendOptions {
                    if_state: Some(vec![SessionStateKind::Parked]),
                    ..SendOptions::default()
                },
                if_busy: SendTurnIfBusy::Reject,
                source_label: None,
            },
        );
        let (result, current) = tokio::join!(send, async {
            restored.await.unwrap();
            let previous = retry_owner(&rig, receiver).await;
            assert!(!previous.slot_held);
            assert!(inner.state.lock().runs[&receiver].reservation.is_some());
            rig.kernel.sessions.park(receiver).await.unwrap();
            rig.resume(receiver).await;
            rig.actor_idle(receiver).await;
            let current = retry_owner(&rig, receiver).await;
            assert_eq!(current.turn, previous.turn);
            assert_eq!(current.wait, previous.wait);
            assert_ne!(current.key.life, previous.key.life);
            publish.send(()).unwrap();
            current
        });
        let error = result.unwrap_err();
        assert!(error.not_sent);
        assert_eq!(error.code, fleet_protocol::ErrorCode::StateMismatch);
        {
            let state = inner.state.lock();
            let run = &state.runs[&receiver];
            assert!(run.reservation.is_none());
            assert_eq!(run.owned_wait.unwrap().key, current.key);
        }
        let next = retry_person_send_input(&rig, receiver, "next input")
            .await
            .unwrap()
            .unwrap();
        let ResponseBody::TurnStarted { turn } = next else {
            panic!("the reopened waiter must accept the next input");
        };
        rig.turn_ended(receiver, turn).await;
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_person_restore_outlives_the_caller() {
    use fleet_protocol::request::{SendOptions, SendTurnIfBusy, SessionStateKind};

    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let receiver = rig.idle_waiting_delegate(root).await;
        let inner = rig.inner();
        let before = retry_owner(&rig, receiver).await;
        let (undoing, proceed) = inner.gates.before_wake_undo.arm(receiver);
        let ctx = RequestCtx::internal();
        let input = TurnInput::text("conditional input");
        let options = SendOptions {
            if_state: Some(vec![SessionStateKind::Parked]),
            ..SendOptions::default()
        };
        let mut binding = None;
        tokio::select! {
            _ = rig.kernel.broker.route_send(
                &ctx, receiver, &input, &options, SendTurnIfBusy::Reject, (&mut binding, None),
            ) => panic!("send returned before restore"),
            reached = undoing => reached.unwrap(),
        }
        let native = native_start(&rig, receiver).await;
        let (waiting, _) = inner.gates.wake_waiting.arm(receiver);
        let output = rig.home.join("wake-retry");
        let subscriber = tracing_subscriber::fmt()
            .with_writer(std::fs::File::create(&output).unwrap())
            .with_ansi(false)
            .finish();
        let capture = tracing::subscriber::set_default(subscriber);
        proceed.send(()).unwrap();
        waiting.await.unwrap();
        drop(capture);
        let warnings = std::fs::read_to_string(output).unwrap();
        assert!(warnings.lines().any(|line| line.contains("receiver_busy")
            && line.contains("failures=1")
            && line.contains(&receiver.to_string())));
        native_end(&rig, receiver, native).await;
        wait_for("the reservation is released", || async {
            inner.state.lock().runs[&receiver]
                .reservation
                .is_none()
                .then_some(())
        })
        .await;
        let restored = retry_owner(&rig, receiver).await;
        assert_eq!(restored.turn, before.turn);
        assert_eq!(restored.wait, before.wait);
        assert_eq!(restored.key.reservation, before.key.reservation);
        assert!(!restored.slot_held);
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_ordinary_wait_restores_person_wake_after_native_end() {
    person_wake_after_native_end(false, false).await;
}

#[tokio::test]
async fn cutover_refused_close_restores_person_wake_after_native_end() {
    person_wake_after_native_end(true, false).await;
}

#[tokio::test]
async fn cutover_shutdown_drops_queued_wake_probe() {
    person_wake_after_native_end(false, true).await;
}

async fn wait_for_undo_exit(inner: &Inner, receiver: SessionId) {
    wait_for("wake undo unregistered", || async {
        let state = inner.state.lock();
        state.runs[&receiver].wake_undo.is_none().then_some(())
    })
    .await;
}

async fn person_wake_after_native_end(refuse_close: bool, shutdown: bool) {
    use fleet_protocol::request::{SendOptions, SendTurnIfBusy, SessionStateKind};

    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let refusal = rig.probe.close_refusal.get_or_init(Arc::default);
        let receiver = rig.idle_waiting_delegate(root).await;
        let inner = rig.inner();
        let before = retry_owner(&rig, receiver).await;
        assert!(inner.state.lock().runs[&receiver].background_wait.is_none());
        let (claimed, proceed) = inner.gates.person_wake_claimed.arm(receiver);
        let (waiting, _) = inner.gates.wake_waiting.arm(receiver);
        let ctx = RequestCtx::internal();
        let send = rig.kernel.handle(
            &ctx,
            RequestBody::SendTurn {
                session: receiver,
                input: TurnInput::text("person message"),
                options: SendOptions {
                    if_state: Some(vec![SessionStateKind::Idle]),
                    ..SendOptions::default()
                },
                if_busy: SendTurnIfBusy::Reject,
                source_label: None,
            },
        );
        let (result, native) = tokio::join!(send, async {
            claimed.await.unwrap();
            let turn = native_start(&rig, receiver).await;
            proceed.send(()).unwrap();
            turn
        });
        let error = result.unwrap_err();
        assert_eq!(error.code, fleet_protocol::ErrorCode::StateMismatch);
        assert!(error.not_sent);
        waiting.await.unwrap();
        let reserved = retry_owner(&rig, receiver).await;
        assert!(reserved.slot_held);
        assert_eq!(reserved.provider_fence, Some(native.as_uuid()));
        if shutdown {
            use tokio::sync::oneshot;

            let (probing, proceed) = inner.gates.wake_probing.arm(receiver);
            let mut readers = Vec::new();
            for _ in 0..fleet_store::StoreConfig::default().read_pool_size {
                let (leased, ready) = oneshot::channel();
                let (release, hold) = oneshot::channel::<()>();
                let store = inner.deps.store.clone();
                let reader = tokio::spawn(async move {
                    store
                        .read(move |_| {
                            let _ = leased.send(());
                            let _ = hold.blocking_recv();
                            Ok(())
                        })
                        .await
                });
                readers.push((release, reader));
                ready.await.unwrap();
            }
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(3)).await;
            tokio::time::resume();
            probing.await.unwrap();
            let (reading, _) = inner.gates.wake_reading.arm(receiver);
            proceed.send(()).unwrap();
            reading.await.unwrap();
            inner.deps.shutdown.cancel();
            wait_for_undo_exit(inner, receiver).await;
            for (release, reader) in readers {
                release.send(()).unwrap();
                reader.await.unwrap().unwrap();
            }
            assert!(retry_owner(&rig, receiver).await.slot_held);
            rig.kernel.shutdown().await;
            return;
        }
        if refuse_close {
            let (closing, refuse) = rig.probe.close_without_exit.arm(receiver);
            *refusal.lock() = Some(receiver);
            let (stopped, ()) = tokio::join!(rig.kernel.sessions.stop(receiver), async {
                closing.await.unwrap();
                native_end(&rig, receiver, native).await;
                refuse.send(()).unwrap();
            });
            assert!(stopped.is_err(), "the harness refuses the close");
        } else {
            native_end(&rig, receiver, native).await;
        }
        wait_for_wake_restore(inner, receiver).await;
        let restored = retry_owner(&rig, receiver).await;
        assert_eq!(restored.turn, before.turn);
        assert_eq!(restored.wait, before.wait);
        assert_eq!(restored.key.reservation, before.key.reservation);
        assert_eq!(restored.key.revision, before.key.revision + 2);
        assert!(!restored.slot_held);
        assert_eq!(
            inner.state.lock().runs[&receiver].owned_wait.unwrap().key,
            restored.key
        );
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn cutover_stop_settles_during_followup_restore() {
    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let child = rig.idle_waiting_delegate(root).await;
        let inner = rig.inner();
        let (claimed, proceed) = inner.gates.followup_wake_claimed.arm(child);
        let (blocked, restore) = inner.gates.wake_blocked.arm(child);
        let message = "continue after the native turn";
        rig.tool(
            root,
            "fleet_delegate_message",
            json!({"delegate": child, "message": message}),
        )
        .await;
        claimed.await.unwrap();
        let native = native_start(&rig, child).await;
        proceed.send(()).unwrap();
        blocked.await.unwrap();
        let reserved = retry_owner(&rig, child).await;
        assert!(reserved.slot_held);
        assert_eq!(reserved.provider_fence, Some(native.as_uuid()));
        let (ended, finish) = inner.gates.ended.arm(child);
        rig.kernel.sessions.stop(child).await.unwrap();
        ended.await.unwrap();
        assert!(retry_owner(&rig, child).await.slot_held);
        finish.send(()).unwrap();
        restore.send(()).unwrap();
        wait_for_retry_settlement(&rig, root, child).await;
        wait_for("the stopped run leaves the broker", || async {
            (!inner.state.lock().runs.contains_key(&child)).then_some(())
        })
        .await;
        assert_eq!(
            retry_generation(&rig, root, child).await.record.status,
            DelegationStatus::Stopped
        );
        assert!(!retry_owner(&rig, child).await.slot_held);
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_stop_before_restore_exit_reaches_the_writer() {
    stop_at_restore_exit(true).await;
}

#[tokio::test]
async fn cutover_stop_after_restore_exit_reaches_the_writer() {
    stop_at_restore_exit(false).await;
}

async fn stop_at_restore_exit(stop_first: bool) {
    use super::state::{Continuation, ResumeAttempt};

    for cancel in [false, true] {
        Box::pin(tokio::time::timeout(WAIT, async {
            let rig = Rig::new().await;
            enable_cutover(&rig).await;
            let root = rig.root().await;
            let child = rig.idle_waiting_delegate(root).await;
            let inner = rig.inner();
            let attempt = {
                let mut state = inner.state.lock();
                let issuer = inner.reservation_issuer.read();
                let run = state.runs.get_mut(&child).unwrap();
                let id = run.reserve_slot(issuer.as_ref().unwrap()).id();
                let attempt = ResumeAttempt::new(run, id).unwrap();
                state.trees.get_mut(&root).unwrap().running += 1;
                attempt
            };
            let mut wake = inner
                .claim_continuation(attempt, Some(Continuation::Person))
                .await
                .unwrap()
                .unwrap();
            if !cancel {
                wake.operation = uuid::Uuid::now_v7();
            }
            let (undoing, resume) = inner.gates.before_wake_undo.arm(child);
            let (verdict, finish) = inner.gates.settlement_receipt_ready.arm(child);
            let mut restore = Box::pin(inner.restore_continuation(&wake, None));
            tokio::select! {
                result = &mut restore => panic!("early restore: {result:?}"),
                reached = undoing => reached.unwrap(),
            }
            let stop = async || {
                let (ended, release) = inner.gates.ended.arm(child);
                rig.kernel.sessions.stop(child).await.unwrap();
                ended.await.unwrap();
                release.send(()).unwrap();
            };
            if stop_first {
                stop().await;
                assert!(inner.state.lock().runs[&child].settlement_pending);
            }
            if cancel {
                drop(restore);
            } else {
                resume.send(()).unwrap();
                assert_eq!(restore.await.unwrap_err().message, "reservation_stale");
            }
            if !stop_first {
                stop().await;
            }
            verdict.await.unwrap();
            assert!(retry_owner(&rig, child).await.slot_held);
            assert!(inner.state.lock().runs[&child].reservation.is_some());
            finish.send(()).unwrap();
            rig.kernel.shutdown().await;
        }))
        .await
        .unwrap();
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn cutover_ordinary_wait_reconciles_report_wake_after_native_end() {
    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let parent = rig.delegate(root, "fake:chunks=1,steer=1", "!wait").await;
        let child = rig.long_delegate(parent).await;
        rig.end_person_send_wait(parent).await;
        let inner = rig.inner();
        let before = retry_owner(&rig, parent).await;
        rig.finish(parent, child).await;
        wait_for("the report is ready", || async {
            rig.queued(parent).contains(&child).then_some(())
        })
        .await;
        let (sending, proceed) = inner.gates.send.arm(parent);
        let (blocked, resume) = inner.gates.wake_blocked.arm(parent);
        let delivery = inner.deliver_now(parent);
        tokio::pin!(delivery);
        let native = async {
            sending.await.unwrap();
            let turn = native_start(&rig, parent).await;
            proceed.send(()).unwrap();
            blocked.await.unwrap();
            assert!(retry_owner(&rig, parent).await.slot_held);
            inner.gates.wake_undo_lost.arm(parent);
            native_end(&rig, parent, turn).await;
            resume.send(()).unwrap();
        };
        tokio::select! {
            result = &mut delivery => panic!("delivery finished during native turn: {result:?}"),
            () = native => {}
        }
        assert_ne!(delivery.await, Some(Delivery::InFlight));
        let restored = retry_owner(&rig, parent).await;
        assert_eq!(restored.turn, before.turn);
        assert_eq!(restored.wait, before.wait);
        assert_eq!(restored.key.revision, before.key.revision + 2);
        assert!(!restored.slot_held);
        assert!(inner.state.lock().runs[&parent].reservation.is_none());
        assert_eq!(rig.queued(parent), [child]);
        assert_eq!(rig.mentions(parent, child).await, 0);
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_rejected_wake_keeps_the_wait_turn_across_reopen() {
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let root = rig.root().await;
        enable_cutover(&rig).await;
        let parent = rig.delegate(root, "fake:chunks=1,steer=1", "!wait").await;
        let child = rig.long_delegate(parent).await;
        let inner = rig.inner();
        let SessionState::Running { turn } = rig.state(parent).await else {
            panic!("the parent must have an active turn");
        };
        wait_for("the parent reaches its native wait", || async {
            rig.kernel.sessions.in_native_wait(parent).then_some(())
        })
        .await;
        rig.kernel
            .sessions
            .steer(parent, TurnInput::text("finish the turn"))
            .await
            .unwrap();
        rig.turn_ended(parent, turn).await;
        rig.actor_idle(parent).await;
        let predecessor = wait_for("the parent owns its wait", || async {
            inner.state.lock().runs[&parent]
                .wait_completion
                .as_ref()
                .map(|(stamp, _)| *stamp)
        })
        .await;
        assert_eq!(predecessor.turn, turn);
        assert!(inner.state.lock().runs[&parent].reservation.is_none());
        let durable_wait = || async {
            inner
                .deps
                .store
                .read(move |conn| owner_snapshot(conn, parent))
                .await
                .unwrap()
                .unwrap()
        };
        let before = durable_wait().await;
        assert_eq!(before.phase, OwnerPhase::Waiting);
        assert_eq!(before.turn.unwrap().turn, turn);
        assert!(before.wait.is_some());
        rig.kernel.sessions.park(parent).await.unwrap();
        assert_eq!(rig.state(parent).await, SessionState::Parked);
        rig.resume(parent).await;
        rig.actor_idle(parent).await;
        assert_ne!(inner.state.lock().runs[&parent].turn_life, predecessor.life);
        let reopened = durable_wait().await;
        assert_ne!(
            reopened.key.life, before.key.life,
            "the writer must install the new actor life"
        );
        assert_eq!(reopened.turn, before.turn);
        assert_eq!(reopened.wait, before.wait);

        {
            let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
            db.execute_batch(
                "CREATE TRIGGER refuse_wake_input BEFORE INSERT ON broker_delivery_inputs
                 BEGIN SELECT RAISE(ABORT, 'synthetic acceptance refusal'); END;",
            )
            .unwrap();
        }
        rig.finish(parent, child).await;
        wait_for("the child's report is queued", || async {
            rig.queued(parent).contains(&child).then_some(())
        })
        .await;
        let report = fleet_store::broker_delivery::GenerationId {
            parent,
            child,
            generation: 1,
        };
        let (sending, release) = inner.gates.send.arm(parent);
        let (attempt, ()) = tokio::join!(inner.deliver_now(parent), async {
            sending.await.unwrap();
            assert!(inner.state.lock().runs[&parent].reservation.is_some());
            release.send(()).unwrap();
        });
        assert_eq!(attempt, Some(Delivery::Retry));
        rig.actor_idle(parent).await;
        assert!(
            accepted_test_report(&inner.deps.store, report)
                .await
                .is_none()
        );
        assert_eq!(rig.queued(parent), [child]);
        let restored = durable_wait().await;
        assert_eq!(restored.phase, OwnerPhase::Waiting);
        assert_eq!(restored.turn, before.turn);
        assert_eq!(restored.wait, before.wait);
        assert_eq!(restored.key.life, reopened.key.life);
        assert_eq!(restored.key.revision, reopened.key.revision + 2);
        assert!(!restored.slot_held);
        {
            let state = inner.state.lock();
            let run = &state.runs[&parent];
            assert!(run.reservation.is_none());
            assert_eq!(run.rec.phase, DelegationPhase::Idle);
            assert!(
                run.wait_completion
                    .as_ref()
                    .is_some_and(|(stamp, _)| *stamp == predecessor),
                "wake rollback changed the predecessor turn stamp"
            );
        }
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_rejected_notice_only_input_rearms_an_idle_receivers_wake() {
    assert_rejected_notice_rearms(NoticeRefusal::Conflict).await;
}

#[tokio::test]
async fn cutover_rejected_notice_rearms_after_the_receiver_recheck_fails() {
    assert_rejected_notice_rearms(NoticeRefusal::FailedRead).await;
}

#[tokio::test]
async fn cutover_dispatch_not_found_does_not_prove_the_receiver_is_gone() {
    assert_rejected_notice_rearms(NoticeRefusal::NotFound).await;
}

enum NoticeRefusal {
    Conflict,
    FailedRead,
    NotFound,
}

async fn assert_rejected_notice_rearms(refusal: NoticeRefusal) {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let parent = rig.root().await;
        let child = rig.root().await;
        rig.set_notice_quiet(0).await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        let report = commit_test_report(inner, parent, child).await;
        let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
        db.execute_batch(
            "CREATE TABLE refuse_input (enabled INTEGER NOT NULL);
             INSERT INTO refuse_input VALUES (1);
             CREATE TRIGGER refuse_notice_only_input BEFORE INSERT ON broker_delivery_inputs
             WHEN (SELECT enabled FROM refuse_input) = 1
             BEGIN SELECT RAISE(ABORT, 'synthetic acceptance refusal'); END;",
        )
        .unwrap();

        rig.report(parent, child);
        assert_eq!(rig.state(parent).await, SessionState::Idle);
        let (waking, release_wake) = inner.gates.timer_claim.arm(parent);
        let (sending, send) = inner.gates.send.arm(parent);
        let (attempt, ()) = tokio::join!(inner.deliver_now(parent), async {
            sending.await.unwrap();
            match refusal {
                NoticeRefusal::Conflict => {}
                NoticeRefusal::FailedRead => inner.gates.notice_read_error.arm(parent),
                NoticeRefusal::NotFound => inner.gates.notice_dispatch_not_found.arm(parent),
            }
            send.send(()).unwrap();
        });
        assert!(attempt.is_some());
        assert_eq!(rig.state(parent).await, SessionState::Idle);
        assert!(accepted_test_report(store, report).await.is_none());
        assert_eq!(rig.queued(parent), [child]);
        db.execute("UPDATE refuse_input SET enabled = 0", [])
            .unwrap();
        drop(db);
        assert!(
            inner.state.lock().notices[&parent].timer.is_some(),
            "a definitely rejected notice-only claim still needs a wake"
        );

        waking.await.unwrap();
        let (dispatching, release_dispatch) = rig.kernel.sessions.dispatch_pause().arm(parent);
        release_wake.send(()).unwrap();
        dispatching.await.unwrap();
        let receipt = accepted_test_report(store, report).await.unwrap();
        assert_eq!(receipt.reports, [report]);
        release_dispatch.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_queued_wake_defers_to_the_claim_owner() {
    use super::state::Job;
    use crate::sessions::TurnFrom;
    use fleet_core::model::PermissionMode;

    tokio::time::timeout(
        WAIT,
        Box::pin(async {
            let rig = Rig::new().await;
            enable_cutover(&rig).await;
            let inner = rig.inner();
            let store = &inner.deps.store;
            let root = rig.root().await;
            let parent = start_background(&rig, root).await;
            let first = rig.root().await;
            let next = rig.root().await;
            rig.set_notice_quiet(0).await;

            let first_report = commit_test_report(inner, parent, first).await;
            let next_report = commit_test_report(inner, parent, next).await;
            assert!(inner.state.lock().runs[&parent].owned_wait.is_some());
            rig.report(parent, first);
            inner.interest_changed(&inner.state.lock(), parent);
            let prepared = inner.prepare_turn(
                parent,
                TurnInput::text("an attached turn"),
                TurnFrom::Person,
                PermissionMode::Ask,
            );
            let claim = prepared.claim.expect("an attached claim owns the batch");
            rig.report(parent, next);
            let grant = {
                let mut state = inner.state.lock();
                state.push_job(root, Job::Wake { parent }, false);
                let grant = inner.pump(&mut state, root, 1).pop().unwrap();
                assert_eq!(state.trees[&root].running, 1);
                grant
            };

            Arc::clone(inner)
                .run_wake(parent, grant.reservation.clone())
                .await;
            {
                let state = inner.state.lock();
                assert_eq!(state.trees[&root].running, 0);
                assert!(state.trees[&root].queue.is_empty());
                assert!(grant.reservation.live_id_for(parent).is_none());
                let batch = &state.notices[&parent];
                assert!(batch.redo, "the claim owner owes a successor wake");
                assert!(batch.timer.is_none(), "no competing wake while claimed");
            }
            assert!(accepted_test_report(store, next_report).await.is_none());

            let next_grant = {
                let mut state = inner.state.lock();
                state.push_job(root, Job::Wake { parent }, false);
                inner.pump(&mut state, root, 1).pop().unwrap()
            };
            Arc::clone(inner).run_wake(parent, grant.reservation).await;
            assert_eq!(inner.state.lock().trees[&root].running, 1);
            assert!(next_grant.reservation.live_id_for(parent).is_some());
            Arc::clone(inner)
                .run_wake(parent, next_grant.reservation)
                .await;
            assert_eq!(inner.state.lock().trees[&root].running, 0);

            let (dispatching, dispatch) = rig.kernel.sessions.dispatch_pause().arm(parent);
            claim.undo();
            dispatching.await.unwrap();
            let receipt = accepted_test_report(store, first_report).await.unwrap();
            assert_eq!(receipt.reports, [first_report, next_report]);
            assert_eq!(
                accepted_test_report(store, next_report).await,
                Some(receipt)
            );
            dispatch.send(()).unwrap();
            rig.kernel.shutdown().await;
        }),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_parent_wait_settles_after_turn_end_and_claim_release() {
    use crate::sessions::{TurnEnd, TurnEndSource, TurnFrom};
    use fleet_core::event::TurnOutcome;
    use fleet_core::model::PermissionMode;
    use fleet_store::broker_delivery::{GenerationId, generation};

    tokio::time::timeout(
        WAIT,
        Box::pin(async {
            let rig = Rig::new().await;
            enable_cutover(&rig).await;
            let inner = rig.inner();
            let store = &inner.deps.store;
            let root = rig.root().await;

            for (end_first, newer_failure) in [(true, false), (false, false), (true, true)] {
                let parent = start_background(&rig, root).await;
                let child = rig.root().await;
                let report = commit_test_report(inner, parent, child).await;
                let key = GenerationId::from(&inner.state.lock().runs[&parent].rec);
                rig.report(parent, child);
                inner.interest_changed(&inner.state.lock(), parent);

                let turn = TurnId::new();
                let prepared = inner.prepare_turn(
                    parent,
                    TurnInput::text("read the report"),
                    TurnFrom::Person,
                    PermissionMode::Ask,
                );
                let claim = prepared.claim.expect("a report is claimed");
                let proof = commit_test_wait_dispatch(
                    inner,
                    root,
                    parent,
                    turn,
                    prepared.input,
                    vec![report],
                )
                .await;
                let end = TurnEnd {
                    session: parent,
                    endpoint: None,
                    parent: Some(root),
                    turn,
                    outcome: TurnOutcome::Completed,
                    retry: false,
                    source: TurnEndSource::Provider,
                    owned: Some(proof),
                    final_message: None,
                    closing: false,
                    report_wait_close: false,
                    background: false,
                };
                let (settling, settle) = inner.persist.before_settle.arm(parent);
                let (published, finish) = inner.gates.settlement_published.arm(parent);
                let stamp = inner.turn_stamp(&end).expect("current turn stamp");
                if end_first {
                    inner.on_turn_end(end.clone(), Some(stamp)).await;
                    wait_for("the exact End enters the report wait", || async {
                        inner.state.lock().runs[&parent].owned_wait.map(|_| ())
                    })
                    .await;
                    assert!(!inner.state.lock().runs[&parent].settling);
                    let newer = if newer_failure {
                        let turn = TurnId::new();
                        let proof = commit_test_wait_dispatch(
                            inner,
                            root,
                            parent,
                            turn,
                            TurnInput::text("newer turn"),
                            Vec::new(),
                        )
                        .await;
                        Some((turn, proof))
                    } else {
                        None
                    };
                    claim.commit();
                    if let Some((newer, proof)) = newer {
                        assert!(!inner.state.lock().runs[&parent].settling);
                        inner.on_turn_end(end.clone(), Some(stamp)).await;
                        assert!(!inner.state.lock().runs[&parent].settling);
                        let newer_end = TurnEnd {
                            turn: newer,
                            owned: Some(proof),
                            outcome: TurnOutcome::Failed {
                                message: "terminal outcome of the current turn".into(),
                                retryable: false,
                            },
                            ..end
                        };
                        let newer_stamp = inner.turn_stamp(&newer_end);
                        inner.on_turn_end(newer_end, newer_stamp).await;
                    }
                } else {
                    claim.commit();
                    assert!(!inner.state.lock().runs[&parent].settling);
                    inner.on_turn_end(end, Some(stamp)).await;
                }
                assert!(
                    inner.state.lock().runs[&parent].settling,
                    "the second event reserves settlement"
                );
                settling.await.unwrap();
                settle.send(()).unwrap();
                published.await.unwrap();
                let stored = store
                    .read(move |conn| generation(conn, key))
                    .await
                    .unwrap()
                    .unwrap();
                let expected = if newer_failure {
                    DelegationStatus::Failed
                } else {
                    DelegationStatus::Completed
                };
                assert_eq!(stored.record.status, expected);
                assert!(!inner.state.lock().runs.contains_key(&parent));
                finish.send(()).unwrap();
            }
            rig.kernel.shutdown().await;
        }),
    )
    .await
    .unwrap();
}

async fn commit_test_wait_dispatch(
    inner: &Inner,
    root: SessionId,
    session: SessionId,
    turn: TurnId,
    input: TurnInput,
    reports: Vec<fleet_store::broker_delivery::GenerationId>,
) -> crate::sessions::OwnedEnd {
    use super::state::{Job, ResumeAttempt};
    use fleet_store::WriteCmd;
    use fleet_store::broker_delivery::{
        Acceptance, DispatchAttempt, DispatchOwner, DispatchUpdate, DispatchVerdict, EndEvidence,
        InputConditions, InputTarget, TurnStamp, Write, cutover, owner_snapshot,
    };
    use uuid::Uuid;

    let attempt = {
        let mut state = inner.state.lock();
        state.push_job(root, Job::Wake { parent: session }, false);
        let grant = inner.pump(&mut state, root, 1).pop().unwrap();
        ResumeAttempt::new(
            &state.runs[&session],
            grant.reservation.live_id_for(session).unwrap(),
        )
        .unwrap()
    };
    let wake = inner
        .claim_continuation(attempt, None)
        .await
        .unwrap()
        .unwrap();
    let store = &inner.deps.store;
    let owner = store
        .read(move |conn| owner_snapshot(conn, session))
        .await
        .unwrap()
        .unwrap()
        .key;
    let stamp = TurnStamp {
        life: owner.life.unwrap(),
        turn,
        revision: owner.revision,
    };
    assert_eq!(
        cutover::commit_owned_input(
            store,
            Uuid::now_v7(),
            Acceptance {
                parent: session,
                target: InputTarget { turn, steer: None },
                input,
                reports,
            },
            owner,
            InputConditions {
                waiting: Some(wake.waiting),
                ..InputConditions::default()
            },
            || true
        )
        .await,
        cutover::InputCommit::Committed
    );
    let dispatch = DispatchOwner {
        operation: Uuid::now_v7(),
        session,
        owner,
        turn: stamp,
        attempt: DispatchAttempt::First,
        update: DispatchUpdate::Submit,
    };
    for command in [
        dispatch,
        DispatchOwner {
            operation: Uuid::now_v7(),
            update: DispatchUpdate::Resolve(DispatchVerdict::Sent),
            ..dispatch
        },
    ] {
        store
            .write(WriteCmd::BrokerDelivery(Box::new(Write::DispatchOwner(
                Box::new(command),
            ))))
            .await
            .unwrap();
    }
    let mut state = inner.state.lock();
    let run = state.runs.get_mut(&session).unwrap();
    run.owned_wait = None;
    run.start_turn(turn);
    crate::sessions::OwnedEnd {
        key: owner,
        turn: stamp,
        evidence: EndEvidence::Confirmed(DispatchAttempt::First),
    }
}

async fn commit_test_report(
    inner: &Inner,
    parent: SessionId,
    child: SessionId,
) -> fleet_store::broker_delivery::GenerationId {
    commit_test_settlement(inner, settled_delegate(parent, child)).await
}

async fn commit_test_settlement(
    inner: &Inner,
    settlement: fleet_core::model::Delegation,
) -> fleet_store::broker_delivery::GenerationId {
    use fleet_store::{
        WriteCmd,
        broker_delivery::{GenerationId, Write},
    };

    let report = GenerationId::from(&settlement);
    let mut running = settlement.clone();
    running.status = DelegationStatus::Running;
    running.phase = DelegationPhase::Starting;
    running.results.clear();
    inner
        .deps
        .store
        .write(WriteCmd::BrokerDelivery(Box::new(Write::Start(running))))
        .await
        .unwrap();
    assert!(inner.persist.settle(settlement, None).await.unwrap());
    report
}

#[tokio::test]
async fn cutover_inspects_exact_overflow_generations_across_split_batches() {
    tokio::time::timeout(
        WAIT,
        Box::pin(async {
            let rig = Rig::new().await;
            enable_cutover(&rig).await;
            let inner = rig.inner();
            let store = &inner.deps.store;
            let parent = rig.root().await;
            let child = rig.root().await;
            let mut reports = Vec::new();
            for generation in 1..=34 {
                let mut record = settled_delegate(parent, child);
                record.generation = generation;
                record.results[0].generation = generation;
                reports.push(commit_test_settlement(inner, record).await);
                if generation > 1 {
                    rig.report_generation(parent, child, generation);
                }
            }
            let list = |cursor: Option<String>| async move {
                inner
                    .tool_delegates(
                        parent,
                        serde_json::from_value(json!({
                            "status": "delivery", "limit": 7, "cursor": cursor,
                        }))
                        .unwrap(),
                        None,
                    )
                    .await
                    .unwrap()
            };
            let mut cursor = None;
            for (index, generations) in reports.chunks(7).enumerate() {
                let page = list(cursor).await;
                assert_eq!(
                    page["delivery"],
                    json!(
                        generations
                            .iter()
                            .map(|id| json!({
                                "parent": parent, "child": child, "generation": id.generation,
                                "outcome": "report_unread", "detail": "report unread",
                            }))
                            .collect::<Vec<_>>()
                    )
                );
                cursor = page["next_cursor"].as_str().map(str::to_owned);
                assert_eq!(cursor.is_some(), index < 4);
            }

            let trimmed = reports[33];
            let (dispatching, dispatch) = rig.kernel.sessions.dispatch_pause().arm(parent);
            let (sent, receipt) = tokio::join!(inner.deliver_now(parent), async {
                dispatching.await.unwrap();
                let receipt = accepted_test_report(store, trimmed).await.unwrap();
                dispatch.send(()).unwrap();
                receipt
            });
            assert_eq!(sent, Some(Delivery::Delivered));
            assert_eq!(receipt.reports, reports[1..]);
            let [ContentBlock::Text { text }] = receipt.input.content.as_slice() else {
                panic!("expected a single report batch");
            };
            assert!(text.contains("none of your delegates is still running"));
            assert!(text.contains("Counts cover active delegates only"));
            assert!(text.contains("status: delivery"));
            assert!(!text.contains("run 34;"));
            assert!(accepted_test_report(store, reports[0]).await.is_none());
            let page = list(None).await;
            assert_eq!(page["delivery"][0]["outcome"], "report_unread");
            assert_eq!(page["delivery"][1]["outcome"], "report_accepted");
            let output = inner
                .tool_output(
                    parent,
                    super::args::OutputArgs {
                        delegate: child.to_string(),
                        generation: Some(1),
                        offset: None,
                        limit: None,
                    },
                    None,
                )
                .await
                .unwrap();
            assert_eq!(output["result_generation"], 1);
            rig.turn_ended(parent, receipt.target.turn).await;
            rig.actor_idle(parent).await;
            rig.kernel.sessions.park(parent).await.unwrap();
            let turn = rig.send(parent, "read remaining reports").await;
            let last = accepted_test_report(store, reports[0]).await.unwrap();
            assert_eq!((last.target.turn, last.reports), (turn, vec![reports[0]]));
            rig.kernel.shutdown().await;
        }),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_reopen_loads_unread_generations_without_reloading_acceptances() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        let parent = rig.root().await;
        let child = rig.root().await;
        let older = commit_test_report(inner, parent, child).await;
        let mut settlement = settled_delegate(parent, child);
        settlement.generation = 2;
        settlement.results[0].generation = 2;
        let newer = commit_test_settlement(inner, settlement).await;
        rig.report_generation(parent, child, 2);
        inner.interest_changed(&inner.state.lock(), parent);
        let first = rig.send(parent, "read the available report").await;
        assert_eq!(
            accepted_test_report(store, newer)
                .await
                .unwrap()
                .target
                .turn,
            first
        );
        assert!(accepted_test_report(store, older).await.is_none());

        rig.kernel.sessions.stop(parent).await.unwrap();
        let reopened = rig.send(parent, "read what is still unread").await;
        let receipt = accepted_test_report(store, older).await.unwrap();
        assert_eq!(receipt.reports, [older]);
        assert_eq!(receipt.target.turn, reopened);
        assert_eq!(
            accepted_test_report(store, newer)
                .await
                .unwrap()
                .target
                .turn,
            first
        );
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_committed_report_does_not_wait_for_another_report_to_commit() {
    use fleet_store::broker_delivery::{GenerationId, unread};

    for reopen in [false, true] {
        tokio::time::timeout(WAIT, async {
            let rig = Rig::new().await;
            enable_cutover(&rig).await;
            let parent = rig.root().await;
            let durable_child = rig.root().await;
            let inner = rig.inner();
            let store = &inner.deps.store;
            let durable = commit_test_report(inner, parent, durable_child).await;
            rig.report(parent, durable_child);
            inner.interest_changed(&inner.state.lock(), parent);
            let pending_child = rig.long_delegate(parent).await;
            let pending = GenerationId {
                parent,
                child: pending_child,
                generation: 1,
            };
            let (settling, commit) = inner.persist.before_settle.arm(pending_child);
            let (published, finish) = inner.gates.settlement_published.arm(pending_child);
            rig.kernel.sessions.interrupt(pending_child).await.unwrap();
            settling.await.unwrap();

            if reopen {
                rig.kernel.sessions.stop(parent).await.unwrap();
            }
            let next = rig.send(parent, "read reports that are ready").await;
            let accepted = accepted_test_report(store, durable).await.unwrap();
            assert_eq!(accepted.target.turn, next);
            assert_eq!(accepted.reports, [durable]);
            assert!(accepted_test_report(store, pending).await.is_none());
            assert_eq!(inner.state.lock().kids_of(parent), 1);

            commit.send(()).unwrap();
            published.await.unwrap();
            let unread = store
                .read(move |conn| unread(conn, parent, None, 10))
                .await
                .unwrap();
            let [report] = unread.as_slice() else {
                panic!("expected the other report")
            };
            assert_eq!(GenerationId::from(&report.record), pending);
            finish.send(()).unwrap();
            rig.kernel.shutdown().await;
        })
        .await
        .unwrap();
    }
}

async fn accepted_test_report(
    store: &fleet_store::Store,
    report: fleet_store::broker_delivery::GenerationId,
) -> Option<fleet_store::broker_delivery::Acceptance> {
    use fleet_store::broker_delivery::{acceptance_receipt, generation};

    store
        .read(move |conn| {
            let operation = generation(conn, report)?.unwrap().accepted_by;
            operation.map_or(Ok(None), |operation| acceptance_receipt(conn, operation))
        })
        .await
        .unwrap()
}

async fn seed_test_report_backlog(
    rig: &Rig,
    parent: SessionId,
) -> (
    fleet_store::broker_delivery::GenerationId,
    fleet_store::broker_delivery::GenerationId,
) {
    use fleet_store::{
        WriteCmd,
        broker_delivery::{GenerationId, Write},
    };

    let child = rig.root().await;
    let last = 501;
    let writes = (1..=last).flat_map(|generation| {
        let mut settled = settled_delegate(parent, child);
        settled.generation = generation;
        settled.results[0].generation = generation;
        let mut running = settled.clone();
        running.status = DelegationStatus::Running;
        running.phase = DelegationPhase::Starting;
        running.results.clear();
        [
            WriteCmd::BrokerDelivery(Box::new(Write::Start(running))),
            WriteCmd::BrokerDelivery(Box::new(Write::Settle {
                operation: uuid::Uuid::now_v7(),
                record: settled,
                report: true,
            })),
        ]
    });
    rig.inner()
        .deps
        .store
        .write(WriteCmd::Batch(writes.collect()))
        .await
        .unwrap();
    (
        GenerationId {
            parent,
            child,
            generation: 1,
        },
        GenerationId {
            parent,
            child,
            generation: last,
        },
    )
}

#[tokio::test]
async fn fresh_actor_recovery_accounts_for_an_existing_batch() {
    fresh_actor_recovery_reads_all_pages(true, false).await;
}

#[tokio::test]
async fn fresh_actor_recovery_retries_a_failed_tail_page() {
    fresh_actor_recovery_reads_all_pages(false, true).await;
}

#[tokio::test]
async fn fresh_actor_recovery_does_not_complete_when_the_parent_goes_away() {
    use super::settle::CutoverSeed;
    use fleet_store::broker_delivery::unread_generation;

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let inner = rig.inner();
        let parent = rig.root().await;
        let (_, last) = seed_test_report_backlog(&rig, parent).await;
        let (reached, release) = inner.gates.seed_tail_read.arm(parent);
        let loading = tokio::spawn({
            let inner = Arc::clone(inner);
            async move { inner.seed_cutover_parent(parent).await.unwrap() }
        });
        reached.await.unwrap();
        {
            let mut state = inner.state.lock();
            state.drop_batch(parent);
            state.away.insert(parent, Away::Stopped);
        }
        release.send(()).unwrap();
        assert_eq!(loading.await.unwrap(), CutoverSeed::Superseded);
        assert_eq!(
            inner.seed_cutover_parent(parent).await.unwrap(),
            CutoverSeed::Superseded
        );
        assert!(
            rig.kernel
                .deps
                .store
                .read(move |conn| unread_generation(conn, last))
                .await
                .unwrap()
                .is_some()
        );
        inner.state.lock().away.remove(&parent);
        assert_eq!(
            inner.seed_cutover_parent(parent).await.unwrap(),
            CutoverSeed::Complete
        );
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn run3_fresh_actor_scan_refuses_if_the_parent_is_gone_before_the_tail() {
    use fleet_store::broker_delivery::unread_generation;

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let inner = rig.inner();
        let parent = rig.root().await;
        let child = rig.long_delegate(parent).await;
        let (_, last) = seed_test_report_backlog(&rig, parent).await;
        let owner = inner.sessions.writer_life(parent).unwrap();
        inner.prepare_fresh_actor_scan(parent, owner);
        let (reached, release) = inner.gates.seed_tail_read.arm(parent);
        let loading = tokio::spawn({
            let inner = Arc::clone(inner);
            async move { inner.seed_fresh_actor_reports(parent).await }
        });
        reached.await.unwrap();
        assert!(matches!(
            rig.state(child).await,
            SessionState::Running { .. }
        ));
        rig.kernel.sessions.stop(parent).await.unwrap();
        assert!(matches!(
            inner.state.lock().away.get(&parent),
            Some(Away::Stopped)
        ));
        let already_away = inner.seed_fresh_actor_reports(parent).await;
        release.send(()).unwrap();
        let interrupted = loading.await.unwrap();
        assert!(interrupted.is_err(), "superseded scan reported success");
        assert!(already_away.is_err(), "away parent reported success");
        assert!(
            inner
                .deps
                .store
                .read(move |conn| unread_generation(conn, last))
                .await
                .unwrap()
                .is_some()
        );
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

async fn fresh_actor_recovery_reads_all_pages(existing_batch: bool, fail_tail: bool) {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let inner = rig.inner();
        let parent = rig.root().await;
        let (first, last) = seed_test_report_backlog(&rig, parent).await;
        if existing_batch {
            rig.report(parent, first.child);
        }
        if fail_tail {
            inner.gates.seed_tail_read_error.arm(parent);
        }
        inner.seed_cutover_parent(parent).await.unwrap();
        let entries = inner.state.lock().notices[&parent]
            .entries()
            .iter()
            .map(super::state::NoticeEntry::key)
            .collect::<Vec<_>>();
        assert_eq!(
            entries.len(),
            (last.generation - first.generation + 1) as usize
        );
        assert!(
            entries
                .iter()
                .copied()
                .eq((first.generation..=last.generation)
                    .map(|generation| (first.child, generation)))
        );
        assert!(!inner.gates.seed_tail_read_error.take(parent));
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn fresh_actor_sweep_finishes_a_dropped_scan_before_running_delivery() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let inner = rig.inner();
        let parent = rig.root().await;
        let (first, last) = seed_test_report_backlog(&rig, parent).await;
        let owner = inner.sessions.writer_life(parent).unwrap();
        inner.prepare_fresh_actor_scan(parent, owner);
        let (reached, _release) = inner.gates.seed_tail_read.arm(parent);
        let loading = tokio::spawn({
            let inner = Arc::clone(inner);
            async move { inner.seed_fresh_actor_reports(parent).await }
        });
        reached.await.unwrap();
        loading.abort();
        assert!(loading.await.unwrap_err().is_cancelled());
        assert!(inner.state.lock().report_scan_held(parent));
        inner.try_deliver(parent).await;
        assert!(
            accepted_test_report(&inner.deps.store, first)
                .await
                .is_none()
        );
        inner.sweep_fresh_actor_reports(&mut None).await.unwrap();
        assert!(!inner.state.lock().report_scan_held(parent));
        rig.set_notice_quiet(0).await;
        let first_acceptance = wait_for("first page accepted", || async {
            accepted_test_report(&inner.deps.store, first).await
        })
        .await;
        let last_acceptance = wait_for("last page accepted", || async {
            accepted_test_report(&inner.deps.store, last).await
        })
        .await;
        inner.sweep_fresh_actor_reports(&mut None).await.unwrap();
        assert_eq!(
            first_acceptance,
            accepted_test_report(&inner.deps.store, first)
                .await
                .unwrap()
        );
        assert_eq!(
            last_acceptance,
            accepted_test_report(&inner.deps.store, last).await.unwrap()
        );
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_startup_drains_unread_reports_beyond_the_first_page() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let parent = rig.root().await;
        rig.set_notice_quiet(0).await;
        let (first, last) = seed_test_report_backlog(&rig, parent).await;
        let inner = rig.inner();
        let (exited, _release) = inner.gates.timer_exited.arm(parent);
        rig.kernel.broker.start().await.unwrap();
        exited.await.unwrap();
        assert!(
            accepted_test_report(&inner.deps.store, first)
                .await
                .is_some()
        );
        wait_for(
            "startup to deliver the unread page tail without another submission",
            || async { accepted_test_report(&inner.deps.store, last).await },
        )
        .await;
        rig.kernel.shutdown().await;
    })
    .await
    .expect("startup must not strand the 501st unread report");
}

#[tokio::test]
async fn cutover_reopen_drains_unread_reports_beyond_the_first_page() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        enable_cutover(&rig).await;
        let (first, last) = seed_test_report_backlog(&rig, parent).await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        rig.kernel.sessions.stop(parent).await.unwrap();
        let (first_read, apply_first) = inner.gates.load_read.arm(parent);
        let mut reopen = Box::pin(rig.person_writes(parent, "read the held reports"));
        tokio::select! {
            reached = first_read => reached.unwrap(),
            () = &mut reopen => panic!("reopen must read the first page"),
        }
        let (tail_read, apply_tail) = inner.gates.load_read.arm(parent);
        apply_first.send(()).unwrap();
        tokio::select! {
            reached = tail_read => reached.unwrap(),
            () = &mut reopen => panic!("reopen must read the tail"),
        }
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(6)).await;
        tokio::time::resume();
        reopen.await;
        rig.actor_idle(parent).await;
        assert!(accepted_test_report(store, first).await.is_some());
        assert!(accepted_test_report(store, last).await.is_none());
        let _ = apply_tail.send(());
        wait_for(
            "the same reopen scan to finish after its caller returned",
            || async {
                (!inner
                    .state
                    .lock()
                    .notices
                    .get(&parent)
                    .is_some_and(super::state::Notices::loading))
                .then_some(())
            },
        )
        .await;
        rig.person_writes(parent, "read the remaining held reports")
            .await;
        assert!(
            accepted_test_report(store, last).await.is_some(),
            "the 501st held report remains claimable without another reopen"
        );
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_reopen_scan_keeps_its_cursor_after_a_parked_wake_read_error() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let root = rig.root().await;
        enable_cutover(&rig).await;
        let parent = rig.long_delegate(root).await;
        let (first, last) = seed_test_report_backlog(&rig, parent).await;
        let inner = rig.inner();
        rig.kernel.sessions.stop(parent).await.unwrap();
        let (first_read, apply_first) = inner.gates.load_read.arm(parent);
        let mut reopen = Box::pin(rig.resume(parent));
        tokio::select! {
            reached = first_read => reached.unwrap(),
            () = &mut reopen => panic!("reopen must read the first page"),
        }
        let (tail_read, apply_tail) = inner.gates.load_read.arm(parent);
        apply_first.send(()).unwrap();
        tokio::select! {
            reached = tail_read => reached.unwrap(),
            () = &mut reopen => panic!("reopen must read the tail"),
        }
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(6)).await;
        tokio::time::resume();
        reopen.await;
        if rig.state(parent).await == SessionState::Idle {
            rig.kernel.sessions.park(parent).await.unwrap();
        }
        assert_eq!(rig.state(parent).await, SessionState::Parked);
        let life = inner.state.lock().notices[&parent].life;
        inner.gates.notice_read_error.arm(parent);
        assert!(inner.deliver_now(parent).await.is_some());
        assert!(
            inner
                .state
                .lock()
                .notices_in(parent, life)
                .is_some_and(|batch| batch.loading()),
            "a wake read error must not retire the live scan"
        );
        apply_tail.send(()).unwrap();
        wait_for("the same scan loads the last report", || async {
            inner
                .state
                .lock()
                .notices_in(parent, life)
                .and_then(|batch| {
                    (!batch.loading()
                        && batch.entries().iter().any(|entry| {
                            entry.child == last.child && entry.generation == last.generation
                        }))
                    .then_some(())
                })
        })
        .await;
        assert!(
            accepted_test_report(&inner.deps.store, first)
                .await
                .is_none()
        );
        assert!(
            accepted_test_report(&inner.deps.store, last)
                .await
                .is_none()
        );
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_broker_tools_do_not_treat_unreadable_rows_as_missing() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let root = rig.root().await;
        enable_cutover(&rig).await;
        let child = rig.long_delegate(root).await;
        let nested = rig.long_delegate(child).await;
        rig.kernel.sessions.stop_scoped(child, StopScope::Tree).await.unwrap();
        rig.resume(child).await;
        if rig.state(child).await == SessionState::Idle {
            rig.kernel.sessions.park(child).await.unwrap();
        }
        assert_eq!(rig.state(child).await, SessionState::Parked);
        let worktree = WorktreeId::new();
        {
            let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
            assert_eq!(db.execute("UPDATE sessions SET data = '{}' WHERE id = ?1", [child.as_bytes()]).unwrap(), 1);
            assert_eq!(db.execute(
                "INSERT INTO worktrees(id, project_id, slug, state, data, created_at)
                 SELECT ?1, project_id, 'unreadable', state, '{}', created_at FROM worktrees WHERE id = ?2",
                rusqlite::params![worktree.as_bytes(), rig.worktree.as_bytes()],
            ).unwrap(), 1);
        }
        let mut wrong = Vec::new();
        for (caller, tool, args) in [
            (root, "fleet_delegate_message", json!({"delegate": child, "message": "continue"})),
            (root, "fleet_delegate_stop", json!({"delegate": child})),
            (root, "fleet_send_message", json!({"to": child, "message": "hello"})),
            (root, "fleet_delegate_output", json!({"delegate": nested})),
            (child, "fleet_delegates", json!({})),
            (root, "fleet_delegate", json!({"worktree": worktree, "prompt": "check worktree"})),
        ] {
            let output = rig.kernel.broker.tool_host(caller).call(ToolCallCtx::default(), tool, args).await;
            let reply: Value = serde_json::from_str(&output.text).unwrap();
            if !output.is_error || reply["error"]["code"] != "runtime_error" {
                wrong.push((tool, reply["error"]["code"].clone()));
            }
        }
        assert_eq!(wrong, [], "unreadable rows must not be treated as missing");
        rig.kernel.shutdown().await;
    }).await.unwrap();
}

fn corrupt_session_read(rig: &Rig, session: SessionId) {
    let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
    assert_eq!(
        db.execute(
            "UPDATE sessions SET data = '{}' WHERE id = ?1",
            [session.as_bytes()]
        )
        .unwrap(),
        1
    );
}

#[tokio::test]
async fn cutover_delegate_message_does_not_use_planned_authority_after_a_read_error() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let root = rig.root().await;
        enable_cutover(&rig).await;
        let child = rig.long_delegate(root).await;
        rig.kernel.sessions.stop(child).await.unwrap();
        rig.resume(child).await;
        if rig.state(child).await == SessionState::Idle {
            rig.kernel.sessions.park(child).await.unwrap();
        }
        let (checked, release) = rig.inner().gates.message.arm(child);
        let host = rig.kernel.broker.tool_host(root);
        let (reply, ()) = tokio::join!(
            host.call(
                ToolCallCtx::default(),
                "fleet_delegate_message",
                json!({"delegate": child, "message": "continue"})
            ),
            async {
                checked.await.unwrap();
                assert_eq!(rig.state(child).await, SessionState::Parked);
                corrupt_session_read(&rig, child);
                release.send(()).unwrap();
            }
        );
        assert!(reply.is_error);
        let reply: Value = serde_json::from_str(&reply.text).unwrap();
        assert_eq!(reply["error"]["code"], "runtime_error");
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_peer_recheck_does_not_queue_on_an_unknown_receiver_state() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let caller = rig.root().await;
        let recipient = rig.root_with(LONG).await;
        let inner = rig.inner();
        let (sending, send) = inner.gates.peer_sending.arm(recipient);
        let (reading, read) = inner.gates.peer_conflict_read.arm(recipient);
        let host = rig.kernel.broker.tool_host(caller);
        let (reply, ()) = tokio::join!(
            host.call(
                ToolCallCtx::default(),
                "fleet_send_message",
                json!({"to": recipient, "message": "hello"})
            ),
            async {
                sending.await.unwrap();
                let turn = rig.send(recipient, "stay busy").await;
                rig.wait_state(recipient, &SessionState::Running { turn })
                    .await;
                send.send(()).unwrap();
                reading.await.unwrap();
                rig.kernel.sessions.interrupt(recipient).await.unwrap();
                rig.wait_state(recipient, &SessionState::Idle).await;
                rig.kernel.sessions.park(recipient).await.unwrap();
                assert_eq!(rig.state(recipient).await, SessionState::Parked);
                corrupt_session_read(&rig, recipient);
                read.send(()).unwrap();
            }
        );
        assert!(
            reply.is_error,
            "an unreadable receiver must not be treated as busy"
        );
        let reply: Value = serde_json::from_str(&reply.text).unwrap();
        assert_eq!(reply["error"]["code"], "runtime_error");
        assert!(!inner.state.lock().mail.contains_key(&recipient));
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_startup_seeds_wakes_for_eligible_unread_reports() {
    use fleet_store::WriteCmd;
    use fleet_store::broker_delivery::{Write, owner_snapshot, steer, unread};
    use uuid::Uuid;

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let parent = rig.root_with("fake:chunks=1,steer=1").await;
        let stopped = rig.root().await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        let ready = commit_test_report(inner, parent, rig.root().await).await;
        let accepted = commit_test_report(inner, parent, rig.root().await).await;
        let fenced = commit_test_report(inner, parent, rig.root().await).await;
        let held = commit_test_report(inner, stopped, rig.root().await).await;
        rig.report(parent, accepted.child);
        inner.interest_changed(&inner.state.lock(), parent);
        let original_turn = rig.send(parent, "accepted report").await;
        rig.turn_ended(parent, original_turn).await;
        rig.actor_idle(parent).await;
        assert_eq!(
            accepted_test_report(store, accepted)
                .await
                .unwrap()
                .target
                .turn,
            original_turn
        );
        let turn = rig.send_into_wait(parent, "!wait").await;
        let owner = store
            .read(move |conn| owner_snapshot(conn, parent))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(owner.turn.unwrap().turn, turn);
        let identity = steer::Identity {
            operation: Uuid::now_v7(),
            parent,
            owner: owner.key,
            stamp: owner.turn.unwrap(),
            steer: Uuid::now_v7(),
            method: steer::Method::CodexTransport,
        };
        store
            .write(WriteCmd::Batch(vec![
                WriteCmd::BrokerDelivery(Box::new(Write::Steer(steer::Write::Reserve {
                    identity,
                    reports: vec![fenced],
                }))),
                WriteCmd::BrokerDelivery(Box::new(Write::Steer(steer::Write::Submit(identity)))),
            ]))
            .await
            .unwrap();
        rig.end_person_send_turn(parent, turn).await;
        rig.actor_idle(parent).await;
        rig.kernel.sessions.stop(stopped).await.unwrap();
        rig.set_notice_quiet(0).await;

        let (armed, release) = inner.gates.timer_claim.arm(parent);
        let (exited, _release_exit) = inner.gates.timer_exited.arm(parent);
        rig.kernel.broker.start().await.unwrap();
        assert_eq!(rig.queued(parent), [ready.child]);
        assert!(
            inner
                .state
                .lock()
                .notices
                .get(&stopped)
                .is_none_or(|batch| batch.timer.is_none())
        );
        armed.await.unwrap();
        release.send(()).unwrap();
        exited.await.unwrap();

        let receipt = accepted_test_report(store, ready).await.unwrap();
        assert_eq!(receipt.reports, [ready]);
        assert_eq!(
            accepted_test_report(store, accepted)
                .await
                .unwrap()
                .target
                .turn,
            original_turn
        );
        assert!(accepted_test_report(store, fenced).await.is_none());
        let unread_held = store
            .read(move |conn| unread(conn, stopped, None, 10))
            .await
            .unwrap();
        assert_eq!(unread_held.len(), 1);
        assert_eq!(unread_held[0].record.child, held.child);
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_notice_timer_rechecks_an_extended_window_and_observes_a_shortened_window() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        let inner = rig.inner();
        rig.set_notice_quiet(0).await;
        rig.report(parent, SessionId::new());
        let (due, claim) = inner.gates.timer_claim.arm(parent);
        inner.arm_notice(parent);
        due.await.unwrap();

        rig.set_notice_quiet(60_000).await;
        let (waiting, resume_wait) = inner.gates.timer_wait.arm(parent);
        claim.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .expect("the current batch still has a timer after the deadline moved")
            .unwrap();
        assert_eq!(rig.queued(parent).len(), 1);

        let (sending, send) = inner.gates.send.arm(parent);
        rig.set_notice_quiet(0).await;
        resume_wait.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), sending)
            .await
            .expect("the timer observes the committed limit without a request callback")
            .unwrap();
        assert_eq!(rig.queued(parent), []);
        send.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_notice_timer_delivers_at_the_deadline_extended_by_a_report() {
    use fleet_core::event::EventKind;
    use fleet_protocol::event::{EventBody, SubscriptionFilter};
    use tokio::time::{Instant as TimerInstant, advance, pause, resume};

    tokio::time::timeout(WAIT, async {
        let window = Duration::from_secs(2);
        let rig = Rig::with(Limits {
            notice_quiet: window,
            notice_cap: window * 3,
            ..quiet()
        })
        .await;
        enable_cutover(&rig).await;
        let parent = rig.root().await;
        let inner = rig.inner();
        let mut sub = rig
            .kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .unwrap();

        let first = rig.root().await;
        let second = rig.root().await;
        commit_test_report(inner, parent, first).await;
        commit_test_report(inner, parent, second).await;
        pause();
        let start = TimerInstant::now();
        let old_deadline = start + window;
        let (armed, wait) = inner.gates.timer_wait.arm(parent);
        rig.report(parent, first);
        inner.arm_notice(parent);
        armed.await.unwrap();
        wait.send(()).unwrap();

        let (expired, check) = inner.gates.timer_claim.arm(parent);
        let (rearmed, wait) = inner.gates.timer_wait.arm(parent);
        advance(window).await;
        expired.await.unwrap();
        let old_wake = TimerInstant::now();
        assert!(old_wake >= old_deadline);
        assert_eq!(
            inner.state.lock().notices[&parent].deadline(window, window * 3),
            old_deadline.into_std()
        );
        let new_deadline = old_wake + window;
        rig.report(parent, second);
        inner.arm_notice(parent);
        check.send(()).unwrap();
        tokio::time::timeout(window / 2, rearmed)
            .await
            .expect("the timer waits again when the batch has a later deadline")
            .unwrap();
        assert_eq!(rig.queued(parent), [first, second]);

        let (sending, send) = inner.gates.send.arm(parent);
        wait.send(()).unwrap();
        tokio::time::timeout(window * 2, sending)
            .await
            .expect("the same timer delivers the extended batch")
            .unwrap();
        let now = TimerInstant::now();
        assert!((new_deadline..=new_deadline + Duration::from_millis(2)).contains(&now));
        assert_eq!(rig.queued(parent), []);
        resume();
        send.send(()).unwrap();
        let first_label = first.to_string();
        let second_label = second.to_string();
        restart_event(&mut sub, |body| {
            matches!(body, EventBody::Session { event, .. } if event.session == parent &&
                matches!(&event.kind, EventKind::ItemUpserted { item } if
                    matches!(&item.body, ItemBody::Message { role: Role::User, content } if
                        content.iter().any(|block|
                        matches!(block, ContentBlock::Text { text } if
                            text.contains(&first_label) && text.contains(&second_label))))))
        })
        .await;
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_stopped_held_only_batch_has_no_timer() {
    use fleet_store::broker_delivery::cutover;

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        let child = rig.root().await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        inner
            .delivery
            .set(cutover::activate_store(store).await.unwrap())
            .unwrap();
        rig.kernel.sessions.stop(parent).await.unwrap();
        let report = commit_test_report(inner, parent, child).await;
        rig.report(parent, child);
        inner
            .state
            .lock()
            .notices
            .get_mut(&parent)
            .unwrap()
            .hold_all();
        inner.arm_notice(parent);
        assert!(inner.state.lock().notices[&parent].timer.is_none());
        assert!(accepted_test_report(store, report).await.is_none());

        let turn = rig.send(parent, "read the held report").await;
        let accepted = accepted_test_report(store, report).await.unwrap();
        assert_eq!(accepted.reports, [report]);
        assert_eq!(accepted.target.turn, turn);
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_retiring_notice_batch_cancels_its_sleep() {
    use fleet_store::broker_delivery::cutover;

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        let child = rig.root().await;
        let inner = rig.inner();
        inner
            .delivery
            .set(cutover::activate_store(&inner.deps.store).await.unwrap())
            .unwrap();
        commit_test_report(inner, parent, child).await;
        let (sleeping, release) = inner.gates.timer_wait.arm(parent);
        let (exited, _unused_release) = inner.gates.timer_exited.arm(parent);
        rig.report(parent, child);
        inner.arm_notice(parent);
        sleeping.await.unwrap();
        let cancellation = inner.state.lock().notices[&parent].timer.clone().unwrap();
        release.send(()).unwrap();

        rig.kernel.sessions.stop(parent).await.unwrap();
        assert!(cancellation.is_cancelled());
        assert!(!inner.state.lock().notices.contains_key(&parent));
        tokio::time::timeout(WAIT / 3, exited)
            .await
            .expect("the retired sleeper exits without reaching its old deadline")
            .unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_notice_handoff_does_not_describe_the_next_batch_as_delivered() {
    use fleet_core::event::EventKind;
    use fleet_protocol::event::{EventBody, SubscriptionFilter};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        let inner = rig.inner();
        let first = SessionId::new();
        let second = SessionId::new();
        rig.set_notice_quiet(0).await;
        let mut sub = rig
            .kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .unwrap();
        let (sending, send) = inner.gates.send.arm(parent);
        rig.report(parent, first);
        inner.arm_notice(parent);
        sending.await.unwrap();

        rig.set_notice_quiet(60_000).await;
        rig.report(parent, second);
        inner.arm_notice(parent);
        send.send(()).unwrap();
        let first = first.to_string();
        restart_event(&mut sub, |body| {
            let EventBody::Session { event, .. } = body else {
                return false;
            };
            if event.session != parent {
                return false;
            }
            if let EventKind::ItemUpserted { item } = &event.kind
                && let ItemBody::Message { role: Role::User, content, .. } = &item.body
                && content.iter().any(|block| matches!(block, ContentBlock::Text { text } if text.contains(&first)))
            {
                assert!(!content.iter().any(|block| matches!(block, ContentBlock::Text { text } if text.contains("you have every report"))));
                return true;
            }
            false
        })
        .await;
        assert_eq!(rig.queued(parent), vec![second]);
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn notice_overdue_lookup_failure_preserves_the_page_and_live_evidence() {
    let report = OverdueReport::parked().await;
    let rig = &report.rig;
    report.drop_report().await;
    let other = rig
        .delegate(report.root, "fake:chunks=1,steer=1", "!wait-drop")
        .await;
    rig.report(other, SessionId::new());
    report.clock.advance(report.deadline());
    report.assert_overdue().await;

    let inner = rig.inner();
    inner.gates.overdue_lookup.arm(report.receiver);
    let out = rig.tool(report.root, "fleet_delegates", json!({})).await;
    let rows = out["delegates"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    for row in rows {
        assert_eq!(
            row.get("notice_overdue").is_some(),
            row["delegate"] == other.to_string()
        );
    }

    inner.gates.overdue_lookup.arm(report.receiver);
    let page = rig
        .kernel
        .broker
        .list_rows(report.root, PageRequest::default())
        .await
        .unwrap();
    assert_eq!(page.items.len(), 2);
    for row in page.items {
        assert_eq!(row.notice_overdue.is_some(), row.delegation.child == other);
    }
    report.assert_overdue().await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn notice_overdue_rebuilds_dropped_evidence_on_parked_reopen() {
    let report = OverdueReport::parked().await;
    let rig = &report.rig;
    report.drop_report().await;
    report.clock.advance(report.deadline());
    report.assert_overdue().await;
    assert_eq!(rig.state(report.receiver).await, SessionState::Parked);

    let (reading, read) = rig.inner().gates.overdue_read.arm(report.receiver);
    let (old_row, ()) = tokio::join!(report.row(), async {
        reading.await.unwrap();
        rig.resume(report.receiver).await;
        assert!(
            rig.queued(report.receiver).is_empty(),
            "diagnostic recovery must not queue a notice"
        );
        let row = report.row().await;
        assert_eq!(row["generation"], 1);
        assert!(
            row.get("notice_overdue").is_none(),
            "the old quiet deadline must not survive a parked reopen"
        );
        report.clock.advance(rig.limits.notice_cap);
        read.send(()).unwrap();
    });
    assert!(
        old_row.get("notice_overdue").is_none(),
        "a read from the old life cannot satisfy the new watch"
    );
    report.assert_overdue().await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn notice_overdue_dropped_read_cannot_outlive_acceptance() {
    assert_acceptance_fences_dropped_read(false).await;
}

#[tokio::test]
async fn notice_overdue_recovery_read_cannot_outlive_acceptance() {
    assert_acceptance_fences_dropped_read(true).await;
}

async fn assert_acceptance_fences_dropped_read(reopen: bool) {
    let report = OverdueReport::parked().await;
    let rig = &report.rig;
    let inner = rig.inner();
    let child = report.child;
    report.drop_report().await;
    if reopen {
        rig.resume(report.receiver).await;
        report.clock.advance(rig.limits.notice_cap);
    }
    report.clock.advance(report.deadline());
    report.assert_overdue().await;

    let (reading, read) = inner.gates.overdue_read.arm(report.receiver);
    let (marking, mark) = inner.persist.before_notified.arm(child);
    let (row, ()) = tokio::join!(report.row(), async {
        reading.await.unwrap();
        rig.report(report.receiver, child);
        report.prepare_claim().commit();
        marking.await.unwrap();
        let stored = inner
            .deps
            .store
            .read(move |conn| fleet_store::delegations::get(conn, child))
            .await
            .unwrap()
            .unwrap();
        assert!(!stored.notified);
        read.send(()).unwrap();
    });
    assert!(
        row.get("notice_overdue").is_none(),
        "the exact watch was cleared after the store read"
    );
    mark.send(()).unwrap();
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn notice_overdue_keeps_its_age_on_regular_claim_undo() {
    let report = OverdueReport::new().await;
    let rig = &report.rig;
    report.clock.advance(report.deadline());
    let claim = report.prepare_claim();
    assert_eq!(rig.queued(report.receiver), [] as [SessionId; 0]);
    report.assert_overdue().await;

    let fresh = SessionId::new();
    rig.report(report.receiver, fresh);
    let (listing, list) = rig.inner().gates.overdue.arm(report.receiver);
    let (row, ()) = tokio::join!(report.row(), async {
        listing.await.unwrap();
        claim.undo();
        assert_eq!(rig.queued(report.receiver), [report.child, fresh]);
        list.send(()).unwrap();
    });
    assert!(
        row.get("notice_overdue").is_some(),
        "undo keeps the old deadline"
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn notice_overdue_keeps_its_age_when_the_steered_turn_ends_without_an_echo() {
    use fleet_protocol::event::{EventBody, SubscriptionFilter};

    let report = OverdueReport::new().await;
    let rig = &report.rig;
    let receiver = report.receiver;
    report.clock.advance(report.deadline());
    let mut sub = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let (ending, end) = rig.inner().gates.turn.arm(receiver);
    assert_eq!(
        rig.inner().deliver_now(receiver).await,
        Some(Delivery::Delivered)
    );
    ending.await.unwrap();
    assert_eq!(rig.queued(receiver), [] as [SessionId; 0]);
    report.assert_overdue().await;

    let fresh = SessionId::new();
    rig.report(receiver, fresh);
    end.send(()).unwrap();
    restart_event(&mut sub, |body| matches!(body,
        EventBody::DelegationUpserted(rec) if rec.child == receiver && rec.phase == DelegationPhase::Idle
    )).await;
    assert_eq!(rig.queued(receiver), [report.child, fresh]);
    report.assert_overdue().await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn notice_overdue_current_cap_beats_quiet_for_an_in_flight_report() {
    let report = OverdueReport::new().await;
    report.stage_steer();
    let cap = Duration::from_mins(10);
    report.set_cap(cap).await;
    report
        .clock
        .advance((cap + Duration::from_mins(5)).saturating_sub(Duration::from_millis(1)));
    assert!(report.row().await.get("notice_overdue").is_none());
    report.clock.advance(Duration::from_millis(1));
    report.assert_overdue().await;
    report.rig.kernel.shutdown().await;
}

#[tokio::test]
async fn notice_overdue_disappears_on_acceptance_at_expiry() {
    for accept_first in [false, true] {
        let report = OverdueReport::new().await;
        let text = report.stage_steer();
        report.clock.advance(report.deadline());
        let inner = report.rig.inner();
        if accept_first {
            let (reached, release) = report.rig.inner().gates.overdue.arm(report.receiver);
            let (row, ()) = tokio::join!(report.row(), async {
                reached.await.unwrap();
                inner.user_echoed(report.receiver, text);
                release.send(()).unwrap();
            });
            assert!(row.get("notice_overdue").is_none());
        } else {
            report.assert_overdue().await;
            inner.user_echoed(report.receiver, text);
        }
        assert!(report.row().await.get("notice_overdue").is_none());
        assert!(
            record(&report.rig, report.receiver, report.child)
                .await
                .notified
        );
        report.rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn notice_overdue_does_not_follow_a_retired_receiving_life() {
    use fleet_protocol::event::{EventBody, SubscriptionFilter};

    let report = OverdueReport::new().await;
    let rig = &report.rig;
    let receiver = report.receiver;
    report
        .clock
        .advance(rig.limits.notice_cap + Duration::from_mins(5) + Duration::from_secs(1));
    report.assert_overdue().await;
    let mut sub = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let (reached, release) = rig.inner().gates.overdue.arm(receiver);
    let (row, ()) = tokio::join!(report.row(), async {
        reached.await.unwrap();
        rig.kernel.sessions.stop(receiver).await.unwrap();
        restart_event(&mut sub, |body| matches!(body,
            EventBody::DelegationUpserted(rec) if rec.child == receiver && rec.status.is_terminal()
        )).await;
        assert!(report.row().await.get("notice_overdue").is_none());
        rig.resume(receiver).await;
        report.queue_receiver_followup().await;
        report.assert_overdue().await;
        release.send(()).unwrap();
    });
    assert_eq!(row["generation"], 1);
    assert!(
        row.get("notice_overdue").is_none(),
        "stale receiving generation"
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn notice_overdue_does_not_follow_an_interrupted_receivers_claim() {
    use fleet_protocol::event::{EventBody, SubscriptionFilter};

    let report = OverdueReport::new().await;
    let rig = &report.rig;
    let receiver = report.receiver;
    let inner = rig.inner();
    report.clock.advance(report.deadline());
    let claim = report.prepare_claim();
    let life = inner.state.lock().notices[&receiver].life;
    report.assert_overdue().await;

    let mut sub = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    rig.kernel.sessions.interrupt(receiver).await.unwrap();
    restart_event(&mut sub, |body| matches!(body,
        EventBody::DelegationUpserted(rec) if rec.child == receiver && rec.status == DelegationStatus::Stopped
    )).await;
    assert_eq!(
        record(rig, report.root, receiver).await.reason.as_deref(),
        Some("interrupted")
    );
    report.queue_receiver_followup().await;
    {
        let state = inner.state.lock();
        assert_eq!(state.notices[&receiver].life, life);
        assert!(
            state.notices[&receiver].delivering,
            "the old claim is still in flight"
        );
    }
    let row = report.row().await;
    assert_eq!(row["generation"], 2);
    assert!(
        row.get("notice_overdue").is_none(),
        "the old claim is not evidence for the new generation"
    );

    rig.report(receiver, SessionId::new());
    report.clock.advance(report.deadline());
    report.assert_overdue().await;
    claim.undo();
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn notice_overdue_reopen_page_cannot_restore_an_accepted_old_life_claim() {
    let report = OverdueReport::parked().await;
    let rig = &report.rig;
    let inner = rig.inner();
    let receiver = report.receiver;
    let child = report.child;
    report
        .clock
        .advance(rig.limits.notice_cap + report.deadline());
    let claim = report.prepare_claim();
    let life = inner.state.lock().notices[&receiver].life;
    report.assert_overdue().await;

    let fresh = SessionId::new();
    report.add_report(fresh).await;
    let (reading, apply) = inner.gates.load_read.arm(receiver);
    let (marking, mark) = inner.persist.before_notified.arm(child);
    tokio::join!(rig.resume(receiver), async {
        reading.await.unwrap();
        assert_ne!(inner.state.lock().notices[&receiver].life, life);
        claim.commit();
        marking.await.unwrap();
        let unread = inner
            .deps
            .store
            .read(move |conn| fleet_store::delegations::get(conn, child))
            .await
            .unwrap()
            .unwrap();
        assert!(!unread.notified);
        apply.send(()).unwrap();
    });
    mark.send(()).unwrap();
    assert!(
        report.row().await.get("notice_overdue").is_none(),
        "the stale reopen page must not restore the accepted report"
    );
    assert_eq!(rig.queued(receiver), [fresh]);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn notice_overdue_recomputes_from_unread_results_on_restart() {
    let mut report = OverdueReport::new().await;
    let deadline = report.rig.limits.notice_cap + Duration::from_mins(5);
    report
        .clock
        .advance(deadline.saturating_sub(Duration::from_millis(1)));
    report.assert_overdue().await;
    report
        .rig
        .restart_on_clock(Some(Arc::clone(&report.clock)))
        .await;
    report.rig.resume(report.root).await;
    assert!(
        report.row().await.get("notice_overdue").is_none(),
        "no active receiving run"
    );
    report.rig.resume(report.receiver).await;
    report.queue_receiver_followup().await;
    assert!(
        report.row().await.get("notice_overdue").is_none(),
        "recovered reports use the cap"
    );
    report.set_cap(Duration::from_mins(10)).await;
    assert!(
        report.row().await.get("notice_overdue").is_some(),
        "the original unread result supplies the recovered deadline"
    );
    report.rig.kernel.shutdown().await;
}

#[tokio::test]
async fn notice_overdue_does_not_change_capacity_admission() {
    let report = OverdueReport::new().await;
    let before = {
        let mut state = report.rig.inner().state.lock();
        state.notices.get_mut(&report.receiver).unwrap().hold_all();
        let run = state.runs.get_mut(&report.receiver).unwrap();
        run.rec.phase = DelegationPhase::Queued;
        run.rec.waiting_on = Some(fleet_core::model::DelegationWait::LiveSessions);
        run.live_ticket = Some(42);
        (
            run.rec.clone(),
            run.live_ticket,
            run.reservation.as_ref().map(SlotReservation::id),
        )
    };
    assert!(
        before.2.is_some(),
        "the receiver holds its slot while queued"
    );
    report.clock.advance(report.deadline());
    report.assert_overdue().await;
    assert_eq!(report.rig.queued(report.receiver), vec![report.child]);
    {
        let state = report.rig.inner().state.lock();
        let run = &state.runs[&report.receiver];
        assert_eq!(
            (
                &run.rec,
                run.live_ticket,
                run.reservation.as_ref().map(SlotReservation::id)
            ),
            (&before.0, before.1, before.2)
        );
    }
    report.rig.kernel.shutdown().await;
}

/// A delegate that finished and was parked, a `fleet_delegate_message` to it
/// held right after it read the delegate's row, and a person's stop of the
/// delegate whose end the broker has handled (with no run to settle).
async fn message_held_across_a_stop(
    rig: &Rig,
) -> (
    SessionId,
    SessionId,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<fleet_harness::ToolOutput>,
) {
    let root = rig.root().await;
    let child = rig.long_delegate(root).await;
    rig.finish(root, child).await;
    rig.kernel.sessions.park(child).await.unwrap();

    let (reached, release) = rig.inner().gates.message.arm(child);
    let host = rig.kernel.broker.tool_host(root);
    let call = tokio::spawn(async move {
        host.call(
            ToolCallCtx::default(),
            "fleet_delegate_message",
            json!({"delegate": child, "message": "one more thing"}),
        )
        .await
    });
    reached.await.expect("the message read the row");
    rig.kernel
        .sessions
        .stop(child)
        .await
        .expect("a person stops it");
    wait_for("the end was recorded", || async {
        rig.inner()
            .state
            .lock()
            .ends
            .contains_key(&child)
            .then_some(())
    })
    .await;
    (root, child, release, call)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follow_up_to_a_delegate_stopped_while_the_message_was_read_is_refused() {
    // The message read the delegate as parked; a person stopped it before
    // the message took the lock. The end, recorded under that lock, refuses
    // the message: no run is created that nothing would settle.
    let rig = Rig::new().await;
    let (root, child, release, call) = message_held_across_a_stop(&rig).await;
    let _ = release.send(());
    let out = call.await.unwrap();
    assert!(out.is_error, "{}", out.text);
    assert!(out.text.contains("was stopped"), "{}", out.text);
    assert_eq!(record(&rig, root, child).await.generation, 1);
    let stats = rig.kernel.broker.tree_stats(root);
    assert_eq!((stats.running, stats.active), (0, 0));
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follow_up_whose_end_record_is_gone_still_settles() {
    // The purge path: the end's record expired (or was lost) before the
    // message took the lock, so the run is created; it finds the session
    // ended and no record to settle from. It must not hold its tree's slot
    // and pin its parent for ever: it settles `stopped`.
    let rig = Rig::new().await;
    let (root, child, release, call) = message_held_across_a_stop(&rig).await;
    rig.inner().state.lock().ends.remove(&child);
    let _ = release.send(());
    let out = call.await.unwrap();
    assert!(!out.is_error, "accepted: {}", out.text);

    let d = wait_for("the follow-up's run settled", || async {
        let d = record(&rig, root, child).await;
        (d.generation == 2 && d.status.is_terminal()).then_some(d)
    })
    .await;
    assert_eq!(
        d.status,
        fleet_core::model::DelegationStatus::Stopped,
        "{d:?}"
    );
    wait_for("the slot was given back", || async {
        let stats = rig.kernel.broker.tree_stats(root);
        (stats.running == 0 && stats.active == 0).then_some(())
    })
    .await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delegated_open_checks_the_parents_current_mode() {
    let (rig, parent, child, release) =
        delegate_waiting_to_open(Some(PermissionMode::FullAccess)).await;
    *rig.probe.fail_open.lock() = Some(child);
    narrow_peer(&rig, parent).await;
    release.send(()).unwrap();
    wait_for("settled", || async {
        rig.delegation_settled(parent, child).await.then_some(())
    })
    .await;
    assert_eq!(*rig.probe.fail_open.lock(), Some(child));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_delegate_rechecks_authority_only_before_launch_or_reservation() {
    for committed in [false, true] {
        let (rig, parent) = delegate_open_fixture(None).await;
        *rig.probe.open_floor_change.lock() =
            Some((rig.kernel.deps.credentials.clone(), committed));
        let broker = &rig.kernel.broker;
        let host = broker.tool_host(parent);
        let args = delegate_open_args(None);
        let reply = host
            .call(ToolCallCtx::default(), "fleet_delegate", args)
            .await;
        assert_eq!(
            reply.is_error, committed,
            "committed={committed}: {}",
            reply.text
        );
        if committed {
            let row = broker.list(parent, PageRequest::first(1)).await.unwrap();
            assert!(matches!(
                rig.state(row.items[0].child).await,
                SessionState::Failed { .. }
            ));
        }
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn a_refused_delegate_open_reports_its_reason() {
    let (rig, parent) = delegate_open_fixture(Some(PermissionMode::FullAccess)).await;
    let (reached, release) = rig.kernel.sessions.starting_gate().arm_any();
    let host = rig.kernel.broker.tool_host(parent);
    let args = delegate_open_args(Some(PermissionMode::FullAccess));
    let reply = host.call(ToolCallCtx::default(), "fleet_delegate", args);
    let (reply, child) = tokio::join!(reply, async {
        reached.await.unwrap();
        let child = *rig.inner().state.lock().runs.keys().next().unwrap();
        narrow_peer(&rig, parent).await;
        release.send(()).unwrap();
        child
    });
    assert!(reply.is_error);
    let output = rig
        .tool(parent, "fleet_delegate_output", json!({"delegate": child}))
        .await;
    assert_eq!(output["result_status"], "failed");
    let reason = output["reason"].as_str().unwrap();
    assert!(reason.contains("more than you have now"));
    let delivered = rig.inner().deliver_now(parent).await;
    assert_eq!(delivered, Some(Delivery::Delivered));
    wait_for("notice turn ended", || async {
        rig.kernel.sessions.get(parent).await.unwrap().last_turn
    })
    .await;
    let notice = rig.user_texts(parent).await.concat();
    assert!(notice.contains(&format!("finished: failed ({reason})")));
    rig.kernel.shutdown().await;
}

async fn delegate_open_fixture(mode: Option<PermissionMode>) -> (Rig, SessionId) {
    let rig = Rig::with(Limits {
        max_live_sessions: 2,
        idle_park_after: Duration::from_hours(1),
        ..quiet()
    })
    .await;
    let root = rig
        .root_with_mode(HarnessKind::Fake, "fake:chunks=1", mode)
        .await;
    (rig, root)
}

fn delegate_open_args(mode: Option<PermissionMode>) -> Value {
    json!({"prompt": "work", "agent": LONG, "permission_mode": mode})
}

async fn delegate_waiting_to_open(
    mode: Option<fleet_core::model::PermissionMode>,
) -> (Rig, SessionId, SessionId, tokio::sync::oneshot::Sender<()>) {
    // Two live sessions: the root and a busy blocker. The delegate waits for
    // a live session, then is held right after its row reads `starting`;
    // the parent's stop lands in that window.
    let (rig, root) = delegate_open_fixture(mode).await;
    let blocker = rig.root_with(LONG).await;
    rig.send(blocker, "keep busy").await;
    let out = rig
        .tool(root, "fleet_delegate", delegate_open_args(mode))
        .await;
    assert_eq!(out["waiting_on"], "max_live_sessions", "{out}");
    let child: SessionId = out["delegate"].as_str().unwrap().parse().unwrap();
    let (starting, release) = rig.kernel.sessions.starting_gate().arm(child);
    rig.kernel.sessions.stop(blocker).await.unwrap();
    starting.await.expect("the delegate's session is opening");
    assert!(
        rig.kernel.sessions.get(child).await.is_ok(),
        "its row exists"
    );
    (rig, root, child, release)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stopping_a_delegate_whose_session_is_still_opening_succeeds_and_says_why() {
    let (rig, root, child, release) = delegate_waiting_to_open(None).await;
    let out = rig
        .tool(root, "fleet_delegate_stop", json!({"delegate": child}))
        .await;
    assert_eq!(out["stopped"], true, "{out}");
    assert_eq!(out["was_queued"], false, "it was starting, not waiting");
    let _ = release.send(());

    let d = wait_for("settled", || async {
        let d = record(&rig, root, child).await;
        d.status.is_terminal().then_some(d)
    })
    .await;
    assert_eq!(d.status, fleet_core::model::DelegationStatus::Stopped);
    assert_eq!(d.reason.as_deref(), Some("stopped_by_parent"), "{d:?}");
    rig.wait_state(child, &SessionState::Stopped).await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tab_parked_while_its_report_is_being_sent_is_not_resumed_for_it() {
    // The delivery read the tab as idle and took the report; the tab is
    // parked before the turn is sent (idle parking, an eviction, the
    // last-resort park). The report is held for the person, and the tab is
    // not resumed for it.
    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = rig.long_delegate(root).await;
    rig.finish(root, child).await;

    let (taken, release) = rig.inner().gates.send.arm(root);
    let inner = Arc::clone(rig.inner());
    let send = tokio::spawn(async move { inner.deliver_now(root).await });
    taken.await.expect("the delivery took the report");
    rig.kernel.sessions.park(root).await.unwrap();
    let _ = release.send(());
    assert_eq!(send.await.unwrap(), Some(Delivery::Held));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(rig.state(root).await, SessionState::Parked, "not resumed");

    rig.person_writes(root, "what happened?").await;
    rig.assert_report_leads_the_persons_turn(root, child).await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_that_lands_after_the_launch_checked_still_stops_the_tree() {
    assert_late_tree_stop(false).await;
    assert_late_tree_stop(true).await;
}

async fn assert_late_tree_stop(complete_before_stop: bool) {
    use fleet_core::model::DelegationStatus::{Completed, Stopped};

    // The parent's `fleet_delegate_stop { scope: tree }` lands after the
    // launch found its spawn not cancelled and before the spawn leaves the
    // registry: `run_spawn` stops the session then, with the stop's reason
    // and scope (its own delegate goes too).
    let rig = Rig::new().await;
    let root = rig.root().await;
    let (reached, release) = rig.inner().gates.launched.arm(root);
    let grand = format!(
        "!tool fleet_delegate {}",
        json!({"prompt": "!wait", "agent": "fake:chunks=1,steer=1"})
    );
    let out = rig
        .tool(
            root,
            "fleet_delegate",
            json!({"prompt": format!("{grand}\n!wait"), "agent": LONG}),
        )
        .await;
    let child: SessionId = out["delegate"].as_str().unwrap().parse().unwrap();
    reached.await.expect("the launch is done and checked");
    let grandchild = wait_for("the grandchild was accepted", || async {
        rig.kernel
            .broker
            .list(
                child,
                PageRequest {
                    limit: 10,
                    after: None,
                },
            )
            .await
            .ok()
            .and_then(|p| p.items.first().map(|d| d.child))
    })
    .await;

    let out = rig
        .tool(
            root,
            "fleet_delegate_stop",
            json!({"delegate": child, "scope": "tree"}),
        )
        .await;
    assert_eq!(out["stopped"], true, "{out}");
    let turn = wait_for("the grandchild starts a turn", || async {
        match rig.kernel.sessions.get(grandchild).await.ok()?.state {
            SessionState::Running { turn } => Some(turn),
            _ => None,
        }
    })
    .await;
    if complete_before_stop {
        rig.end_person_send_turn(grandchild, turn).await;
        wait_for(
            "the grandchild settles before the stop is applied",
            || async { (record(&rig, child, grandchild).await.status == Completed).then_some(()) },
        )
        .await;
    }
    let _ = release.send(());

    let d = wait_for("settled", || async {
        let d = record(&rig, root, child).await;
        d.status.is_terminal().then_some(d)
    })
    .await;
    assert_eq!(d.status, Stopped);
    assert_eq!(d.reason.as_deref(), Some("stopped_by_parent"), "{d:?}");
    let g = wait_for("the grandchild settled", || async {
        let g = record(&rig, child, grandchild).await;
        g.status.is_terminal().then_some(g)
    })
    .await;
    let expected = if complete_before_stop {
        (Completed, None)
    } else {
        (Stopped, Some("ancestor_stopped"))
    };
    assert_eq!((g.status, g.reason.as_deref()), expected, "{g:?}");
    rig.wait_state(child, &SessionState::Stopped).await;
    rig.wait_state(grandchild, &SessionState::Stopped).await;
    wait_for("the tree has no active delegates", || async {
        let stats = rig.kernel.broker.tree_stats(root);
        (stats.running == 0 && stats.active == 0 && stats.queued == 0).then_some(())
    })
    .await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_handled_late_does_not_refuse_messages_to_a_delegate_reopened_meanwhile() {
    // The delegate's end is recorded when it is announced, not when the
    // event task gets to it: a person reopens the delegate before the event
    // task handles the stop, and its parent can message it afterwards.
    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = rig.long_delegate(root).await;
    rig.finish(root, child).await;

    let (at_end, release_end) = rig.inner().gates.end.arm(child);
    let (handled, release_handled) = rig.inner().gates.ended.arm(child);
    rig.kernel.sessions.stop(child).await.unwrap();
    at_end.await.expect("the event task holds at the stop");
    assert!(
        rig.inner().state.lock().ends.contains_key(&child),
        "recorded by the hook itself"
    );
    rig.resume(child).await;
    assert!(
        !rig.inner().state.lock().ends.contains_key(&child),
        "cleared by the reopen"
    );
    let _ = release_end.send(());
    handled.await.expect("the late stop was handled");
    let _ = release_handled.send(());
    assert!(!rig.inner().state.lock().ends.contains_key(&child));

    let out = rig
        .tool(
            root,
            "fleet_delegate_message",
            json!({"delegate": child, "message": "and now?"}),
        )
        .await;
    assert_eq!(out["generation"], 2, "{out}");
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_end_matches_the_generation_that_queued_it() {
    use fleet_core::event::EventKind;
    use fleet_protocol::event::{EventBody, SubscriptionFilter};
    use fleet_store::broker_delivery::{GenerationId, GenerationState, cutover, generation};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let root = rig.root().await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        inner.delivery.set(cutover::activate_store(store).await.unwrap()).unwrap();
        let mut sub = rig.kernel.bus().subscribe(SubscriptionFilter::default(), None).unwrap();
        let child = rig.tool(root, "fleet_delegate", json!({
            "agent": "fake:tools=1,approval=1",
            "permission_mode": "ask",
            "prompt": "wait for approval",
        })).await["delegate"].as_str().unwrap().parse().unwrap();
        let waiting_for_approval = |body: &EventBody| {
            matches!(body, EventBody::Session { event, .. } if event.session == child && matches!(event.kind, EventKind::ApprovalRequested { .. }))
        };
        restart_event(&mut sub, waiting_for_approval).await;

        let (old_queued, deliver_old) = inner.gates.end.arm(child);
        let (old_handled, finish_old) = inner.gates.ended.arm(child);
        rig.kernel.sessions.stop(child).await.unwrap();
        old_queued.await.unwrap();
        assert_eq!(inner.state.lock().runs[&child].rec.generation, 1);
        let (published, finish) = inner.gates.settlement_published.arm(child);
        inner.settle_and_follow(child, Outcome::new(DelegationStatus::Stopped, Some("stopped".into())).silent(true));
        published.await.unwrap();
        finish.send(()).unwrap();
        rig.resume(child).await;
        let followup = rig.tool(root, "fleet_delegate_message", json!({"delegate": child, "message": "wait again"})).await;
        assert_eq!(followup["generation"], 2);
        restart_event(&mut sub, waiting_for_approval).await;
        deliver_old.send(()).unwrap();
        old_handled.await.unwrap();
        {
            let st = inner.state.lock();
            let run = &st.runs[&child];
            assert_eq!(run.rec.generation, 2);
            assert!(!run.settlement_pending, "only the current life can settle this run");
            assert_eq!(st.kids_of(root), 1);
        }
        assert!(rig.kernel.sessions.has_slot(child));
        finish_old.send(()).unwrap();

        let (published, finish) = inner.gates.settlement_published.arm(child);
        rig.kernel.sessions.stop(child).await.unwrap();
        published.await.unwrap();
        let key = GenerationId { parent: root, child, generation: 2 };
        let settled = store.read(move |conn| generation(conn, key)).await.unwrap().unwrap();
        assert_eq!(settled.state, GenerationState::Settled);
        assert_eq!(inner.state.lock().kids_of(root), 0);
        finish.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_end_cannot_match_a_replacement_run_with_the_same_generation() {
    use fleet_store::WriteCmd;
    use fleet_store::broker_delivery::{
        Acceptance, EndEvidence, InputConditions, InputTarget, LaunchAdmission, ReopenOwner,
        ReopenUpdate, Write, launch_lineage, owner_snapshot,
    };
    use uuid::Uuid;

    use super::state::Run;
    use crate::sessions::{OwnedEnd, SessionHooks};

    Box::pin(tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let root = rig.root().await;
        enable_cutover(&rig).await;
        let child = SessionId::new();
        let inner = rig.inner();
        let store = &inner.deps.store;
        let write = |command| store.write(WriteCmd::BrokerDelivery(Box::new(command)));
        let owner = || async {
            store
                .read(move |conn| owner_snapshot(conn, child))
                .await
                .unwrap()
                .unwrap()
        };
        let mut record = settled_delegate(root, child);
        record.status = DelegationStatus::Running;
        record.phase = DelegationPhase::Starting;
        record.results.clear();
        let (grant, replacement) = {
            let issuer = inner.reservation_issuer.read();
            let issuer = issuer.as_ref().unwrap();
            (issuer.grant(&record), issuer.grant(&record))
        };
        let lineage = store
            .read(move |conn| launch_lineage(conn, root, root))
            .await
            .unwrap()
            .unwrap();
        let admission = Box::new(LaunchAdmission {
            operation: Uuid::now_v7(),
            record: record.clone(),
            reservation: grant.proof(),
            lineage,
            followups: Arc::default(),
        });
        let mut row = rig.kernel.sessions.get(root).await.unwrap();
        row.id = child;
        row.parent = Some(root);
        row.depth = 1;
        write(Write::IssueLaunch(admission.clone())).await.unwrap();
        write(Write::MaterializeLaunch {
            admission,
            session: Box::new(row),
        })
        .await
        .unwrap();
        let mut original = Run::new(record.clone());
        original.reservation = Some(grant);
        let old_life = original.turn_life;
        inner.ensure_tree(root).await.unwrap();
        {
            let mut state = inner.state.lock();
            state.trees.get_mut(&root).unwrap().running += 1;
            state.insert_run(original);
        }
        let hooks = super::Hooks(Arc::downgrade(inner));
        let end = SessionEnd {
            session: child,
            parent: Some(root),
            state: SessionState::Stopped,
            ancestor: false,
            turn_cut: true,
            owned: None,
            unused: None,
            writer_life: None,
        };
        let (old_queued, deliver_old) = inner.gates.end.arm(child);
        hooks.session_ended(end.clone());
        old_queued.await.unwrap();

        let predecessor = owner().await;
        let successor = replacement.id();
        write(Write::ReplaceUnusedReservation {
            operation: Uuid::now_v7(),
            child,
            expected: predecessor.key,
            replacement: successor,
            proof: replacement.proof(),
        })
        .await
        .unwrap();
        let reserved = owner().await;
        assert_eq!(reserved.key.reservation, Some(successor));
        assert_eq!(reserved.key.generation, predecessor.key.generation);
        assert_eq!(reserved.key.revision, predecessor.key.revision + 1);
        let mut run = Run::new(record);
        assert_ne!(run.turn_life, old_life);
        run.reservation = Some(replacement);
        {
            let mut state = inner.state.lock();
            assert!(state.insert_run(run).is_some());
        }

        write(Write::ReopenOwner(Box::new(ReopenOwner {
            operation: Uuid::now_v7(),
            session: child,
            expected: reserved,
            update: ReopenUpdate::InstallFreshLife,
        })))
        .await
        .unwrap();
        let key = owner().await.key;
        let turn = TurnId::new();
        write(Write::AcceptOwned {
            operation: Uuid::now_v7(),
            owner: key,
            conditions: InputConditions::default(),
            acceptance: Acceptance {
                parent: child,
                target: InputTarget { turn, steer: None },
                input: TurnInput::text("replacement input"),
                reports: Vec::new(),
            },
        })
        .await
        .unwrap();
        let committed = owner().await;
        let proof = OwnedEnd {
            key: committed.key,
            turn: committed.turn.unwrap(),
            evidence: EndEvidence::DefinitelyUnsent(None),
        };
        hooks.session_ended(SessionEnd {
            owned: Some(proof),
            ..end
        });
        let (generation, pending) = {
            let state = inner.state.lock();
            let run = &state.runs[&child];
            (
                run.rec.generation,
                run.pending_end
                    .expect("the replacement's own End is queued"),
            )
        };
        let (handled, release_handled) = inner.gates.ended.arm(child);
        deliver_old.send(()).unwrap();
        handled.await.unwrap();
        {
            let state = inner.state.lock();
            let run = &state.runs[&child];
            assert_eq!(run.rec.generation, generation);
            assert_eq!(
                run.pending_end,
                Some(pending),
                "the old End cannot consume the new End"
            );
            assert!(!run.settlement_pending);
        }

        let (settling, commit) = inner.persist.before_settle.arm(child);
        let (published, finish) = inner.gates.settlement_published.arm(child);
        release_handled.send(()).unwrap();
        settling.await.unwrap();
        {
            let state = inner.state.lock();
            let run = &state.runs[&child];
            assert!(run.pending_end.is_none());
            assert!(run.settlement_pending);
        }
        commit.send(()).unwrap();
        published.await.unwrap();
        assert_stopped_report(&rig, root, child).await;
        finish.send(()).unwrap();
        rig.kernel.shutdown().await;
    }))
    .await
    .unwrap();
}

async fn enable_cutover(rig: &Rig) {
    let inner = rig.inner();
    let import = fleet_store::broker_delivery::cutover::activate_store(&inner.deps.store)
        .await
        .unwrap();
    inner.delivery.set(import).unwrap();
}

async fn assert_stopped_report(rig: &Rig, parent: SessionId, child: SessionId) {
    use fleet_store::broker_delivery::unread;

    let stats = rig.kernel.broker.tree_stats(parent);
    assert_eq!((stats.running, stats.active), (0, 0), "return the old slot");
    assert!(!rig.inner().state.lock().runs.contains_key(&child));
    assert_eq!(
        rig.queued(parent),
        [child],
        "queue the parent's completion notice"
    );
    let reports = rig
        .inner()
        .deps
        .store
        .read(move |conn| unread(conn, parent, None, 2))
        .await
        .unwrap();
    let [report] = reports.as_slice() else {
        panic!("expected exactly one durable completion for the stopped run");
    };
    assert_eq!(report.record.child, child);
    assert_eq!(report.record.generation, 1);
    assert_eq!(report.record.status, DelegationStatus::Stopped);
}

#[tokio::test]
async fn cutover_idle_park_preserves_the_queued_turn_completion() {
    use fleet_store::broker_delivery::unread;

    tokio::time::timeout(WAIT, async {
        let rig = Rig::with(Limits {
            max_live_sessions: 2,
            idle_park_after: Duration::from_hours(1),
            ..quiet()
        })
        .await;
        let parent = rig.root().await;
        enable_cutover(&rig).await;
        let child = rig.delegate(parent, "fake:chunks=1,steer=1", "!wait").await;
        let inner = rig.inner();
        let (turn_queued, consume_turn) = inner.gates.turn.arm(child);
        let (park_consumed, finish_park) = inner.gates.ended.arm(child);
        let (published, finish_settlement) = inner.gates.settlement_published.arm(child);

        rig.kernel
            .sessions
            .steer(child, TurnInput::text("complete the turn"))
            .await
            .unwrap();
        turn_queued.await.unwrap();
        let person = rig.root().await;
        assert!(rig.kernel.sessions.has_slot(person));
        assert_eq!(rig.state(child).await, SessionState::Parked);
        assert!(!rig.kernel.sessions.has_slot(child));
        assert!(!rig.delegation_settled(parent, child).await);

        consume_turn.send(()).unwrap();
        park_consumed.await.unwrap();
        assert!(
            inner
                .state
                .lock()
                .runs
                .get(&child)
                .is_none_or(|run| run.settlement_pending),
            "the idle park must leave the matching turn end in charge of settlement"
        );
        published.await.unwrap();
        assert_eq!(rig.kernel.broker.tree_stats(parent).active, 0);
        assert_eq!(rig.queued(parent), [child]);
        let reports = inner
            .deps
            .store
            .read(move |conn| unread(conn, parent, None, 2))
            .await
            .unwrap();
        let [report] = reports.as_slice() else {
            panic!("expected exactly one durable completion");
        };
        assert_eq!(report.record.child, child);
        assert_eq!(report.record.generation, 1);
        assert_eq!(report.record.status, DelegationStatus::Completed);
        finish_park.send(()).unwrap();
        finish_settlement.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_unowned_end_cannot_return_a_writer_owned_charge() {
    use crate::sessions::{TurnEnd, TurnEndSource};
    use fleet_core::event::TurnOutcome;
    use fleet_store::broker_delivery::owner_snapshot;

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let parent = rig.root().await;
        let child = rig.long_delegate(parent).await;
        let read_owner = || async {
            rig.kernel
                .deps
                .store
                .read(move |conn| owner_snapshot(conn, child))
                .await
                .unwrap()
                .unwrap()
        };
        let owner = read_owner().await;
        assert!(owner.slot_held);
        assert_eq!(rig.kernel.broker.tree_stats(parent).running, 1);
        let end = TurnEnd {
            session: child,
            endpoint: None,
            parent: Some(parent),
            turn: owner.turn.unwrap().turn,
            outcome: TurnOutcome::Completed,
            retry: false,
            source: TurnEndSource::Provider,
            owned: None,
            final_message: None,
            closing: false,
            report_wait_close: false,
            background: false,
        };
        let inner = rig.inner();
        let proofless_stamp = inner.turn_stamp(&end).expect("live turn");
        inner.on_turn_end(end, Some(proofless_stamp)).await;
        assert_eq!(rig.kernel.broker.tree_stats(parent).running, 1);
        assert_eq!(read_owner().await, owner);
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_row_only_reopen_retains_its_revision_if_publication_fails() {
    failed_reopen_keeps_writer_revision(StopScope::Tree).await;
}

#[tokio::test]
async fn cutover_live_reopen_retains_its_revision_if_install_fails() {
    failed_reopen_keeps_writer_revision(StopScope::Session).await;
}

async fn failed_reopen_keeps_writer_revision(scope: StopScope) {
    use fleet_store::broker_delivery::owner_snapshot;

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let parent = rig.root().await;
        let child = rig.long_delegate(parent).await;
        rig.kernel.sessions.stop(child).await.unwrap();
        let store = &rig.kernel.deps.store;
        let read_owner = || async {
            store
                .read(move |conn| owner_snapshot(conn, child))
                .await
                .unwrap()
                .unwrap()
        };
        let before = wait_for("stopped owner", || async {
            let owner = read_owner().await;
            (owner.key.reservation.is_none()).then_some(owner)
        })
        .await;
        let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
        let row_only = matches!(scope, StopScope::Tree);
        db.execute_batch(if row_only {
            "CREATE TRIGGER fail_reopen BEFORE UPDATE OF state ON sessions
             WHEN OLD.state = 'stopped' AND NEW.state = 'parked'
             BEGIN SELECT RAISE(ABORT, 'synthetic row publication refusal'); END;"
        } else {
            "CREATE TRIGGER fail_reopen BEFORE UPDATE OF life_id ON broker_delivery_turn_owners
             WHEN NEW.life_id IS NOT OLD.life_id
             BEGIN SELECT RAISE(ABORT, 'synthetic actor life refusal'); END;"
        })
        .unwrap();
        let result = rig
            .kernel
            .sessions
            .resume(
                &RequestCtx::internal(),
                if row_only { parent } else { child },
                scope,
            )
            .await;
        if row_only {
            assert!(
                result
                    .unwrap()
                    .refused
                    .iter()
                    .any(|row| row.session == child)
            );
        } else {
            assert!(result.is_err());
        }
        let after = read_owner().await;
        assert_eq!(after.key.revision, before.key.revision + 1);
        assert_eq!(after.key.life, before.key.life);
        assert!(!after.reopening);
        db.execute_batch("DROP TRIGGER fail_reopen").unwrap();
        drop(db);
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_row_only_reopen_settles_the_old_run_before_parked() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        enable_cutover(&rig).await;
        let child = rig.long_delegate(parent).await;
        let inner = rig.inner();
        let (end, deliver) = inner.gates.end.arm(child);
        let (ended, finish) = inner.gates.ended.arm(child);
        rig.kernel.sessions.stop(child).await.unwrap();
        end.await.unwrap();

        let (settling, commit) = inner.persist.before_settle.arm(child);
        let ctx = RequestCtx::internal();
        let mut reopen = Box::pin(rig.kernel.sessions.resume(&ctx, parent, StopScope::Tree));
        tokio::select! {
            reached = settling => reached.expect("reopen reached the settlement writer"),
            _ = &mut reopen => panic!("reopen completed before settling the stopped run"),
        }
        assert_eq!(
            rig.kernel.sessions.get(child).await.unwrap().state,
            SessionState::Stopped
        );
        commit.send(()).unwrap();
        let reopened = reopen.await.unwrap();
        assert!(reopened.resumed.contains(&child), "{reopened:?}");
        assert_eq!(
            rig.kernel.sessions.get(child).await.unwrap().state,
            SessionState::Parked
        );
        assert!(!rig.kernel.sessions.has_slot(child));
        assert_stopped_report(&rig, parent, child).await;

        deliver.send(()).unwrap();
        ended.await.unwrap();
        assert_stopped_report(&rig, parent, child).await;
        assert_eq!(
            rig.kernel.sessions.get(child).await.unwrap().state,
            SessionState::Parked
        );
        finish.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_live_reopen_settles_the_stopped_run_with_or_without_a_turn() {
    for with_first_turn in [false, true] {
        tokio::time::timeout(WAIT, async {
            let rig = Rig::new().await;
            let parent = rig.root().await;
            enable_cutover(&rig).await;
            let child = rig.long_delegate(parent).await;
            let inner = rig.inner();
            let (end, deliver) = inner.gates.end.arm(child);
            let (ended, finish) = inner.gates.ended.arm(child);
            rig.kernel.sessions.stop(child).await.unwrap();
            end.await.unwrap();

            if with_first_turn {
                rig.send(child, "the first turn of the reopened session")
                    .await;
            } else {
                rig.resume(child).await;
            }
            assert!(
                rig.kernel.sessions.has_slot(child),
                "the live actor reopened"
            );
            assert_stopped_report(&rig, parent, child).await;

            deliver.send(()).unwrap();
            ended.await.unwrap();
            assert_stopped_report(&rig, parent, child).await;
            assert!(rig.kernel.sessions.has_slot(child));
            finish.send(()).unwrap();
            rig.kernel.shutdown().await;
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn cutover_failed_reopen_leaves_the_queued_end_eligible_to_settle() {
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        enable_cutover(&rig).await;
        let child = rig.long_delegate(parent).await;
        let inner = rig.inner();
        let (end, deliver) = inner.gates.end.arm(child);
        let (ended, release_ended) = inner.gates.ended.arm(child);
        let (published, finish) = inner.gates.settlement_published.arm(child);
        rig.kernel.sessions.stop(child).await.unwrap();
        end.await.unwrap();

        *rig.probe.fail_open.lock() = Some(child);
        let error = rig
            .kernel
            .sessions
            .resume(&RequestCtx::internal(), child, StopScope::Session)
            .await
            .unwrap_err();
        assert!(error.message.contains("open failed in test"), "{error}");
        deliver.send(()).unwrap();
        ended.await.unwrap();
        assert!(
            inner
                .state
                .lock()
                .runs
                .get(&child)
                .is_none_or(|run| run.settlement_pending),
            "neither the failed reopen nor the queued End took settlement ownership"
        );
        release_ended.send(()).unwrap();
        published.await.unwrap();
        assert_stopped_report(&rig, parent, child).await;
        assert!(!rig.kernel.sessions.has_slot(child));
        finish.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_followup_racing_row_only_reopen_preserves_the_stopped_result() {
    use fleet_store::broker_delivery::{GenerationId, GenerationState, generation};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        enable_cutover(&rig).await;
        let child = rig.long_delegate(parent).await;
        let inner = rig.inner();
        let key = GenerationId {
            parent,
            child,
            generation: 1,
        };
        let (read, release_read) = inner.gates.message.arm(child);
        let host = rig.kernel.broker.tool_host(parent);
        let followup = tokio::spawn(async move {
            host.call(
                ToolCallCtx::default(),
                "fleet_delegate_message",
                json!({"delegate": child, "message": "accepted before row reopen"}),
            )
            .await
        });
        read.await.unwrap();
        let (end, deliver) = inner.gates.end.arm(child);
        rig.kernel.sessions.stop(child).await.unwrap();
        end.await.unwrap();

        let (prepared, publish) = inner.gates.load.arm(child);
        let ctx = RequestCtx::internal();
        let mut reopen = Box::pin(rig.kernel.sessions.resume(&ctx, parent, StopScope::Tree));
        tokio::select! {
            reached = prepared => reached.unwrap(),
            _ = &mut reopen => panic!("row reopen bypassed the preparation gate"),
        }
        let (read_stopped, decide) = inner.gates.resume_conflict_read.arm(child);
        release_read.send(()).unwrap();
        let accepted = followup.await.unwrap();
        assert!(!accepted.is_error, "{}", accepted.text);

        inner.settle_stopped_reopen(child).await.unwrap();
        read_stopped.await.unwrap();
        assert_eq!(rig.state(child).await, SessionState::Stopped);
        let (retrying, send) = inner.gates.resume_sending.arm(child);
        let (finished, _release_finished) = inner.gates.resume_finished.arm(child);
        publish.send(()).unwrap();
        let reopened = reopen.await.unwrap();
        assert!(reopened.resumed.contains(&child), "{reopened:?}");
        assert_eq!(rig.state(child).await, SessionState::Parked);
        let (ended, finish) = inner.gates.ended.arm(child);
        deliver.send(()).unwrap();
        ended.await.unwrap();
        let old = inner
            .deps
            .store
            .read(move |conn| generation(conn, key))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(old.state, GenerationState::Settled);
        assert_eq!(old.record.status, DelegationStatus::Stopped);
        finish.send(()).unwrap();
        decide.send(()).unwrap();
        tokio::select! {
            reached = retrying => reached.unwrap(),
            exited = finished => {
                exited.unwrap();
                panic!("the follow-up exited on a stopped row read before the reopen published");
            }
        }
        send.send(()).unwrap();
        wait_for(
            "the accepted follow-up starts once in the next generation",
            || async {
                let rec = record(&rig, parent, child).await;
                let prompts = rig.user_texts(child).await;
                (rec.generation == 2
                    && prompts
                        .iter()
                        .filter(|text| text.contains("accepted before row reopen"))
                        .count()
                        == 1)
                    .then_some(())
            },
        )
        .await;
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_followup_retries_after_two_complete_row_only_reopens() {
    const PROMPT: &str = "follow up across two completed reopens";

    for at_settlement in [false, true] {
        tokio::time::timeout(WAIT, async {
            let (rig, parent, child, send) = cutover_followup_on_stale_stopped_row(PROMPT).await;
            let inner = rig.inner();
            let life = inner.state.lock().runs[&child].turn_life;
            let (read, decide) = if at_settlement {
                inner.gates.resume_terminal_settlement.arm(child)
            } else {
                inner.gates.resume_conflict_read.arm(child)
            };
            send.send(()).unwrap();
            read.await.unwrap();
            for cycle in 0..2 {
                if cycle != 0 {
                    write_stopped_row(&rig, child).await;
                }
                reopen_child_row(&rig, parent, child).await;
                let st = inner.state.lock();
                assert!(!matches!(st.away.get(&child), Some(Away::Reopening(_))));
                assert_eq!(st.runs[&child].turn_life, life);
            }
            let (retry, release_retry) = inner.gates.resume_sending.arm(child);
            let (finished, release_finished) = inner.gates.resume_finished.arm(child);
            decide.send(()).unwrap();
            tokio::select! {
                reached = retry => reached.unwrap(),
                exited = finished => {
                    exited.unwrap();
                    panic!("follow-up settled from a stale stopped row (at settlement: {at_settlement})");
                }
            }
            release_retry.send(()).unwrap();
            release_finished.send(()).unwrap();
            wait_for("the follow-up prompt", || async {
                rig.user_texts(child).await.iter().any(|text| text.contains(PROMPT)).then_some(())
            }).await;
            assert_eq!(record(&rig, parent, child).await.status, DelegationStatus::Running);
            assert_eq!(rig.user_texts(child).await.iter().filter(|text| text.as_str() == PROMPT).count(), 1);
            rig.kernel.shutdown().await;
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn cutover_followup_retries_live_resume_after_a_refused_row_reopen() {
    const PROMPT: &str = "follow up after the live resume";

    tokio::time::timeout(WAIT, async {
        let (rig, parent, child, send) = cutover_followup_on_stale_stopped_row(PROMPT).await;
        let inner = rig.inner();
        let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
        db.execute_batch(
            "CREATE TRIGGER refuse_parked BEFORE UPDATE OF state ON sessions
             WHEN OLD.state = 'stopped' AND NEW.state = 'parked'
             BEGIN SELECT RAISE(ABORT, 'synthetic parked refusal'); END;",
        )
        .unwrap();
        let refused = rig
            .kernel
            .sessions
            .resume(&RequestCtx::internal(), parent, StopScope::Tree)
            .await
            .unwrap();
        assert!(refused.refused.iter().any(|row| row.session == child));
        assert_eq!(rig.state(child).await, SessionState::Stopped);
        db.execute_batch("DROP TRIGGER refuse_parked").unwrap();
        drop(db);

        let (observed_stop, apply_stop) = inner.gates.resume_terminal_settlement.arm(child);
        send.send(()).unwrap();
        observed_stop.await.unwrap();
        let life = inner.state.lock().runs[&child].turn_life;
        rig.resume(child).await;
        assert_eq!(rig.state(child).await, SessionState::Idle);
        assert_eq!(inner.state.lock().runs[&child].turn_life, life);

        let (finished, release_finished) = inner.gates.resume_finished.arm(child);
        apply_stop.send(()).unwrap();
        finished.await.unwrap();
        assert_eq!(
            record(&rig, parent, child).await.status,
            DelegationStatus::Running,
            "the live resume must fence the earlier stopped-row settlement"
        );
        wait_for("the follow-up prompt", || async {
            rig.user_texts(child)
                .await
                .iter()
                .any(|text| text == PROMPT)
                .then_some(())
        })
        .await;
        assert_eq!(
            rig.user_texts(child)
                .await
                .iter()
                .filter(|text| text.as_str() == PROMPT)
                .count(),
            1
        );
        release_finished.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_followup_persistent_receiver_read_error_expires_without_a_reopen() {
    const PROMPT: &str = "follow up with an unreadable receiver";

    tokio::time::timeout(WAIT, async {
        let (rig, parent, child, send) = cutover_followup_on_stale_stopped_row(PROMPT).await;
        let inner = rig.inner();
        assert!(!matches!(
            inner.state.lock().away.get(&child),
            Some(Away::Reopening(_))
        ));
        assert_eq!(rig.kernel.broker.tree_stats(parent).active, 1);
        inner.gates.resume_read_errors.arm(child);
        let (settled, release_settlement) = inner.gates.settlement_published.arm(child);
        send.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), settled)
            .await
            .expect("persistent receiver read errors must expire without a reopen marker")
            .unwrap();
        let rec = record(&rig, parent, child).await;
        assert_eq!((rec.generation, rec.status), (2, DelegationStatus::Failed));
        assert_eq!(
            rec.results.last().unwrap().reason.as_deref(),
            Some("reopen_timeout")
        );
        assert_eq!(rig.kernel.broker.tree_stats(parent).active, 0);
        assert!(
            !rig.user_texts(child)
                .await
                .iter()
                .any(|text| text.contains(PROMPT))
        );
        release_settlement.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_followup_reopen_deadline_settles_without_sending() {
    const PROMPT: &str = "follow up during a stalled reopen";

    capacity_case(false, true).await;
    tokio::time::timeout(WAIT, async {
        let (rig, parent, child, send) = cutover_followup_on_stale_stopped_row(PROMPT).await;
        let inner = rig.inner();
        let (loading, release_load) = inner.gates.load.arm(child);
        let ctx = RequestCtx::internal();
        let mut reopen = Box::pin(rig.kernel.sessions.resume(&ctx, parent, StopScope::Tree));
        tokio::select! {
            reached = loading => reached.unwrap(),
            _ = &mut reopen => panic!("row reopen bypassed the preparation gate"),
        }
        let (waiting, release_wait) = inner.gates.reopening.arm(child);
        let (settled, release_settlement) = inner.gates.settlement_published.arm(child);
        send.send(()).unwrap();
        waiting.await.unwrap();
        release_wait.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), settled)
            .await
            .expect("the follow-up must settle while the reopen is still held")
            .unwrap();
        let rec = record(&rig, parent, child).await;
        assert_eq!((rec.generation, rec.status), (2, DelegationStatus::Failed));
        assert_eq!(
            rec.results.last().unwrap().reason.as_deref(),
            Some("reopen_timeout")
        );
        assert_eq!(rig.kernel.broker.tree_stats(parent).active, 0);
        release_settlement.send(()).unwrap();
        release_load.send(()).unwrap();
        assert!(reopen.await.unwrap().resumed.contains(&child));
        assert!(
            !rig.user_texts(child)
                .await
                .iter()
                .any(|text| text.contains(PROMPT))
        );
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

async fn cutover_followup_on_stale_stopped_row(
    prompt: &str,
) -> (Rig, SessionId, SessionId, tokio::sync::oneshot::Sender<()>) {
    let rig = Rig::new().await;
    let parent = rig.root().await;
    enable_cutover(&rig).await;
    let child = rig.long_delegate(parent).await;
    rig.finish(parent, child).await;
    rig.actor_idle(child).await;
    rig.kernel.sessions.park(child).await.unwrap();
    let (sending, send) = rig.inner().gates.resume_sending.arm(child);
    rig.tool(
        parent,
        "fleet_delegate_message",
        json!({"delegate": child, "message": prompt}),
    )
    .await;
    sending.await.unwrap();
    write_stopped_row(&rig, child).await;
    (rig, parent, child, send)
}

async fn write_stopped_row(rig: &Rig, child: SessionId) {
    let mut session = rig.kernel.sessions.get(child).await.unwrap();
    assert_eq!(session.state, SessionState::Parked);
    session.state = SessionState::Stopped;
    rig.inner()
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(session))
        .await
        .unwrap();
}

async fn reopen_child_row(rig: &Rig, parent: SessionId, child: SessionId) {
    let reopened = rig
        .kernel
        .sessions
        .resume(&RequestCtx::internal(), parent, StopScope::Tree)
        .await
        .unwrap();
    assert!(reopened.resumed.contains(&child), "{reopened:?}");
    assert_eq!(rig.state(child).await, SessionState::Parked);
}

#[tokio::test]
async fn cutover_no_run_followup_snapshot_keeps_the_committed_stopped_history() {
    use fleet_store::broker_delivery::{GenerationId, GenerationState, generation};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let parent = rig.root().await;
        enable_cutover(&rig).await;
        let child = rig.long_delegate(parent).await;
        let inner = rig.inner();
        let (read, release_read) = inner.gates.message.arm(child);
        let host = rig.kernel.broker.tool_host(parent);
        let followup = tokio::spawn(async move {
            host.call(
                ToolCallCtx::default(),
                "fleet_delegate_message",
                json!({"delegate": child, "message": "a fresh generation"}),
            )
            .await
        });
        read.await.unwrap();
        let (settled, release_settlement) = inner.gates.settlement_published.arm(child);
        rig.kernel.sessions.stop(child).await.unwrap();
        settled.await.unwrap();
        release_settlement.send(()).unwrap();
        assert!(
            rig.kernel
                .sessions
                .resume(&RequestCtx::internal(), parent, StopScope::Tree)
                .await
                .unwrap()
                .resumed
                .contains(&child)
        );
        assert_eq!(rig.state(child).await, SessionState::Parked);
        assert!(!inner.state.lock().runs.contains_key(&child));
        let old = GenerationId {
            parent,
            child,
            generation: 1,
        };
        let old = inner
            .deps
            .store
            .read(move |conn| generation(conn, old))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (old.state, old.record.status),
            (GenerationState::Settled, DelegationStatus::Stopped)
        );

        let (sending, release_send) = inner.gates.resume_sending.arm(child);
        release_read.send(()).unwrap();
        let reply = followup.await.unwrap();
        assert!(!reply.is_error, "{}", reply.text);
        sending.await.unwrap();
        inner.persist.flush().await;
        let next = record(&rig, parent, child).await;
        assert_eq!(next.generation, 2);
        assert_eq!(
            next.results, old.record.results,
            "the new run must extend the committed stop history, not the pre-stop snapshot"
        );
        release_send.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_run_ended_settles_after_the_end_marker_clears_with_an_opening_slot() {
    use fleet_store::WriteCmd;
    use fleet_store::broker_delivery::{
        GenerationId, GenerationState, Write, generation, start_owner,
    };

    tokio::time::timeout(
        WAIT,
        Box::pin(async {
            let rig = Rig::new().await;
            enable_cutover(&rig).await;
            let (parent, child, release_read, followup) = message_held_across_a_stop(&rig).await;
            let inner = rig.inner();
            inner.state.lock().ends.remove(&child);

            let (sending, send) = inner.gates.resume_sending.arm(child);
            let (observed_stop, apply_stop) = inner.gates.resume_terminal_settlement.arm(child);
            release_read.send(()).unwrap();
            let accepted = followup.await.unwrap();
            assert!(!accepted.is_error, "{}", accepted.text);
            sending.await.unwrap();
            let (admitted, reservation) = {
                let state = inner.state.lock();
                let run = &state.runs[&child];
                (run.rec.clone(), run.reservation.as_ref().unwrap().proof())
            };
            let key = GenerationId::from(&admitted);
            assert_eq!(key.generation, 2);
            let expected = inner
                .deps
                .store
                .read(move |conn| start_owner(conn, key, parent, None))
                .await
                .unwrap()
                .unwrap();
            inner
                .deps
                .store
                .write(WriteCmd::BrokerDelivery(Box::new(Write::StartOwned {
                    operation: uuid::Uuid::now_v7(),
                    record: admitted,
                    reservation_id: reservation.live_id_for(child).unwrap(),
                    reservation,
                    expected,
                })))
                .await
                .unwrap();
            send.send(()).unwrap();
            observed_stop.await.unwrap();
            assert!(!rig.kernel.sessions.has_slot(child));

            let (opening, release_open) = inner.gates.reopen_before_begin.arm(child);
            let (published, release_published) = inner.gates.settlement_published.arm(child);
            let kernel = Arc::clone(&rig.kernel);
            let reopen = tokio::spawn(async move {
                let authority = crate::reach::CallerAuthority {
                    floor: None,
                    tree: Vec::new(),
                    process: None,
                    own: crate::reach::OwnSessions::default(),
                };
                kernel
                    .sessions
                    .resume_with_authority(
                        &RequestCtx::internal(),
                        child,
                        StopScope::Session,
                        &authority,
                    )
                    .await
            });
            opening.await.unwrap();
            assert!(rig.kernel.sessions.has_slot(child));
            assert!(!matches!(
                inner.state.lock().away.get(&child),
                Some(Away::Reopening(_))
            ));
            let barrier = SessionId::new();
            let (drained, release_barrier) = inner.gates.end.arm(barrier);
            let end = stopped(barrier);
            let scope = inner.left(&end, false);
            inner
                .events
                .send(super::HookEvent::End {
                    event: end,
                    scope,
                    shutting_down: false,
                })
                .unwrap();
            apply_stop.send(()).unwrap();
            drained.await.unwrap();
            assert!(
                inner
                    .state
                    .lock()
                    .runs
                    .get(&child)
                    .is_none_or(|run| run.settlement_pending),
                "RunEnded lost the stopped result because an opening slot looked like a pending End"
            );
            published.await.unwrap();
            let stored = inner
                .deps
                .store
                .read(move |conn| generation(conn, key))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                (stored.state, stored.record.status),
                (GenerationState::Settled, DelegationStatus::Stopped)
            );
            assert_eq!(
                (
                    rig.kernel.broker.tree_stats(parent).running,
                    inner.state.lock().kids_of(parent)
                ),
                (0, 0)
            );
            release_barrier.send(()).unwrap();
            release_published.send(()).unwrap();
            release_open.send(()).unwrap();
            reopen.await.unwrap().unwrap();
            rig.kernel.shutdown().await;
        }),
    )
    .await
    .unwrap();
}

struct BusyFollowup {
    parent: SessionId,
    child: SessionId,
    provider: TurnId,
    owner: fleet_store::broker_delivery::InputOwner,
    decide: tokio::sync::oneshot::Sender<()>,
}

async fn busy_followup_at_conflict_read(rig: &Rig, prompt: &str, fail_read: bool) -> BusyFollowup {
    use fleet_core::event::{EventKind, Provenance};
    use fleet_store::WriteCmd;
    use fleet_store::broker_delivery::{GenerationId, Write, owner_snapshot, start_owner};

    let parent = rig.root().await;
    enable_cutover(rig).await;
    let child = rig.long_delegate(parent).await;
    rig.finish(parent, child).await;
    rig.wait_state(child, &SessionState::Idle).await;
    rig.actor_idle(child).await;
    let inner = rig.inner();
    let (sending, send) = inner.gates.resume_sending.arm(child);
    let (read, decide) = inner.gates.resume_conflict_read.arm(child);
    let accepted = rig
        .tool(
            parent,
            "fleet_delegate_message",
            json!({"delegate": child, "message": prompt}),
        )
        .await;
    assert_eq!(accepted["generation"], 2);
    sending.await.unwrap();
    let (admitted, reservation) = {
        let state = inner.state.lock();
        let run = &state.runs[&child];
        (run.rec.clone(), run.reservation.as_ref().unwrap().proof())
    };
    let key = GenerationId::from(&admitted);
    let root = admitted.root;
    let life = inner.sessions.writer_life(child);
    assert!(life.is_some(), "the fixture uses a writer-owned actor");
    let store = &inner.deps.store;
    let expected = store
        .read(move |conn| start_owner(conn, key, root, life))
        .await
        .unwrap()
        .unwrap();
    let reservation_id = reservation.live_id_for(child).unwrap();
    store
        .write(WriteCmd::BrokerDelivery(Box::new(Write::StartOwned {
            operation: uuid::Uuid::now_v7(),
            record: admitted,
            reservation,
            reservation_id,
            expected,
        })))
        .await
        .unwrap();
    let provider = TurnId::new();
    rig.probe
        .sink(child)
        .emit(EventKind::TurnStarted {
            turn: provider,
            provenance: Provenance::Human,
        })
        .await
        .unwrap();
    rig.finish_start_batch(child, provider).await;
    let owner = store
        .read(move |conn| owner_snapshot(conn, child))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(owner.key.reservation, Some(reservation_id));
    assert_eq!(owner.provider_fence, Some(provider.as_uuid()));
    assert!(owner.turn.is_none());
    let finished = if fail_read {
        inner.gates.resume_read_error.arm(child);
        let (finished, _) = inner.gates.resume_finished.arm(child);
        Some(finished)
    } else {
        None
    };
    send.send(()).unwrap();
    if let Some(finished) = finished {
        tokio::select! {
            reached = read => reached.unwrap(),
            _ = finished => panic!("a transient read error must not retire the accepted follow-up"),
        }
    } else {
        read.await.unwrap();
    }
    assert_eq!(
        rig.state(child).await,
        SessionState::Running { turn: provider }
    );
    BusyFollowup {
        parent,
        child,
        provider,
        owner: owner.key,
        decide,
    }
}

#[tokio::test]
async fn cutover_busy_conflict_during_settlement_holds_the_accepted_followup() {
    assert_busy_conflict_holds_followup(false).await;
}

#[tokio::test]
async fn cutover_busy_conflict_retries_a_read_without_resending_the_followup() {
    assert_busy_conflict_holds_followup(true).await;
}

async fn assert_busy_conflict_holds_followup(fail_read: bool) {
    use fleet_core::event::{EventKind, TurnOutcome};
    use fleet_store::broker_delivery::{GenerationId, GenerationState, generation};

    tokio::time::timeout(
        WAIT,
        Box::pin(async {
            let rig = Rig::new().await;
            let prompt = "hold the accepted follow-up";
            let BusyFollowup {
                parent,
                child,
                provider,
                owner,
                decide,
            } = busy_followup_at_conflict_read(&rig, prompt, fail_read).await;
            let inner = rig.inner();
            let (settling, commit) = inner.persist.before_settle.arm(child);
            let (published, release_published) = inner.gates.settlement_published.arm(child);
            let (finished, release_finished) = inner.gates.resume_finished.arm(child);
            inner.cancel_unused_reservation(
                &mut inner.state.lock(),
                child,
                Outcome::new(
                    DelegationStatus::Stopped,
                    Some("cancelled_before_submission".into()),
                ),
                owner,
            );
            settling.await.unwrap();
            decide.send(()).unwrap();
            finished.await.unwrap();
            {
                let state = inner.state.lock();
                let run = &state.runs[&child];
                assert!(run.settlement_pending);
                assert!(
                    run.queued_followup
                        .as_ref()
                        .is_some_and(|(_, text, _)| text.as_str() == prompt)
                );
            }
            release_finished.send(()).unwrap();
            rig.probe
                .sink(child)
                .emit(EventKind::TurnEnded {
                    turn: provider,
                    outcome: TurnOutcome::Interrupted,
                    usage: None,
                })
                .await
                .unwrap();
            rig.wait_state(child, &SessionState::Idle).await;
            rig.actor_idle(child).await;
            commit.send(()).unwrap();
            published.await.unwrap();
            release_published.send(()).unwrap();
            let old = GenerationId {
                parent,
                child,
                generation: 2,
            };
            let stored = inner
                .deps
                .store
                .read(move |conn| generation(conn, old))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                (stored.state, stored.record.status),
                (GenerationState::Settled, DelegationStatus::Stopped)
            );
            wait_for("the held follow-up starts exactly once", || async {
                let rec = record(&rig, parent, child).await;
                let prompts = rig.user_texts(child).await;
                (rec.generation == 3
                    && prompts.iter().filter(|text| text.contains(prompt)).count() == 1)
                    .then_some(())
            })
            .await;
            rig.kernel.shutdown().await;
        }),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_settled_followup_does_not_retry_or_send_after_reopen() {
    use fleet_store::broker_delivery::{GenerationId, GenerationState, generation};

    tokio::time::timeout(
        WAIT,
        Box::pin(async {
            let rig = Rig::new().await;
            let prompt = "do not retry this settled follow-up";
            let BusyFollowup {
                parent,
                child,
                decide,
                ..
            } = busy_followup_at_conflict_read(&rig, prompt, false).await;
            let inner = rig.inner();
            let (published, release_published) = inner.gates.settlement_published.arm(child);
            rig.kernel.sessions.stop(child).await.unwrap();
            published.await.unwrap();
            assert!(!inner.state.lock().runs.contains_key(&child));
            let key = GenerationId {
                parent,
                child,
                generation: 2,
            };
            let stopped = inner
                .deps
                .store
                .read(move |conn| generation(conn, key))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                (stopped.state, stopped.record.status),
                (GenerationState::Settled, DelegationStatus::Stopped)
            );
            release_published.send(()).unwrap();

            let (loading, release_load) = inner.gates.load.arm(child);
            let kernel = Arc::clone(&rig.kernel);
            let reopen = tokio::spawn(async move {
                kernel
                    .sessions
                    .resume(&RequestCtx::internal(), child, StopScope::Session)
                    .await
            });
            loading.await.unwrap();
            let (retry, release_retry) = inner.gates.resume_sending.arm(child);
            let (finished, release_finished) = inner.gates.resume_finished.arm(child);
            decide.send(()).unwrap();
            tokio::select! {
                reached = retry => {
                    reached.unwrap();
                    release_retry.send(()).unwrap();
                    panic!("the settled follow-up retried into a new life");
                }
                reached = finished => reached.unwrap(),
            }
            release_finished.send(()).unwrap();
            release_load.send(()).unwrap();
            reopen.await.unwrap().unwrap();
            assert!(
                !rig.user_texts(child)
                    .await
                    .iter()
                    .any(|text| text.contains(prompt))
            );
            let after_reopen = inner
                .deps
                .store
                .read(move |conn| generation(conn, key))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(after_reopen, stopped);
            rig.kernel.shutdown().await;
        }),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_that_finds_every_starting_slot_taken_is_told_so() {
    // One starting slot, held by a reopen paused right after its row reads
    // `starting`: a person's new session waits out its deadline for the
    // slot and is refused naming the starting slots, not the live ones.
    let rig = Rig::with(Limits {
        max_starting: 1,
        idle_park_after: Duration::from_hours(1),
        ..quiet()
    })
    .await;
    let parked = rig.root().await;
    rig.kernel.sessions.park(parked).await.unwrap();
    let (starting, release) = rig.kernel.sessions.starting_gate().arm(parked);
    let kernel = Arc::clone(&rig.kernel);
    let reopen = tokio::spawn(async move {
        kernel
            .sessions
            .send_turn(&RequestCtx::internal(), parked, TurnInput::text("hi"))
            .await
    });
    starting.await.expect("the reopen holds the starting slot");

    let mut ctx = RequestCtx::internal();
    ctx.meta.deadline_ms = Some(600);
    let req = CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        speed: None,
        mcp_servers: None,
        harness: HarnessRef {
            kind: HarnessKind::Fake,
            agent: Some("fake:chunks=1".into()),
        },
        worktree: Some(rig.worktree),
        cwd: None,
        model: None,
        permission_mode: None,
        endpoint: None,
        title: None,
        no_endpoint: false,
        reasoning_effort: None,
        plugins: None,
        disabled_skills: Vec::new(),
        initial_prompt: None,
    };
    let err = rig.kernel.sessions.create(&ctx, req).await.unwrap_err();
    assert_eq!(
        err.code,
        fleet_protocol::error::ErrorCode::ResourceExhausted
    );
    assert!(
        err.message.contains("all 1 starting slots (max_starting)")
            && !err.message.contains("live sessions"),
        "{}",
        err.message
    );
    let _ = release.send(());
    reopen.await.unwrap().expect("the reopen went on");
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_racing_a_stop_and_a_persons_reopen_reaches_the_reopened_delegate() {
    // Review probe: the message read the delegate as parked; a person stops
    // it (its end recorded, handled with no run) and reopens it (record
    // cleared) before the message takes the lock. The reopen is held after
    // admission, its row still `stopped`. The message's run waits for the
    // reopen instead of taking the old end for its own, and its turn reaches
    // the reopened delegate.
    let rig = Rig::new().await;
    let (root, child, release, call) = message_held_across_a_stop(&rig).await;
    let (opening, release_open) = rig.kernel.sessions.open_gate().arm(child);
    let (waiting, release_waiting) = rig.inner().gates.reopening.arm(child);
    let kernel = Arc::clone(&rig.kernel);
    let reopen = tokio::spawn(async move {
        kernel
            .sessions
            .resume(&RequestCtx::internal(), child, StopScope::Session)
            .await
    });
    opening
        .await
        .expect("the reopen holds its slot, row still stopped");
    assert!(!rig.inner().state.lock().ends.contains_key(&child));
    let _ = release.send(());
    let out = call.await.unwrap();
    assert!(!out.is_error, "accepted: {}", out.text);
    waiting
        .await
        .expect("the follow-up is waiting for the reopen");
    let _ = release_waiting.send(());
    let _ = release_open.send(());
    reopen.await.unwrap().expect("reopened");

    wait_for("the follow-up reached the delegate", || async {
        rig.user_texts(child)
            .await
            .iter()
            .any(|t| t.contains("one more thing"))
            .then_some(())
    })
    .await;
    let d = record(&rig, root, child).await;
    assert_eq!(
        (d.generation, d.status),
        (2, fleet_core::model::DelegationStatus::Running),
        "{d:?}"
    );
    rig.finish(root, child).await;
    let stats = rig.kernel.broker.tree_stats(root);
    assert_eq!((stats.running, stats.active), (0, 0));
    rig.kernel.shutdown().await;
}

/// Authoritative event waits for restart tests: Idle can predate a turn.
async fn restart_event(
    sub: &mut crate::bus::Subscription,
    pred: impl Fn(&fleet_protocol::event::EventBody) -> bool,
) {
    tokio::time::timeout(WAIT, async {
        loop {
            if let Some(crate::bus::Delivery::Event(event)) = sub.next().await
                && pred(&event.body)
            {
                return;
            }
        }
    })
    .await
    .expect("restart event");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_continuations_fold_held_reports_and_delegate_via_new_generation() {
    use fleet_core::event::{EventKind, Provenance};
    use fleet_protocol::event::{EventBody, SubscriptionFilter};

    let mut rig = Rig::new().await;
    let root = rig.root_with("fake:chunks=20,interval_ms=20").await;
    let mut sub = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let first = rig.send(root, "seed native conversation").await;
    restart_event(&mut sub, |b| matches!(b, EventBody::Session { event, .. } if event.session == root && matches!(event.kind, EventKind::TurnEnded { turn, .. } if turn == first))).await;
    let output = rig
        .tool(
            root,
            "fleet_delegate",
            json!({"prompt": "unfinished delegated work", "agent": LONG, "worktree": "inherit"}),
        )
        .await;
    let child: SessionId = output["delegate"].as_str().unwrap().parse().unwrap();
    restart_event(&mut sub, |b| matches!(b, EventBody::Session { event, .. } if event.session == child && matches!(event.kind, EventKind::TurnStarted { .. }))).await;
    let running = rig.send(root, "unfinished parent work").await;
    restart_event(&mut sub, |b| matches!(b, EventBody::Session { event, .. } if event.session == root && matches!(event.kind, EventKind::TurnStarted { turn, .. } if turn == running))).await;
    rig.restart().await;
    let mut sub = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let mut inputs = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let out = rig
        .kernel
        .sessions
        .resume_interrupted(
            &RequestCtx::internal(),
            &rig.kernel.broker,
            vec![root],
            false,
            true,
            false,
        )
        .await
        .unwrap();
    assert_eq!(out.failed, []);
    assert!(out.continued.contains(&root));
    assert!(out.continued.contains(&child));
    for id in [root, child] {
        restart_event(&mut sub, |b| matches!(b, EventBody::Session { event, .. } if event.session == id && matches!(event.kind, EventKind::TurnStarted { provenance: Provenance::System, .. }))).await;
    }
    restart_event(&mut inputs, |body| {
        matches!(body, EventBody::Session { event, .. } if event.session == root
            && matches!(&event.kind, EventKind::ItemUpserted { item }
                if serde_json::to_string(item).unwrap().contains(crate::sessions::RESTART_CONTINUATION)))
    }).await;
    rig.kernel
        .sessions
        .open_snapshot(root, 500, false)
        .await
        .unwrap();
    let texts = rig.user_texts(root).await;
    let continuation = texts
        .iter()
        .find(|text| text.contains(crate::sessions::RESTART_CONTINUATION))
        .unwrap();
    assert!(continuation.contains("[delegate update]"), "{continuation}");
    assert!(continuation.contains(&child.to_string()), "{continuation}");
    rig.inner().persist.flush().await;
    let rec = rig.inner().record(child).await.unwrap().unwrap();
    assert_eq!(rec.generation, 2);
    // Its new run still settles through the ordinary broker, producing the
    // parent's unread completion record.
    rig.kernel.sessions.interrupt(child).await.unwrap();
    restart_event(&mut sub, |b| matches!(b, EventBody::DelegationUpserted(rec) if rec.child == child && rec.generation == 2 && rec.status.is_terminal())).await;
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recovery_open_that_finishes_during_shutdown_keeps_its_interruption() {
    use fleet_core::event::EventKind;
    use fleet_protocol::event::{EventBody, SubscriptionFilter};
    let mut rig = Rig::new().await;
    let root = rig.root().await;
    let mut sub = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let turn = rig.send(root, "seed native conversation").await;
    restart_event(&mut sub, |body| matches!(body, EventBody::Session { event, .. } if event.session == root && matches!(event.kind, EventKind::TurnEnded { turn: id, .. } if id == turn))).await;
    rig.restart().await;
    let (opening, release) = rig.kernel.sessions.open_gate().arm(root);
    let kernel = Arc::clone(&rig.kernel);
    let recovering = tokio::spawn(async move {
        kernel
            .sessions
            .resume_interrupted(
                &RequestCtx::internal(),
                &kernel.broker,
                vec![root],
                false,
                false,
                false,
            )
            .await
    });
    tokio::time::timeout(WAIT, opening).await.unwrap().unwrap();
    rig.kernel.shutdown().await;
    release.send(()).unwrap();
    let outcome = recovering.await.unwrap().unwrap();
    assert_eq!(outcome.resumed, []);
    assert_eq!(outcome.failed.len(), 1);
    let row = rig.kernel.sessions.get(root).await.unwrap();
    assert_eq!(row.state, SessionState::Parked);
    assert!(row.interrupted.is_some());
}

/// A notice is being steered into a parent's native wait (entries taken,
/// steer not sent) when the parent's turn ends. That turn end's delivery
/// finds the steer's claim held; the steer is then refused (no turn runs).
/// The refused delivery tries again, so the report comes as a notice turn
/// instead of waiting for a trigger that already came.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_steer_refused_by_the_turn_end_it_raced_is_delivered_after_it() {
    let rig = Rig::with(Limits {
        notice_quiet: Duration::from_millis(10),
        notice_cap: Duration::from_millis(10),
        idle_park_after: Duration::from_hours(1),
        ..Limits::default()
    })
    .await;
    let root = rig.root_with("fake:chunks=1,steer=1").await;
    let child = rig.long_delegate(root).await;
    let turn = rig.send(root, "!wait").await;
    wait_for("the native wait", || async {
        rig.kernel.sessions.in_native_wait(root).then_some(())
    })
    .await;

    let (taken, release) = rig.inner().gates.send.arm(root);
    rig.finish(root, child).await;
    taken.await.expect("the steer took the report");
    rig.kernel.sessions.interrupt(root).await.unwrap();
    rig.turn_ended(root, turn).await;
    rig.actor_idle(root).await;
    wait_for(
        "the broker asks the held delivery to retry after turn end",
        || async { rig.inner().state.lock().notices[&root].redo.then_some(()) },
    )
    .await;
    let _ = release.send(());

    let texts = wait_for("the notice turn", || async {
        let texts = rig.user_texts(root).await;
        (texts.len() == 2).then_some(texts)
    })
    .await;
    assert!(
        texts[1].contains(&format!("({child}) finished")),
        "{texts:?}"
    );
    rig.kernel.shutdown().await;
}

/// A rig whose root runs `!wait-drop` turns (its native wait takes a steer
/// without echoing it) and whose batching timers never fire by themselves.
async fn steer_rig() -> (Rig, SessionId) {
    let rig = Rig::new().await;
    let root = rig.root_with("fake:chunks=1,steer=1").await;
    (rig, root)
}

#[tokio::test]
async fn cutover_native_wait_commits_the_exact_echo_or_fences_the_report() {
    use fleet_core::event::{EventKind, Notice, Severity};
    use fleet_protocol::event::{EventBody, SubscriptionFilter};
    use fleet_store::broker_delivery::steer;

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let parent = rig.root_with("fake:chunks=1,steer=1").await;
        let child = rig.root().await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        let mut events = rig.kernel.bus().subscribe(SubscriptionFilter::default(), None).unwrap();
        for (prompt, child, echoed) in [("!wait", child, true), ("!wait-drop", rig.root().await, false)] {
            let turn = rig.send(parent, prompt).await;
            restart_event(&mut events, |body| {
                matches!(body, EventBody::Session { event, .. } if event.session == parent &&
                    matches!(&event.kind, EventKind::ItemUpserted { item } if item.turn == Some(turn) &&
                        matches!(&item.body, ItemBody::ToolCall(tool) if tool.name == fleet_core::event::NATIVE_WAIT_TOOL)))
            }).await;
            let report = commit_test_report(inner, parent, child).await;
            rig.report(parent, child);
            assert!(inner.deliver_now(parent).await.is_some());
            restart_event(&mut events, |body| {
                matches!(body, EventBody::Session { event, .. } if event.session == parent &&
                    matches!(event.kind, EventKind::TurnEnded { turn: ended, .. } if ended == turn))
            }).await;

            let accepted = accepted_test_report(store, report).await;
            let unresolved = store.read(move |conn| steer::unresolved(conn, parent, None, 10)).await.unwrap();
            if echoed {
                let accepted = accepted.expect("the exact echo belongs to the original turn");
                assert_eq!(accepted.target.turn, turn);
                assert!(accepted.target.steer.is_some());
                assert_eq!(accepted.reports, [report]);
                assert_eq!(unresolved, []);
            } else {
                assert!(accepted.is_none());
                assert_eq!(unresolved, [report]);
            }
        }

        let mut attempts = rig.probe.gate_report_steers();
        let parent = rig.root_with("fake:chunks=1,steer=1,report_steer_gate=1").await;
        let turn = rig.send_into_wait(parent, "!wait").await;
        let child = rig.root().await;
        let report = commit_test_report(inner, parent, child).await;
        rig.report(parent, child);
        let delivery = tokio::spawn({
            let inner = Arc::clone(inner);
            async move { inner.deliver_now(parent).await }
        });
        let attempt = attempts.recv().await.unwrap();
        assert_eq!(attempt.turn, turn);
        attempt.reply.send(Ok(())).unwrap();
        let sink = rig.probe.sink(parent);
        let wrong = fleet_core::RequestId::new();
        assert_ne!(wrong, attempt.steer);
        sink.send(HarnessEvent::SteerEcho { turn, steer: wrong }).await.unwrap();
        sink.emit(EventKind::Notice { notice: Notice {
            severity: Severity::Info,
            code: "after_mismatched_native_echo".into(),
            message: "native echo processed".into(), limit: None, compaction: None,
        }}).await.unwrap();
        restart_event(&mut events, |body| matches!(body,
            EventBody::Session { event, .. } if event.session == parent &&
                matches!(&event.kind, EventKind::Notice { notice } if notice.code == "after_mismatched_native_echo")))
            .await;
        assert!(accepted_test_report(store, report).await.is_none(), "a wrong steer ID cannot accept the report");
        sink.send(HarnessEvent::SteerEcho { turn, steer: attempt.steer }).await.unwrap();
        assert_eq!(delivery.await.unwrap(), Some(Delivery::Delivered));
        let accepted = accepted_test_report(store, report).await.unwrap();
        assert_eq!((accepted.target.turn, accepted.target.steer), (turn, Some(attempt.steer.as_uuid())));
        assert_eq!(accepted.reports, [report]);
        assert!(attempts.try_recv().is_err());
        rig.kernel.shutdown().await;
    }).await.unwrap();
}

#[tokio::test]
async fn busy_codex_notice_while_fleet_tool_call_is_in_flight() {
    use fleet_core::event::{EventKind, ToolStatus};
    use fleet_protocol::event::{EventBody, SubscriptionFilter};
    use tokio::time::{Instant as TimerInstant, pause, resume};

    tokio::time::timeout(WAIT + Duration::from_mins(2), async {
        let quiet_window = Duration::from_secs(2);
        let rig = Rig::with(Limits {
            notice_quiet: quiet_window,
            notice_cap: Duration::from_mins(2),
            ..quiet()
        }).await;
        enable_cutover(&rig).await;
        let parent = rig.root_with_harness(HarnessKind::Codex, "fake:chunks=1,steer=1").await;
        let inner = rig.inner();
        let first = rig.root().await;
        let later = rig.root().await;
        let first_report = commit_test_report(inner, parent, first).await;
        let later_report = commit_test_report(inner, parent, later).await;
        let mut events = rig.kernel.bus().subscribe(SubscriptionFilter::default(), None).unwrap();
        let (opening, open) = rig.kernel.sessions.starting_gate().arm_any();
        let input = format!("!tool fleet_delegate {}\n!wait", json!({"agent": LONG, "prompt": "child work"}));
        let turn = rig.send(parent, &input).await;
        restart_event(&mut events, |body| {
            matches!(body, EventBody::Session { event, .. } if event.session == parent &&
                matches!(&event.kind, EventKind::ItemUpserted { item } if item.turn == Some(turn) &&
                    matches!(&item.body, ItemBody::ToolCall(tool) if tool.name == "fleet_delegate" && tool.status == ToolStatus::Running)))
        }).await;
        opening.await.expect("the Fleet tool call is blocked on the child open");
        assert!(!rig.kernel.sessions.in_native_wait(parent));

        pause();
        let started = TimerInstant::now();
        let fallback = started + quiet_window + Duration::from_secs(30);
        let (armed, release_timer) = inner.gates.timer_wait.arm(parent);
        rig.report(parent, first);
        inner.arm_notice(parent);
        armed.await.unwrap();
        let (due, check_due) = inner.gates.timer_claim.arm(parent);
        release_timer.send(()).unwrap();
        due.await.unwrap();
        assert!(TimerInstant::now() >= started + quiet_window);
        let (deferred, check_fallback) = inner.gates.timer_wait.arm(parent);
        check_due.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(1), deferred).await
            .expect("the busy Codex batch retains a timed wake").unwrap();
        assert_eq!(rig.queued(parent), [first]);
        rig.report(parent, later);
        resume();
        rig.set_notice_quiet(60_000).await;
        pause();
        let (sending, release_send) = inner.gates.send.arm(parent);
        check_fallback.send(()).unwrap();
        tokio::time::timeout(fallback - TimerInstant::now() + Duration::from_secs(1), sending).await
            .expect("later reports and limit changes cannot postpone the fallback").unwrap();
        assert!((fallback..=fallback + Duration::from_millis(10)).contains(&TimerInstant::now()));
        assert!(!rig.kernel.sessions.in_native_wait(parent));
        resume();
        release_send.send(()).unwrap();
        open.send(()).unwrap();

        restart_event(&mut events, |body| {
            matches!(body, EventBody::Session { event, .. } if event.session == parent &&
                matches!(event.kind, EventKind::TurnEnded { turn: ended, .. } if ended == turn))
        }).await;
        let store = &inner.deps.store;
        let accepted = accepted_test_report(store, first_report).await.unwrap();
        assert_eq!(accepted.target.turn, turn);
        assert_eq!(accepted.reports, [first_report, later_report]);
        let steer_id = accepted.target.steer.unwrap();
        let verdict: (String, String) = store.read(move |conn| {
            Ok(conn.query_row(
                "SELECT method, phase FROM broker_delivery_steers WHERE steer_id = ?1", [steer_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?)
        }).await.unwrap();
        assert_eq!(verdict, ("codex_transport".into(), "accepted".into()));
        rig.kernel.shutdown().await;
    }).await.unwrap();
}

#[tokio::test]
async fn busy_codex_keeps_the_command_and_accepts_a_late_report_once() {
    busy_codex_command("echo").await;
}

#[tokio::test]
async fn busy_codex_requeues_only_unread_reports_after_completion() {
    busy_codex_command("unread").await;
    busy_codex_command("read").await;
}

#[tokio::test]
async fn busy_codex_delivers_once_after_a_slow_release_commit() {
    busy_codex_command("slow").await;
}

#[tokio::test]
async fn busy_codex_keeps_an_interrupted_report_fenced() {
    busy_codex_command("interrupt").await;
}

#[tokio::test]
async fn busy_codex_accepts_an_echo_immediately_before_completion() {
    busy_codex_command("race").await;
}

async fn busy_codex_command(case: &str) {
    use fleet_core::event::{EventKind, Provenance, ToolStatus, TurnOutcome};
    use fleet_store::broker_delivery::{GenerationId, steer};

    tokio::time::timeout(
        WAIT + Duration::from_mins(6),
        Box::pin(async {
            let rig = Rig::new().await;
            let root = rig
                .root_with_harness(HarnessKind::Codex, "fake:chunks=1")
                .await;
            enable_cutover(&rig).await;
            rig.set_notice_quiet(0).await;
            let inner = rig.inner();
            let store = &inner.deps.store;
            let mut steers = rig.probe.gate_report_steers();
            let (transport, mut sends) = tokio::sync::mpsc::unbounded_channel();
            *rig.probe.dispatch.lock() = Some(transport);
            let agent = "fake:steer=1,dispatch_gate=1,local_ack=1,report_steer_gate=1";
            let (parent, turn) = tokio::join!(rig.delegate(root, agent, "run a command"), async {
                let start = retry_dispatch(&mut sends).await;
                start.reply.send(Ok(())).unwrap();
                rig.probe
                    .sink(start.session)
                    .emit(EventKind::TurnStarted {
                        turn: start.turn,
                        provenance: Provenance::Human,
                    })
                    .await
                    .unwrap();
                start.turn
            });
            let sink = rig.probe.sink(parent);
            let mut command = projected_tool(ToolStatus::Running);
            command.turn = Some(turn);
            if let ItemBody::ToolCall(tool) = &mut command.body {
                tool.kind = fleet_core::event::ToolKind::Execute;
            }
            sink.emit(EventKind::ItemUpserted {
                item: command.clone(),
            })
            .await
            .unwrap();
            let finish_child = async || {
                let child = rig.delegate(parent, "fake:chunks=1,steer=1", "!wait").await;
                let SessionState::Running { turn: active } = rig.state(child).await else {
                    panic!("child must have a running turn")
                };
                rig.end_person_send_turn(child, active).await;
                wait_for("child report queued", || async {
                    rig.queued(parent).contains(&child).then_some(())
                })
                .await;
                child
            };
            let child = finish_child().await;
            let report = GenerationId {
                parent,
                child,
                generation: 1,
            };
            advance_retry_time(Duration::from_secs(31)).await;
            let first = steers.recv().await.unwrap();
            assert_eq!(first.turn, turn);
            first.reply.send(Ok(())).unwrap();
            rig.finish_start_batch(parent, turn).await;
            if matches!(case, "read" | "unread") {
                let reader = if case == "read" { parent } else { root };
                let output = rig
                    .tool(reader, "fleet_delegate_output", json!({"delegate": child}))
                    .await;
                assert_eq!(output["result_generation"], 1);
            }
            let later = if matches!(case, "echo" | "unread") {
                Some(finish_child().await)
            } else {
                None
            };
            advance_retry_time(Duration::from_secs(46)).await;
            rig.finish_start_batch(parent, turn).await;
            advance_retry_time(Duration::from_secs(254)).await;
            if inner
                .state
                .lock()
                .runs
                .get(&parent)
                .is_some_and(|run| run.delivery_teardown.is_some())
            {
                rig.wait_state(parent, &SessionState::Parked).await;
            }
            assert_eq!(rig.state(parent).await, SessionState::Running { turn });
            assert!(steers.try_recv().is_err());
            assert!(accepted_test_report(store, report).await.is_none());
            let pending = store
                .read(|conn| steer::pending(conn, None, 10))
                .await
                .unwrap();
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].0.steer, first.steer.as_uuid());
            assert_eq!(pending[0].1, steer::Pending::Submitted);
            if let ItemBody::ToolCall(tool) = &mut command.body {
                tool.status = ToolStatus::Completed;
            }
            sink.emit(EventKind::ItemUpserted { item: command })
                .await
                .unwrap();
            if let Some(second) = later.filter(|_| case == "echo") {
                for _ in 0..2 {
                    sink.send(HarnessEvent::SteerEcho {
                        turn,
                        steer: first.steer,
                    })
                    .await
                    .unwrap();
                }
                let next = steers.recv().await.unwrap();
                assert_eq!(next.turn, turn);
                assert_ne!(next.steer, first.steer);
                next.reply.send(Ok(())).unwrap();
                sink.send(HarnessEvent::SteerEcho {
                    turn,
                    steer: next.steer,
                })
                .await
                .unwrap();
                for (id, steer) in [
                    (report, first.steer),
                    (
                        GenerationId {
                            child: second,
                            ..report
                        },
                        next.steer,
                    ),
                ] {
                    let receipt =
                        wait_for("one exact acceptance", || accepted_test_report(store, id)).await;
                    assert_eq!(receipt.reports, [id]);
                    assert_eq!(receipt.target.steer, Some(steer.as_uuid()));
                }
            }
            let end = |turn| {
                sink.emit(EventKind::TurnEnded {
                    turn,
                    outcome: if case == "interrupt" {
                        TurnOutcome::Interrupted
                    } else {
                        TurnOutcome::Completed
                    },
                    usage: None,
                })
            };
            let mut answer = projected_tool(ToolStatus::Completed);
            answer.turn = Some(turn);
            answer.body = ItemBody::Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text {
                    text: "answer".into(),
                }],
            };
            let mut item = answer.id;
            sink.emit(EventKind::ItemUpserted {
                item: answer.clone(),
            })
            .await
            .unwrap();
            if case == "race" {
                sink.send(HarnessEvent::SteerEcho {
                    turn,
                    steer: first.steer,
                })
                .await
                .unwrap();
            }
            if case == "slow" {
                use fleet_store::WriteCmd;

                let sessions = &rig.kernel.sessions;
                let (ending, proceed) = sessions.turn_settlement_gate().arm(parent);
                let (past_release, finish) = sessions.turn_end_pause().arm(parent);
                end(turn).await.unwrap();
                ending.await.unwrap();
                store.write(WriteCmd::Batch(Vec::new())).await.unwrap();
                let db = rusqlite::Connection::open(&rig.kernel.deps.paths.db).unwrap();
                db.execute_batch("BEGIN IMMEDIATE").unwrap();
                proceed.send(()).unwrap();
                // The release started before this pause; its write cannot
                // commit while the transaction above is open.
                past_release.await.unwrap();
                tokio::task::yield_now().await;
                advance_retry_time(Duration::from_secs(6)).await;
                let identity = pending[0].0;
                let resolution = store
                    .read(move |conn| steer::resolution(conn, identity))
                    .await
                    .unwrap();
                assert_eq!(resolution, None);
                assert!(inner.state.lock().notices[&parent].delivering);
                assert!(sends.try_recv().is_err());
                db.execute_batch("COMMIT").unwrap();
                finish.send(()).unwrap();
            } else {
                end(turn).await.unwrap();
            }
            if matches!(case, "unread" | "slow") {
                let wake = retry_dispatch(&mut sends).await;
                assert_eq!(wake.session, parent);
                let [ContentBlock::Text { text }] = wake.input.content.as_slice() else {
                    panic!("expected the normal report text")
                };
                assert_eq!(
                    text.lines().next(),
                    Some("This result may have reached you before. If you have acted on it already, do not do the work again; give your last answer again.")
                );
                for id in [Some(child), later].into_iter().flatten() {
                    assert_eq!(text.matches(&format!("({id}) finished:")).count(), 1);
                }
                wake.reply.send(Ok(())).unwrap();
                sink.emit(EventKind::TurnStarted {
                    turn: wake.turn,
                    provenance: Provenance::DelegateNotice { child },
                })
                .await
                .unwrap();
                rig.finish_start_batch(parent, wake.turn).await;
                for id in [Some(child), later].into_iter().flatten() {
                    let receipt = accepted_test_report(
                        store,
                        GenerationId {
                            child: id,
                            ..report
                        },
                    )
                    .await
                    .unwrap();
                    assert_eq!(receipt.target.turn, wake.turn);
                    assert_eq!(receipt.target.steer, None);
                }
                let third = finish_child().await;
                let mut wait = projected_tool(ToolStatus::Running);
                wait.turn = Some(wake.turn);
                if let ItemBody::ToolCall(tool) = &mut wait.body {
                    tool.name = fleet_core::event::NATIVE_WAIT_TOOL.into();
                }
                sink.emit(EventKind::ItemUpserted { item: wait })
                    .await
                    .unwrap();
                let next = steers.recv().await.unwrap();
                assert_eq!(next.turn, wake.turn);
                next.reply.send(Ok(())).unwrap();
                sink.send(HarnessEvent::SteerEcho {
                    turn: wake.turn,
                    steer: next.steer,
                })
                .await
                .unwrap();
                let id = GenerationId {
                    child: third,
                    ..report
                };
                let receipt = wait_for("native wait acceptance", || {
                    accepted_test_report(store, id)
                })
                .await;
                assert_eq!(receipt.reports, [id]);
                answer.id = fleet_core::ItemId::new();
                item = answer.id;
                answer.turn = Some(wake.turn);
                sink.emit(EventKind::ItemUpserted { item: answer })
                    .await
                    .unwrap();
                end(wake.turn).await.unwrap();
            }
            tokio::select! {
                Some(_) = sends.recv() => panic!("unexpected second input"),
                () = wait_for_retry_settlement(&rig, root, parent) => {}
            }
            let record = retry_generation(&rig, root, parent).await.record;
            if case == "interrupt" {
                assert_eq!(record.status, DelegationStatus::Stopped);
            } else {
                assert_eq!(record.status, DelegationStatus::Completed);
                assert_eq!(record.latest_result().unwrap().item, Some(item));
            }
            assert!(sends.try_recv().is_err() && steers.try_recv().is_err());
            if case == "race" {
                assert_eq!(
                    accepted_test_report(store, report)
                        .await
                        .unwrap()
                        .target
                        .steer,
                    Some(first.steer.as_uuid())
                );
            }
            if matches!(case, "read" | "interrupt") {
                assert!(accepted_test_report(store, report).await.is_none());
            }
            let unresolved = store
                .read(move |conn| steer::unresolved(conn, parent, None, 10))
                .await
                .unwrap();
            assert_eq!(
                unresolved,
                Vec::from_iter((case == "interrupt").then_some(report))
            );
            rig.kernel.shutdown().await;
        }),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_busy_codex_fences_exact_reports_before_transport() {
    use fleet_store::broker_delivery::steer;

    let fallback = Duration::from_secs(30);
    tokio::time::timeout(WAIT + fallback, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        rig.set_notice_quiet(0).await;
        let mut attempts = rig.probe.gate_report_steers();
        let parent = rig
            .root_with_harness(
                HarnessKind::Codex,
                "fake:chunks=1000,interval_ms=100,steer=1,report_steer_gate=1",
            )
            .await;
        let child = rig.root().await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        let report = commit_test_report(inner, parent, child).await;
        let turn = rig.send(parent, &"a busy Codex turn ".repeat(40)).await;
        rig.wait_state(parent, &SessionState::Running { turn })
            .await;
        assert!(!rig.kernel.sessions.in_native_wait(parent));

        tokio::time::pause();
        rig.report(parent, child);
        tokio::time::advance(fallback).await;
        tokio::time::resume();
        let deliver = tokio::spawn({
            let inner = Arc::clone(inner);
            async move { inner.deliver_now(parent).await }
        });
        let attempt = attempts.recv().await.unwrap();
        assert_eq!(attempt.turn, turn);
        let id = attempt.steer.as_uuid();
        let pending = store
            .read(move |conn| steer::pending(conn, None, 10))
            .await
            .unwrap();
        let [(identity, phase)] = pending.as_slice() else {
            panic!("the busy Codex submission must be durable before transport")
        };
        assert_eq!(
            (
                identity.parent,
                identity.turn(),
                identity.steer,
                identity.method,
                *phase
            ),
            (
                parent,
                turn,
                id,
                steer::Method::CodexTransport,
                steer::Pending::Submitted
            )
        );
        let ids: Vec<(Vec<u8>, u32)> = store
            .read(move |conn| {
                let mut query = conn.prepare(
                    "SELECT child_id, generation FROM broker_delivery_steer_reports
                 JOIN broker_delivery_steers USING(operation) WHERE steer_id = ?1",
                )?;
                let rows = query.query_map([id], |row| Ok((row.get(0)?, row.get(1)?)))?;
                Ok(rows.collect::<Result<Vec<_>, _>>()?)
            })
            .await
            .unwrap();
        assert_eq!(ids, [(child.as_bytes().to_vec(), report.generation)]);

        attempt.reply.send(Ok(())).unwrap();
        rig.probe
            .sink(parent)
            .send(HarnessEvent::SteerEcho {
                turn,
                steer: attempt.steer,
            })
            .await
            .unwrap();
        assert_eq!(deliver.await.unwrap(), Some(Delivery::Delivered));
        assert_eq!(
            accepted_test_report(store, report).await.unwrap().reports,
            [report]
        );
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_proven_steer_non_delivery_rearms_exactly_one_wake() {
    use fleet_core::event::Provenance;
    use fleet_store::broker_delivery::{GenerationId, owner_snapshot};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let mut attempts = rig.probe.gate_report_steers();
        let parent = rig
            .root_with("fake:chunks=1,steer=1,report_steer_gate=1")
            .await;
        let child = rig.delegate(parent, "fake:chunks=1,steer=1", "!wait").await;
        let SessionState::Running { turn: first_turn } = rig.state(child).await else {
            panic!("expected the child's first turn");
        };
        let queued = rig
            .tool(
                parent,
                "fleet_delegate_message",
                json!({"delegate": child, "message": "!wait"}),
            )
            .await;
        assert_eq!(queued["delivery"], "queued_behind_current_run");
        rig.kernel.sessions.stop(parent).await.unwrap();
        wait_for("the reporting child's first wait", || async {
            rig.kernel.sessions.in_native_wait(child).then_some(())
        })
        .await;
        rig.kernel
            .sessions
            .steer(child, TurnInput::text("finish the first turn"))
            .await
            .unwrap();
        wait_for("the reporting child's final follow-up", || async {
            (matches!(rig.state(child).await, SessionState::Running { turn } if turn != first_turn)
                && rig.kernel.sessions.in_native_wait(child))
            .then_some(())
        })
        .await;
        let inner = rig.inner();
        let store = &inner.deps.store;
        let held = GenerationId {
            parent,
            child,
            generation: 1,
        };
        let report = GenerationId {
            generation: 2,
            ..held
        };
        rig.resume(parent).await;
        {
            let state = inner.state.lock();
            let batch = &state.notices[&parent];
            let [entry] = batch.entries() else {
                panic!("expected a held-only batch from the previous generation")
            };
            assert_eq!(
                (entry.child, entry.generation, entry.hold),
                (child, 1, super::state::Hold::ForPerson)
            );
            assert!(batch.timer.is_none());
        }
        assert!(accepted_test_report(store, held).await.is_none());
        let turn = rig
            .kernel
            .sessions
            .send_turn_as_guarded(
                &RequestCtx::internal(),
                parent,
                TurnInput::text("!wait"),
                Provenance::Agent { from: child },
                None,
            )
            .await
            .unwrap();
        wait_for(
            "the parent to wait without claiming its held report",
            || async { rig.kernel.sessions.in_native_wait(parent).then_some(()) },
        )
        .await;
        let owner = store
            .read(move |conn| owner_snapshot(conn, parent))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            owner.turn.map(|stamp| stamp.turn),
            Some(turn),
            "the reopened actor owns the exact turn before a steer can submit"
        );
        rig.set_notice_quiet(0).await;
        rig.kernel
            .sessions
            .steer(child, TurnInput::text("finish the final follow-up"))
            .await
            .unwrap();
        let refused = attempts.recv().await.unwrap();
        let (waking, release_wake) = inner.gates.timer_claim.arm(parent);
        let (first_exited, _release_first_exit) = inner.gates.timer_exited.arm(parent);
        refused
            .reply
            .send(Err(HarnessError::Protocol("not submitted in test".into())))
            .unwrap();
        first_exited.await.unwrap();
        assert!(accepted_test_report(store, held).await.is_none());
        assert!(accepted_test_report(store, report).await.is_none());
        assert!(
            inner.state.lock().notices[&parent].timer.is_some(),
            "proven non-delivery must give the report one new wake"
        );
        waking.await.unwrap();
        let (exited, _release_exit) = inner.gates.timer_exited.arm(parent);
        release_wake.send(()).unwrap();

        let retry = attempts.recv().await.unwrap();
        assert_eq!(retry.turn, turn);
        assert_ne!(retry.steer, refused.steer);
        retry.reply.send(Ok(())).unwrap();
        rig.probe
            .sink(parent)
            .send(HarnessEvent::SteerEcho {
                turn,
                steer: retry.steer,
            })
            .await
            .unwrap();
        exited.await.unwrap();
        let receipt = accepted_test_report(store, report).await.unwrap();
        assert_eq!(receipt.reports, [held, report]);
        assert_eq!(receipt.target.steer, Some(retry.steer.as_uuid()));
        let phases = store
            .read(move |conn| {
                let mut query = conn.prepare(
                    "SELECT phase FROM broker_delivery_steers WHERE parent_id = ?1 ORDER BY phase",
                )?;
                let rows = query.query_map([parent.as_bytes()], |row| row.get::<_, String>(0))?;
                Ok(rows.collect::<Result<Vec<_>, _>>()?)
            })
            .await
            .unwrap();
        assert_eq!(phases, ["accepted", "released"]);
        assert_eq!(rig.queued(parent), []);
        assert!(attempts.try_recv().is_err());
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_steer_submission_crash_before_echo_commit() {
    use crate::sessions::ReportSteer;
    use fleet_core::RequestId;
    use fleet_core::event::{EventKind, Notice, Severity};
    use fleet_protocol::event::{EventBody, SubscriptionFilter};
    use fleet_store::broker_delivery::{GenerationId, steer, unread};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let store = &rig.inner().deps.store;
        let native = rig.root_with("fake:chunks=1,steer=1").await;
        let busy = rig.root_with(LONG).await;
        let native_report = commit_test_report(rig.inner(), native, rig.root().await).await;
        let busy_report = commit_test_report(rig.inner(), busy, rig.root().await).await;
        let unrelated = commit_test_report(rig.inner(), native, rig.root().await).await;
        let native_turn = rig.send_into_wait(native, "!wait").await;
        let busy_turn = rig.send(busy, "ordinary busy turn").await;
        rig.wait_state(busy, &SessionState::Running { turn: busy_turn })
            .await;
        assert!(!rig.kernel.sessions.in_native_wait(busy));

        let submit = |parent, turn, method, report: GenerationId| {
            let sessions = Arc::clone(&rig.kernel.sessions);
            tokio::spawn(async move {
                sessions
                    .steer_reports(
                        parent,
                        ReportSteer {
                            turn,
                            input: TurnInput::text("delegate report reference"),
                            reports: vec![report],
                            method,
                            claim: Arc::new(|| true),
                            started: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                        },
                    )
                    .await
            })
        };
        let (echo_queued, release_echo) = rig.kernel.sessions.local_end_batch_gate().arm(native);
        let native_submission = submit(
            native,
            native_turn,
            steer::Method::NativeWait,
            native_report,
        );
        let busy_submission = submit(busy, busy_turn, steer::Method::CodexTransport, busy_report);
        echo_queued.await.unwrap();
        let (native_id, busy_id) = wait_for("both exact submissions committed", || async {
            let pending = store
                .read(|conn| steer::pending(conn, None, 10))
                .await
                .unwrap();
            let find = |parent| {
                pending
                    .iter()
                    .find(|(id, phase)| id.parent == parent && *phase == steer::Pending::Submitted)
                    .map(|(id, _)| *id)
            };
            find(native).zip(find(busy))
        })
        .await;
        assert_eq!((native_id.turn(), busy_id.turn()), (native_turn, busy_turn));
        assert_eq!(
            (native_id.method, busy_id.method),
            (steer::Method::NativeWait, steer::Method::CodexTransport)
        );
        assert_ne!(native_id.steer, busy_id.steer);
        assert!(accepted_test_report(store, native_report).await.is_none());
        assert_eq!(
            rig.kernel.sessions.queue_active_turn_read(busy).await.await.unwrap(),
            Some(busy_turn)
        );
        let mut events = rig.kernel.bus().subscribe(SubscriptionFilter::default(), None).unwrap();
        let busy_sink = rig.probe.sink(busy);
        for (turn, steer) in [(busy_turn, native_id.steer), (native_turn, busy_id.steer)] {
            busy_sink.send(HarnessEvent::SteerEcho { turn, steer: RequestId::from_uuid(steer) }).await.unwrap();
        }
        busy_sink.emit(EventKind::Notice { notice: Notice {
            severity: Severity::Info,
            code: "after_wrong_echoes".into(),
            message: "actor processed the preceding echoes".into(),
            limit: None,
            compaction: None,
        }}).await.unwrap();
        restart_event(&mut events, |body| matches!(body,
            EventBody::Session { event, .. } if event.session == busy &&
                matches!(&event.kind, EventKind::Notice { notice } if notice.code == "after_wrong_echoes")))
            .await;
        assert!(accepted_test_report(store, busy_report).await.is_none(), "neither wrong echo accepts the report");
        assert!(store.read(move |conn| Ok(steer::pending(conn, None, 10)?.contains(&(busy_id, steer::Pending::Submitted)))).await.unwrap());

        let crash = TempDir::new().unwrap();
        let crash_paths = Paths::new(crash.path());
        {
            let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
            db.execute("VACUUM INTO ?1", [crash_paths.db.to_str().unwrap()])
                .unwrap();
        }

        release_echo.send(()).unwrap();
        busy_sink
            .send(HarnessEvent::SteerEcho {
                turn: busy_turn,
                steer: RequestId::from_uuid(busy_id.steer),
            })
            .await
            .unwrap();
        assert_eq!(
            native_submission.await.unwrap().unwrap(),
            crate::sessions::ReportSteerOutcome::Resolved(steer::Resolution::Accepted)
        );
        assert_eq!(
            busy_submission.await.unwrap().unwrap(),
            crate::sessions::ReportSteerOutcome::Resolved(steer::Resolution::Accepted)
        );
        for (report, id) in [(native_report, native_id), (busy_report, busy_id)] {
            let accepted = accepted_test_report(store, report).await.unwrap();
            assert_eq!(
                (accepted.target.turn, accepted.target.steer),
                (id.turn(), Some(id.steer))
            );
            assert_eq!(accepted.reports, [report]);
        }
        rig.kernel.shutdown().await;

        let recovered = open_kernel_with_clock(
            crash.path(),
            quiet(),
            Arc::new(ControlledFake::default()),
            None,
        )
        .await;
        let (native_unresolved, busy_unresolved, eligible) = recovered
            .deps
            .store
            .read(move |conn| {
                Ok((
                    steer::unresolved(conn, native, None, 10)?,
                    steer::unresolved(conn, busy, None, 10)?,
                    unread(conn, native, None, 10)?
                        .iter()
                        .map(|row| GenerationId::from(&row.record))
                        .collect::<Vec<_>>(),
                ))
            })
            .await
            .unwrap();
        recovered.shutdown().await;
        assert_eq!(
            native_unresolved,
            [native_report],
            "recover the native-wait submission without retrying it"
        );
        assert_eq!(
            busy_unresolved,
            [busy_report],
            "recover the transport submission without retrying it"
        );
        assert_eq!(
            eligible,
            [unrelated],
            "a fenced steer must not block unrelated reports"
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_confirmed_turn_end_survives_unconfirmed_report_wait_exit() {
    use fleet_core::event::{EventKind, Notice, Severity, TurnOutcome};
    use fleet_protocol::event::{EventBody, SubscriptionFilter};
    use fleet_store::broker_delivery::{GenerationId, generation};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let root = rig.root().await;
        enable_cutover(&rig).await;
        let parent = rig
            .delegate(root, "fake:chunks=1,steer=1,close_without_exit=1", "!wait")
            .await;
        let SessionState::Running { turn } = rig.state(parent).await else {
            panic!("expected live wait turn");
        };
        let inner = rig.inner();
        let child = rig.root().await;
        {
            let mut state = inner.state.lock();
            let run = state.runs.get_mut(&parent).unwrap();
            let stamp = run.observed_turn().unwrap();
            inner.record_unresolved_steer(run, stamp, [(child, 1)]);
        }
        let (closing, release_close) = rig.probe.close_without_exit.arm(parent);
        let (ended, release_end) = inner.gates.turn.arm(parent);
        let close = tokio::spawn({
            let sessions = Arc::clone(&rig.kernel.sessions);
            async move {
                sessions
                    .end_report_wait(parent, turn, Arc::new(|| true))
                    .await
            }
        });
        closing.await.unwrap();
        let sink = rig.probe.sink(parent);
        let mut events = rig.kernel.bus().subscribe(SubscriptionFilter::default(), None).unwrap();
        sink.send(HarnessEvent::LocalTurnEnd {
            turn,
            outcome: TurnOutcome::Interrupted,
            usage: None,
        })
        .await
        .unwrap();
        sink.emit(EventKind::Notice { notice: Notice {
            severity: Severity::Info,
            code: "after_local_end".into(),
            message: "actor processed the preceding end".into(),
            limit: None,
            compaction: None,
        }}).await.unwrap();
        restart_event(&mut events, |body| matches!(body,
            EventBody::Session { event, .. } if event.session == parent &&
                matches!(&event.kind, EventKind::Notice { notice } if notice.code == "after_local_end")
        )).await;
        assert_eq!(rig.state(parent).await, SessionState::Running { turn }, "a local end is not proof while closing the wait");
        native_end(&rig, parent, turn).await;
        ended.await.unwrap();
        sink.send(HarnessEvent::UnconfirmedExit {
            error: Some("test exit without teardown proof".into()),
        })
        .await
        .unwrap();
        let _ = release_close.send(());
        assert!(close.await.unwrap().is_err());
        assert!(!rig.kernel.sessions.is_live(parent));
        assert!(
            inner.state.lock().runs[&parent].reservation.is_some(),
            "an unconfirmed exit cannot release the reservation"
        );
        inner.state.lock().note_intent(parent, "test_stop", false);
        let (settled, release_settle) = inner.gates.settlement_published.arm(parent);
        release_end.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(3), settled)
            .await
            .expect("the confirmed end still owns settlement")
            .unwrap();
        let key = GenerationId {
            parent: root,
            child: parent,
            generation: 1,
        };
        let record = inner
            .deps
            .store
            .read(move |conn| generation(conn, key))
            .await
            .unwrap()
            .unwrap()
            .record;
        assert_eq!(record.status, DelegationStatus::Failed);
        assert_eq!(record.reason.as_deref(), Some("resume_failed"));
        assert!(
            record
                .latest_result()
                .unwrap()
                .excerpt
                .contains(&child.to_string())
        );
        assert!(!inner.state.lock().runs.contains_key(&parent));
        release_settle.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_unresolved_steer_releases_a_wait_without_turn_end() {
    assert_hung_steer_wait_outcome(1, None).await;
}

#[tokio::test]
async fn cutover_unresolved_wait_failure_keeps_every_batch_id() {
    assert_hung_steer_wait_outcome(2, None).await;
}

#[tokio::test]
async fn cutover_unresolved_wait_recovery_without_proof_keeps_charge_and_ids() {
    assert_hung_steer_wait_outcome(2, Some(RecoveryProof::MismatchedSweep)).await;
}

#[tokio::test]
async fn cutover_unresolved_wait_recovery_with_proof_settles_once_with_every_id() {
    assert_hung_steer_wait_outcome(2, Some(RecoveryProof::Confirmed)).await;
}

#[derive(Clone, Copy)]
enum RecoveryProof {
    MismatchedSweep,
    Confirmed,
}

async fn assert_hung_steer_wait_outcome(batches: usize, restart: Option<RecoveryProof>) {
    steer_exit(batches, restart, "legacy").await;
}
macro_rules! report_case { ($name:ident, $count:literal, $($cause:literal),+) => {
    #[tokio::test] async fn $name() { $(steer_exit($count, None, $cause).await;)+ }
}; }
report_case! { codex_report_close_parks_active_generation, 1, "close" }
report_case! { codex_report_exit_waits_for_exact_proof, 1, "exit" }
report_case! { codex_report_park_never_replays_unresolved_ids, 2, "close" }
report_case! { codex_report_park_preserves_terminal_causes, 1, "no_id", "person", "parent", "fault", "background_wait_timeout" }

#[tokio::test]
async fn codex_report_park_releases_uncharged_turn_and_launches_queued_wake() {
    use super::state::{Job, Run};

    let rig = Rig::new().await;
    let root = rig
        .root_with_harness(HarnessKind::Codex, "fake:chunks=1")
        .await;
    enable_cutover(&rig).await;
    let parent = rig.delegate(root, "fake:chunks=1,steer=1", "!wait").await;
    rig.finish(root, parent).await;
    let turn = rig.send_into_wait(parent, "!wait").await;
    let inner = rig.inner();
    let mut next = record(&rig, root, parent).await;
    next.generation += 1;
    next.status = DelegationStatus::Running;
    next.phase = DelegationPhase::Idle;
    {
        let mut state = inner.state.lock();
        assert_eq!(state.uncharged_turns.get(&parent), Some(&turn));
        let mut run = Run::new(next);
        run.wake_queued = true;
        state.insert_run(run);
        let batch = state.notices_of(parent, Instant::now());
        assert!(!batch.redo);
        batch.delivering = true;
        state.push_job(root, Job::Wake { parent }, false);
        assert_eq!(inner.pump(&mut state, root, 1).len(), 0);
    }
    let close = inner
        .sessions
        .end_report_wait(parent, turn, Arc::new(|| true));
    close.await.unwrap();
    drain_broker_events(inner).await;
    assert_eq!(inner.state.lock().uncharged_turns.get(&parent), None);
    assert!(!inner.state.lock().runs[&parent].wake_queued);
    assert_eq!(rig.state(parent).await, SessionState::Parked);
    wait_for("the queued wake to request another delivery", || async {
        inner.state.lock().notices[&parent].redo.then_some(())
    })
    .await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn reserved_reopen_clears_the_previous_turn() {
    let (rig, root, parent) = parked_wait().await;
    let inner = rig.inner();
    {
        let mut state = inner.state.lock();
        state.push_job(root, super::state::Job::Wake { parent }, false);
        assert_eq!(inner.pump(&mut state, root, 1).len(), 1);
        state.runs.get_mut(&parent).unwrap().pending_end = Some(uuid::Uuid::now_v7());
    }
    rig.resume(parent).await;
    assert!(inner.state.lock().runs[&parent].pending_end.is_none());
    assert!(inner.state.lock().runs[&parent].observed_turn().is_none());
    rig.kernel.shutdown().await;
}

async fn steer_exit(batches: usize, restart: Option<RecoveryProof>, cause: &str) {
    use HarnessKind::{Codex, Fake};
    use fleet_store::broker_delivery::{
        DispatchAttempt, DispatchTransport, EndDisposition, EndEvidence, EndOwner, GenerationId,
        GenerationState, TransportProcess, generation, owner_snapshot, steer, unread,
    };
    use fleet_store::{Store, StoreConfig, WriteCmd};
    use uuid::Uuid;

    let echo_budget = Duration::from_secs(16);
    tokio::time::timeout(
        WAIT + echo_budget * u32::try_from(batches).unwrap() + WAIT,
        async {
            let rig = Rig::new().await;
            let kind = if cause == "legacy" { Fake } else { Codex };
            let root = rig.root_with_harness(kind, "fake:chunks=1").await;
            enable_cutover(&rig).await;
            let mut attempts = rig.probe.gate_report_steers();
            *rig.probe.no_native.lock() = cause == "no_id";
            let parent = rig
                .delegate(root, "fake:chunks=1,steer=1,report_steer_gate=1", "!wait")
                .await;
            wait_for("the delegated parent to enter native wait", || async {
                rig.kernel.sessions.in_native_wait(parent).then_some(())
            })
            .await;
            let SessionState::Running { turn } = rig.state(parent).await else {
                panic!("the delegated parent has a live wait turn");
            };
            let mut children = Vec::new();
            for _ in 0..batches {
                children.push(rig.delegate(parent, "fake:chunks=1,steer=1", "!wait").await);
            }
            let inner = rig.inner();
            let store = &inner.deps.store;
            let key = GenerationId {
                parent: root,
                child: parent,
                generation: 1,
            };
            let recovery = restart.map(|proof| (proof, inner.persist.before_settle.arm(parent)));
            let mut expected = Vec::new();
            for child in children {
                let (published, release) = inner.gates.settlement_published.arm(child);
                rig.kernel.sessions.stop(child).await.unwrap();
                published.await.unwrap();
                release.send(()).unwrap();
                let report = GenerationId {
                    parent,
                    child,
                    generation: 1,
                };
                let delivery = tokio::spawn({
                    let inner = Arc::clone(inner);
                    async move { inner.deliver_now(parent).await }
                });
                let attempt = attempts.recv().await.unwrap();
                assert_eq!(attempt.turn, turn);
                attempt.reply.send(Ok(())).unwrap();
                assert_eq!(
                    rig.kernel
                        .sessions
                        .queue_active_turn_read(parent)
                        .await
                        .await
                        .unwrap(),
                    Some(turn)
                );
                tokio::time::pause();
                tokio::time::advance(echo_budget).await;
                tokio::time::resume();
                assert_eq!(delivery.await.unwrap(), Some(Delivery::Fenced));
                expected.push(report);
                assert!(accepted_test_report(store, report).await.is_none());
            }
            expected.sort_by_key(|id| (id.child, id.generation));
            let unresolved = |store: fleet_store::Store| async move {
                store
                    .read(move |conn| steer::unresolved(conn, parent, None, 10))
                    .await
                    .unwrap()
            };
            assert_eq!(unresolved(store.clone()).await, expected);
            if kind == Codex {
                let native = inner.sessions.get(parent).await.unwrap().native.id;
                let sibling = rig.delegate(parent, "fake:steer=1", "!wait").await;
                let (reached, release) = rig.probe.history_process_exit.arm(parent);
                let owner = retry_owner(&rig, parent).await;
                let error =
                    matches!(cause, "fault" | "background_wait_timeout").then(|| cause.into());
                let exit = HarnessEvent::UnconfirmedExit { error };
                match cause {
                    "person" => inner.sessions.stop(parent).await.unwrap(),
                    "parent" => {
                        let args = json!({"delegate": parent});
                        let result = rig.tool(root, "fleet_delegate_stop", args).await;
                        assert_eq!(result["stopped"], true, "{result}");
                    }
                    "close" => advance_retry_time(Duration::from_secs(25)).await,
                    _ => rig.probe.sink(parent).send(exit).await.unwrap(),
                }
                while inner.sessions.is_live(parent) {
                    tokio::task::yield_now().await;
                }
                let state = rig.state(parent).await;
                let failed = |reason| SessionState::Failed { reason };
                match cause {
                    "person" | "parent" => assert_eq!(state, SessionState::Stopped),
                    "fault" | "background_wait_timeout" => assert_eq!(state, failed(cause.into())),
                    "no_id" => assert_eq!(state, failed("resume_failed".into())),
                    _ => assert_eq!(state, SessionState::Parked),
                }
                if state != SessionState::Parked {
                    return;
                }
                let submit = |turn| {
                    let end = fleet_store::broker_delivery::Write::EndOwner(Box::new(EndOwner {
                        operation: Uuid::now_v7(),
                        session: parent,
                        owner: owner.key,
                        turn,
                        evidence: EndEvidence::Confirmed(DispatchAttempt::First),
                        disposition: EndDisposition::Wait(Uuid::now_v7()),
                    }));
                    store.write(WriteCmd::BrokerDelivery(Box::new(end)))
                };
                if cause == "exit" {
                    reached.await.unwrap();
                    let ctx = RequestCtx::internal();
                    let resume = inner.sessions.resume(&ctx, parent, StopScope::Session);
                    assert!(owner.slot_held && resume.await.is_err());
                    let mut stale = owner.turn.unwrap();
                    stale.turn = TurnId::new();
                    assert!(submit(stale).await.is_err());
                    assert_eq!(retry_owner(&rig, parent).await, owner);
                    release.send(()).unwrap();
                }
                background_idle(&rig, root, parent).await;
                let idle = retry_owner(&rig, parent).await;
                assert!(idle.wait.is_some() && submit(owner.turn.unwrap()).await.is_err());
                assert_eq!(retry_owner(&rig, parent).await, idle);
                assert_eq!(rig.kernel.broker.tree_stats(root).running, 1);
                assert!(retry_owner(&rig, sibling).await.slot_held);
                rig.resume(parent).await;
                assert_eq!(inner.sessions.get(parent).await.unwrap().native.id, native);
                assert_eq!(retry_owner(&rig, parent).await.key.generation, Some(1));
                rig.finish(parent, sibling).await;
                assert_eq!(inner.deliver_now(parent).await, Some(Delivery::Delivered));
                assert_eq!(unresolved(store.clone()).await, expected);
                for report in expected {
                    assert!(accepted_test_report(store, report).await.is_none());
                }
                assert!(attempts.try_recv().is_err());
                return;
            }

            let result = if let Some((proof, (_reached, release))) = recovery {
                let crash = TempDir::new().unwrap();
                let paths = Paths::new(crash.path());
                {
                    let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
                    db.execute("VACUUM INTO ?1", [paths.db.to_str().unwrap()])
                        .unwrap();
                }
                drop(release);
                rig.kernel.shutdown().await;
                let fixture = Store::open(&paths.db, StoreConfig::default()).unwrap();
                let owner = fixture
                    .read(move |conn| owner_snapshot(conn, parent))
                    .await
                    .unwrap()
                    .unwrap();
                assert!(owner.slot_held);
                if matches!(proof, RecoveryProof::Confirmed) {
                    assert_eq!(owner.dispatch_attempt, Some(1));
                    fixture
                        .write(WriteCmd::BrokerDelivery(Box::new(
                            fleet_store::broker_delivery::Write::EndOwner(Box::new(EndOwner {
                                operation: Uuid::now_v7(),
                                session: parent,
                                owner: owner.key,
                                turn: owner.turn.unwrap(),
                                evidence: EndEvidence::Confirmed(DispatchAttempt::First),
                                disposition: EndDisposition::Wait(Uuid::now_v7()),
                            })),
                        )))
                        .await
                        .unwrap();
                }
                fixture.close().await.unwrap();
                let instance;
                let recovered = if matches!(proof, RecoveryProof::MismatchedSweep) {
                    assert_eq!(owner.dispatch_attempt, Some(1));
                    let process = TransportProcess {
                        pid: 51,
                        start_time: 12,
                    };
                    let evidence = json!({"turn": owner.turn, "attempt": 1,
                        "transport": DispatchTransport::Process(process)});
                    {
                        let copy = rusqlite::Connection::open(&paths.db).unwrap();
                        assert_eq!(
                            copy.execute(
                                "UPDATE broker_delivery_owner_operations SET outcome = ?1
                             WHERE reservation_id = ?2 AND kind = 'dispatch'
                               AND (outcome = 'submitting' OR json_valid(outcome))",
                                rusqlite::params![
                                    evidence.to_string(),
                                    owner.key.reservation.unwrap().as_uuid()
                                ],
                            )
                            .unwrap(),
                            1
                        );
                    }
                    let sweep = fleet_proc::SweepReport {
                        gone: [(process.pid, process.start_time + 1)]
                            .into_iter()
                            .collect(),
                        ..fleet_proc::SweepReport::default()
                    };
                    instance = crate::server::InstanceLock::acquire(&paths).await.unwrap();
                    Kernel::open_after_sweep(
                        paths,
                        DaemonConfig {
                            vault_keys: crate::secrets::sealed::VaultKeys::Ephemeral,
                            limits: quiet().into(),
                            ..DaemonConfig::default()
                        },
                        DriverRegistry::new().with(Arc::new(ControlledFake::default())),
                        Supervisor::new(),
                        crate::endpoints::RoutingConfig::default(),
                        &sweep,
                        &instance,
                    )
                    .await
                    .unwrap()
                } else {
                    open_kernel_with_clock(
                        crash.path(),
                        quiet(),
                        Arc::new(ControlledFake::default()),
                        None,
                    )
                    .await
                };
                let store = &recovered.deps.store;
                assert_eq!(unresolved(store.clone()).await, expected);
                let (stored, current, reports) = store
                    .read(move |conn| {
                        Ok((
                            generation(conn, key)?.unwrap(),
                            owner_snapshot(conn, parent)?.unwrap(),
                            unread(conn, root, None, 2)?,
                        ))
                    })
                    .await
                    .unwrap();
                let stats = recovered.broker.tree_stats(root);
                recovered.shutdown().await;
                if matches!(proof, RecoveryProof::MismatchedSweep) {
                    assert_eq!(stored.state, GenerationState::Active);
                    assert_eq!(
                        current, owner,
                        "restart cannot consume the exact owner without proof"
                    );
                    assert_eq!((stats.running, stats.active), (1, 1));
                    assert_eq!(reports, [] as [fleet_store::broker_delivery::Generation; 0]);
                    return;
                }
                assert_eq!(stored.state, GenerationState::Settled);
                assert!(!current.slot_held);
                assert_eq!((stats.running, stats.active), (0, 0));
                assert_eq!(reports.len(), 1);
                assert_eq!(reports[0].record, stored.record);
                assert_eq!(stored.record.results.len(), 1);
                stored.record
            } else {
                let result = wait_for(
                    "an unresolved native wait to fail without a harness turn end",
                    || async {
                        let stored = store
                            .read(move |conn| generation(conn, key))
                            .await
                            .unwrap()
                            .unwrap();
                        let stats = rig.kernel.broker.tree_stats(root);
                        (stored.state == GenerationState::Settled
                            && stats.running == 0
                            && stats.active == 0)
                            .then_some(stored.record)
                    },
                )
                .await;
                assert!(
                    !rig.kernel.sessions.has_slot(parent),
                    "the failed wait frees its live session slot"
                );
                assert!(
                    attempts.try_recv().is_err(),
                    "unresolved reports are not sent again"
                );
                rig.kernel.shutdown().await;
                result
            };
            assert_eq!(result.status, DelegationStatus::Failed);
            assert_eq!(result.reason.as_deref(), Some("resume_failed"));
            let excerpt = &result.latest_result().unwrap().excerpt;
            for report in expected {
                assert!(
                    excerpt.contains(&format!("{} run {}", report.child, report.generation)),
                    "the visible failure must keep every exact unresolved ID"
                );
            }
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_parent_wait_fails_when_only_an_unresolved_steer_remains() {
    use fleet_core::event::EventKind;
    use fleet_protocol::event::{EventBody, SubscriptionFilter};
    use fleet_store::broker_delivery::{GenerationId, GenerationState, generation, steer};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        let root = rig.root().await;
        enable_cutover(&rig).await;
        let mut events = rig.kernel.bus().subscribe(SubscriptionFilter::default(), None).unwrap();
        let parent = rig.delegate(root, "fake:chunks=1,steer=1", "!wait-drop").await;
        let SessionState::Running { turn } = rig.state(parent).await else {
            panic!("the delegated parent has an active turn");
        };
        restart_event(&mut events, |body| {
            matches!(body, EventBody::Session { event, .. } if event.session == parent &&
                matches!(&event.kind, EventKind::ItemUpserted { item } if item.turn == Some(turn) &&
                    matches!(&item.body, ItemBody::ToolCall(tool) if tool.name == fleet_core::event::NATIVE_WAIT_TOOL)))
        }).await;
        let child = rig.long_delegate(parent).await;
        let inner = rig.inner();
        let (child_published, release_child) = inner.gates.settlement_published.arm(child);
        rig.kernel.sessions.stop(child).await.unwrap();
        child_published.await.unwrap();
        release_child.send(()).unwrap();

        let (turn_ended, release_end) = inner.gates.turn.arm(parent);
        let (parent_published, release_parent) = inner.gates.settlement_published.arm(parent);
        assert!(inner.deliver_now(parent).await.is_some());
        turn_ended.await.unwrap();
        let store = &inner.deps.store;
        let report = GenerationId { parent, child, generation: 1 };
        assert!(accepted_test_report(store, report).await.is_none());
        assert_eq!(store.read(move |conn| steer::unresolved(conn, parent, None, 10)).await.unwrap(), [report]);
        assert!(rig.queued(parent).is_empty(), "a submitted report is not retried");
        release_end.send(()).unwrap();

        parent_published.await.expect("the unresolved ID does not keep its parent waiting");
        let key = GenerationId { parent: root, child: parent, generation: 1 };
        let result = store.read(move |conn| generation(conn, key)).await.unwrap().unwrap();
        release_parent.send(()).unwrap();
        rig.kernel.shutdown().await;
        assert_eq!(result.state, GenerationState::Settled);
        assert_eq!(result.record.status, DelegationStatus::Failed, "an unresolved steer is not a completed wait");
        assert_eq!(result.record.reason.as_deref(), Some("resume_failed"));
        assert!(result.record.latest_result().unwrap().excerpt.contains(&child.to_string()));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_notice_refused_during_a_fork_stays_pending() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    // `turn_ended` sees the row before the actor releases its dispatch hold.
    let (settled, release_settled) = rig.kernel.sessions.turn_idle_pause().arm(root);
    let seed = rig.send(root, "seed conversation").await;
    rig.turn_ended(root, seed).await;
    tokio::time::timeout(WAIT, settled).await.unwrap().unwrap();
    release_settled.send(()).unwrap();
    wait_for("fork source history to settle", || async {
        let history_pending = rig
            .kernel
            .deps
            .store
            .read(move |conn| fleet_store::forks::history_pending(conn, root))
            .await
            .unwrap();
        (!history_pending).then_some(())
    })
    .await;
    let kernel = &rig.kernel;
    let ctx = RequestCtx::internal();
    let (captured, resume) = kernel.sessions.fork_copy_pause().arm(root);
    let child = SessionId::new();
    let (fork, ()) = tokio::join!(kernel.sessions.fork(&ctx, root), async {
        tokio::time::timeout(WAIT, captured).await.unwrap().unwrap();
        rig.report(root, child);
        assert_eq!(rig.inner().deliver_now(root).await, Some(Delivery::Later));
        assert_eq!(rig.queued(root), [child]);
        resume.send(()).unwrap();
    });
    fork.unwrap();
    let turn = rig.send(root, "continue").await;
    rig.turn_ended(root, turn).await;
    assert!(
        rig.user_texts(root)
            .await
            .iter()
            .any(|text| text.contains(&child.to_string()))
    );
    kernel.shutdown().await;
}

const TRACE_APPROVAL_BASELINE: bool = false;

fn trace_approval_wait_event(
    mut item: fleet_core::event::Item,
    display: Option<fleet_core::event::ToolStatus>,
    raw: bool,
) -> HarnessEvent {
    if let Some(display) = display {
        if raw {
            HarnessEvent::ToolWithApprovalDisplay {
                item,
                display,
                order: None,
            }
        } else {
            if let fleet_core::event::ItemBody::ToolCall(call) = &mut item.body {
                call.status = display;
            }
            HarnessEvent::ToolApprovalDisplay(item.into())
        }
    } else {
        HarnessEvent::Event(fleet_core::event::EventKind::ItemUpserted { item })
    }
}

include!("approval_projection_native_wait.rs");

fn projected_tool(status: fleet_core::event::ToolStatus) -> fleet_core::event::Item {
    use fleet_core::event::{Item, ToolCall, ToolKind};

    Item {
        created_at: None,
        source: None,
        id: fleet_core::ItemId::new(),
        turn: None,
        body: ItemBody::ToolCall(ToolCall {
            name: "synthetic-tool".into(),
            title: "Synthetic tool".into(),
            status,
            kind: ToolKind::Other,
            input: Value::Null,
            output: None,
            output_blob: None,
        }),
        native_id: None,
        parent: None,
        order: None,
    }
}

#[tokio::test]
async fn approval_projection_full_store_keeps_raw_transcript_and_automatic_allow() {
    use fleet_core::event::{Decision, DecisionEffect, EventKind, ToolStatus};
    use fleet_protocol::event::{EventBody, SubscriptionFilter};
    use fleet_store::{StoreError, WriteCmd};

    let rig = Rig::with(Limits {
        item_flush_interval: Duration::ZERO,
        ..quiet()
    })
    .await;
    let session = rig.root().await;
    let sink = rig.probe.sink(session);
    let mut sub = rig
        .kernel
        .deps
        .bus
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let mut item = projected_tool(ToolStatus::AwaitingApproval);
    let mut final_item = projected_tool(ToolStatus::Running);
    let mut other = projected_tool(ToolStatus::Denied);
    let foreign = SessionId::new();
    let printed = format!("{foreign}.{}", "a1".repeat(32));
    let clean = format!("{foreign}.[redacted]");
    for raw in [&mut item, &mut final_item, &mut other] {
        let ItemBody::ToolCall(call) = &mut raw.body else {
            unreachable!()
        };
        call.output = Some(printed.clone());
        call.input = json!({"args": [printed]});
    }
    let check = |call: &fleet_core::event::ToolCall| {
        assert_eq!(call.output.as_deref(), Some(clean.as_str()));
        assert_eq!(call.input, json!({"args": [clean]}));
    };
    let [id, final_id, other_id] = [item.id, final_item.id, other.id];
    for raw in [&item, &final_item] {
        sink.emit(EventKind::ItemUpserted { item: raw.clone() })
            .await
            .unwrap();
    }
    let is_status = |event: &EventBody, id, status| {
        matches!(event,
        EventBody::Session { event, .. } if event.session == session && matches!(&event.kind,
            EventKind::ItemUpserted { item } if item.id == id && matches!(&item.body,
                ItemBody::ToolCall(call) if { check(call); call.status == status })))
    };
    restart_event(&mut sub, |event| {
        is_status(event, final_id, ToolStatus::Running)
    })
    .await;
    sink.send(HarnessEvent::ToolWithApprovalDisplay {
        item: other,
        display: ToolStatus::AwaitingApproval,
        order: None,
    })
    .await
    .unwrap();
    restart_event(&mut sub, |event| {
        is_status(event, other_id, ToolStatus::AwaitingApproval)
    })
    .await;
    rig.kernel
        .sessions
        .open_snapshot(session, 10, false)
        .await
        .unwrap();

    let store = &rig.kernel.deps.store;
    tokio::time::timeout(WAIT, store.write(WriteCmd::Batch(Vec::new())))
        .await
        .unwrap()
        .unwrap();
    let db = rusqlite::Connection::open(&rig.kernel.deps.paths.db).unwrap();
    for tool in [id, final_id, other_id] {
        let row = fleet_store::items::get(&db, session, tool)
            .unwrap()
            .unwrap();
        let ItemBody::ToolCall(call) = &row.item.body else {
            panic!("expected tool row")
        };
        check(call);
    }
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    store.try_write_nowait(WriteCmd::Batch(Vec::new())).unwrap();
    wait_for("the writer to take the blocked command", || async {
        (store.stats().queue_depth == 0).then_some(())
    })
    .await;
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match store.try_write_nowait(WriteCmd::Batch(Vec::new())) {
                Ok(()) => tokio::task::consume_budget().await,
                Err(StoreError::Full) => break,
                Err(error) => panic!("filling the store queue: {error}"),
            }
        }
    })
    .await
    .unwrap();

    let ItemBody::ToolCall(call) = &mut item.body else {
        unreachable!()
    };
    call.status = ToolStatus::Running;
    sink.project_tool_approval(item.clone());
    restart_event(&mut sub, |event| is_status(event, id, ToolStatus::Running)).await;
    let ItemBody::ToolCall(call) = &mut item.body else {
        unreachable!()
    };
    call.status = ToolStatus::Failed;
    sink.project_tool_approval(item);
    restart_event(&mut sub, |event| is_status(event, id, ToolStatus::Failed)).await;

    let raw = || {
        HarnessEvent::Event(EventKind::ApprovalResolved {
            request: fleet_core::RequestId::new(),
            decision: Decision::Selected {
                effect: DecisionEffect::AllowOnce,
                option: "allow".into(),
                message: None,
            },
        })
    };
    while sink.try_send(raw()) {}
    let mut allow = std::pin::pin!(async {
        sink.send_durable_with(|| Some(raw())).await.unwrap();
        sink.while_open(|| DecisionEffect::AllowOnce)
    });
    assert!(futures::poll!(&mut allow).is_pending());
    let answer = tokio::time::timeout(Duration::from_secs(1), allow).await;
    assert_eq!(
        answer.expect("automatic allow waited for display persistence"),
        Some(DecisionEffect::AllowOnce)
    );
    assert!(
        !store.has_room(1),
        "the writer queue must remain full until allow settles"
    );
    let ItemBody::ToolCall(call) = &mut final_item.body else {
        unreachable!()
    };
    call.status = ToolStatus::Failed;
    sink.project_tool_approval(final_item);
    tokio::time::timeout(WAIT, sink.send(HarnessEvent::Exited { error: None }))
        .await
        .unwrap()
        .unwrap();
    restart_event(&mut sub, |event| {
        is_status(event, final_id, ToolStatus::Failed)
    })
    .await;
    assert!(!store.has_room(1));
    db.execute_batch("ROLLBACK").unwrap();

    wait_for("session to exit", || async {
        (!rig.kernel.sessions.is_live(session)).then_some(())
    })
    .await;
    rig.resume(session).await;
    let transcript = rig
        .kernel
        .sessions
        .open_snapshot(session, 10, false)
        .await
        .unwrap();
    let statuses = [id, final_id, other_id].map(|tool| {
        let row = transcript
            .items
            .iter()
            .find(|item| item.id == tool)
            .unwrap();
        let ItemBody::ToolCall(call) = &row.body else {
            panic!("expected stored tool")
        };
        check(call);
        call.status
    });
    assert_eq!(
        statuses,
        [
            ToolStatus::AwaitingApproval,
            ToolStatus::Running,
            ToolStatus::Denied,
        ],
        "the transcript must contain raw statuses only"
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn approval_projection_preserves_order_after_cache_eviction() {
    use fleet_core::event::{EventKind, Item, ToolStatus};
    use fleet_harness::sink::{ApprovalDisplayUpdate, ApprovalItemOrder};
    use fleet_protocol::event::{EventBody, SubscriptionFilter};

    let rig = Rig::new().await;
    let session = rig.root().await;
    let sink = rig.probe.sink(session);
    let mut old = projected_tool(ToolStatus::Running);
    let mut retained = projected_tool(ToolStatus::Running);
    let mut latest = projected_tool(ToolStatus::Running);
    let mut sub = rig
        .kernel
        .deps
        .bus
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let first_order = std::cell::Cell::new(None);
    sink.emit(EventKind::ItemUpserted { item: old.clone() })
        .await
        .unwrap();
    restart_event(&mut sub, |event| {
        if let EventBody::Session { event, .. } = event
            && event.session == session
            && let EventKind::ItemUpserted { item } = &event.kind
            && item.id == old.id
        {
            first_order.set(item.order);
            return true;
        }
        false
    })
    .await;
    assert!(first_order.get().is_some());
    let position = ApprovalItemOrder::default();
    sink.send(HarnessEvent::ToolWithApprovalDisplay {
        item: retained.clone(),
        display: ToolStatus::Running,
        order: Some(position.clone()),
    })
    .await
    .unwrap();
    restart_event(&mut sub, |event| {
        if let EventBody::Session { event, .. } = event
            && event.session == session
            && let EventKind::ItemUpserted { item } = &event.kind
            && item.id == retained.id
        {
            assert!(item.order.is_some());
            assert_eq!(item.order, position.get());
            return true;
        }
        false
    })
    .await;
    for _ in 0..2048 {
        sink.emit(EventKind::ItemUpserted {
            item: projected_tool(ToolStatus::Running),
        })
        .await
        .unwrap();
    }
    sink.emit(EventKind::ItemUpserted {
        item: latest.clone(),
    })
    .await
    .unwrap();
    let latest_order = std::cell::Cell::new(None);
    restart_event(&mut sub, |event| {
        if let EventBody::Session { event, .. } = event
            && event.session == session
            && let EventKind::ItemUpserted { item } = &event.kind
            && item.id == latest.id
        {
            latest_order.set(item.order);
            return true;
        }
        false
    })
    .await;
    assert!(latest_order.get().is_some());

    let ItemBody::ToolCall(call) = &mut old.body else {
        unreachable!()
    };
    call.status = ToolStatus::Failed;
    let ItemBody::ToolCall(call) = &mut latest.body else {
        unreachable!()
    };
    call.status = ToolStatus::AwaitingApproval;
    sink.project_tool_approval(old.clone());
    sink.project_tool_approval(latest.clone());
    restart_event(&mut sub, |event| {
        if let EventBody::Session { event, .. } = event
            && event.session == session
            && let EventKind::ItemUpserted { item } = &event.kind
        {
            assert_ne!(item.id, old.id, "the forgotten item must not be published");
            if item.id == latest.id {
                assert_eq!(item.order, latest_order.get());
                return true;
            }
        }
        false
    })
    .await;
    let ItemBody::ToolCall(call) = &mut retained.body else {
        unreachable!()
    };
    call.status = ToolStatus::Failed;
    let retained_id = retained.id;
    sink.project_tool_approval(ApprovalDisplayUpdate {
        item: retained,
        order: Some(position.clone()),
    });
    restart_event(&mut sub, |event| {
        if let EventBody::Session { event, .. } = event
            && event.session == session
            && let EventKind::ItemUpserted { item } = &event.kind
            && item.id == retained_id
        {
            assert_eq!(item.order, position.get());
            assert!(
                matches!(&item.body, ItemBody::ToolCall(call) if call.status == ToolStatus::Failed)
            );
            return true;
        }
        false
    })
    .await;
    rig.kernel
        .sessions
        .open_snapshot(session, 10, false)
        .await
        .unwrap();
    let transcript = rig
        .kernel
        .sessions
        .transcript(
            session,
            PageRequest {
                limit: 10,
                after: None,
            },
        )
        .await
        .unwrap();
    let row = transcript
        .items
        .iter()
        .find(|item| item.id == old.id)
        .unwrap();
    assert_eq!(row.order, first_order.get());
    assert!(matches!(&row.body, ItemBody::ToolCall(call) if call.status == ToolStatus::Running));
    let row = transcript
        .items
        .iter()
        .find(|item| item.id == retained_id)
        .unwrap();
    assert_eq!(row.order, position.get());
    assert!(matches!(&row.body, ItemBody::ToolCall(call) if call.status == ToolStatus::Running));

    let previous_order = position.get().unwrap();
    let db_path = rig.kernel.deps.paths.db.clone();
    let new_order = tokio::task::spawn_blocking(move || {
        rusqlite::Connection::open(db_path)
            .unwrap()
            .query_row(
                "UPDATE items SET seq = (SELECT MAX(seq) + 1 FROM items WHERE session_id = ?1) \
                 WHERE session_id = ?1 AND item_id = ?2 RETURNING seq",
                rusqlite::params![
                    session.as_bytes().as_slice(),
                    retained_id.as_bytes().as_slice()
                ],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
    })
    .await
    .unwrap();
    let new_order = u64::try_from(new_order).unwrap();
    assert!(new_order > previous_order);
    let republished = Item {
        id: retained_id,
        ..projected_tool(ToolStatus::Running)
    };
    sink.send(HarnessEvent::ToolWithApprovalDisplay {
        item: republished.clone(),
        display: ToolStatus::Running,
        order: Some(position.clone()),
    })
    .await
    .unwrap();
    restart_event(&mut sub, |event| {
        if let EventBody::Session { event, .. } = event
            && event.session == session
            && let EventKind::ItemUpserted { item } = &event.kind
            && item.id == retained_id
        {
            assert_eq!(item.order, Some(new_order));
            return true;
        }
        false
    })
    .await;

    rig.kernel
        .sessions
        .open_snapshot(session, 10, false)
        .await
        .unwrap();
    let stale = ApprovalItemOrder::default();
    stale.remember(previous_order);
    sink.project_tool_approval(ApprovalDisplayUpdate {
        item: republished,
        order: Some(stale),
    });
    restart_event(&mut sub, |event| {
        if let EventBody::Session { event, .. } = event
            && event.session == session
            && let EventKind::ItemUpserted { item } = &event.kind
            && item.id == retained_id
        {
            assert_eq!(
                (position.get(), item.order),
                (Some(new_order), Some(new_order)),
                "the handle refreshes and the current raw position beats a stale snapshot"
            );
            return true;
        }
        false
    })
    .await;
    rig.kernel.shutdown().await;
}

async fn send_approval_projection(sink: &fleet_harness::EventSink, event: HarnessEvent) {
    if let HarnessEvent::ToolApprovalDisplay(item) = event {
        sink.project_tool_approval(item);
    } else {
        tokio::time::timeout(WAIT, sink.send(event))
            .await
            .unwrap()
            .unwrap();
    }
}

impl Rig {
    async fn set_notice_quiet(&self, value: u64) {
        let changes = crate::limits::LimitChanges::parse(&[fleet_protocol::LimitChange {
            key: "notice_quiet".into(),
            value: Some(value),
        }])
        .unwrap();
        self.inner()
            .deps
            .limits
            .set(changes, &crate::ctx::Caller::Person)
            .await
            .unwrap();
    }

    /// Starts `text` on `root` and waits until it sits in its native wait.
    async fn send_into_wait(&self, root: SessionId, text: &str) -> TurnId {
        let turn = self.send(root, text).await;
        wait_for("the native wait", || async {
            self.kernel.sessions.in_native_wait(root).then_some(())
        })
        .await;
        turn
    }

    /// Queues a report from a delegate `child` that root never had, as if it
    /// had just settled.
    fn report(&self, root: SessionId, child: SessionId) {
        self.report_generation(root, child, 1);
    }

    fn report_generation(&self, root: SessionId, child: SessionId, generation: u32) {
        let at = tokio::time::Instant::now().into_std();
        let limits = self.inner().limits();
        self.inner().state.lock().notices_of(root, at).add(
            super::state::NoticeEntry {
                child,
                generation,
                status: fleet_core::model::DelegationStatus::Completed,
                title: "late".into(),
                reason: None,
                retried: false,
                timing: ReportTiming::Queued(self.inner().deps.clock.now()),
                busy_steer_at: super::state::NoticeEntry::busy_deadline(
                    at,
                    limits.notice_quiet,
                    limits.notice_cap,
                ),
                hold: super::state::Hold::No,
            },
            at,
        );
    }

    fn queued(&self, root: SessionId) -> Vec<SessionId> {
        self.inner()
            .state
            .lock()
            .notices
            .get(&root)
            .map(|n| n.entries().iter().map(|e| e.child).collect())
            .unwrap_or_default()
    }
}

/// A notice was steered into a turn that ended before echoing it, and the
/// broker has not handled that turn end yet when a person's next turn takes
/// a later report. Committing that claim leaves the batch, unconfirmed
/// steer included, for the late turn end to hand back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_claim_committed_before_a_late_turn_end_keeps_its_unechoed_steer() {
    let (rig, root) = steer_rig().await;
    let child = rig.long_delegate(root).await;
    rig.send_into_wait(root, "!wait-drop").await;
    rig.finish(root, child).await;

    let (at_turn, release_turn) = rig.inner().gates.turn.arm(root);
    assert_eq!(
        rig.inner().deliver_now(root).await,
        Some(Delivery::Delivered)
    );
    at_turn.await.expect("the turn end waits");
    let late = SessionId::new();
    rig.report(root, late);
    let next = rig.send(root, "hello").await;
    rig.turn_ended(root, next).await;
    assert!(
        rig.user_texts(root)
            .await
            .iter()
            .any(|t| t.contains("late"))
    );

    let _ = release_turn.send(());
    wait_for("the unechoed steer handed back", || async {
        (rig.queued(root) == [child]).then_some(())
    })
    .await;
    rig.kernel.shutdown().await;
}

/// A turn end the broker handles late hands back only what was steered
/// into that turn: a notice steered into the turn running by then stays
/// with it (handing it back would steer it into that turn again).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_turn_end_leaves_the_next_turns_steer_alone() {
    let (rig, root) = steer_rig().await;
    let child = rig.long_delegate(root).await;
    rig.send_into_wait(root, "!wait-drop").await;
    rig.finish(root, child).await;

    let (at_first, release_first) = rig.inner().gates.turn.arm(root);
    assert_eq!(
        rig.inner().deliver_now(root).await,
        Some(Delivery::Delivered)
    );
    at_first.await.expect("the first turn end waits");
    let (at_second, release_second) = rig.inner().gates.turn.arm(root);
    rig.send_into_wait(root, "!wait-drop").await;
    let late = SessionId::new();
    rig.report(root, late);
    assert_eq!(
        rig.inner().deliver_now(root).await,
        Some(Delivery::Delivered)
    );

    let _ = release_first.send(());
    at_second.await.expect("the second turn end waits");
    assert_eq!(rig.queued(root), [child], "the second turn's steer stays");
    let _ = release_second.send(());
    wait_for("the second turn end hands its own back", || async {
        (rig.queued(root).len() == 2).then_some(())
    })
    .await;
    rig.kernel.shutdown().await;
}

/// A tab is parked and reopened while a notice steered into its last turn
/// is unechoed and that turn's end is still unhandled. The reopen queues
/// the report once (the steer is over), it leads the person's next turn
/// with a later one, and the late turn end hands nothing back to be
/// delivered again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reopen_ends_an_unechoed_steer_so_its_notice_comes_once() {
    let (rig, root) = steer_rig().await;
    let child = rig.long_delegate(root).await;
    rig.send_into_wait(root, "!wait-drop").await;
    rig.finish(root, child).await;

    let (at_turn, release_turn) = rig.inner().gates.turn.arm(root);
    assert_eq!(
        rig.inner().deliver_now(root).await,
        Some(Delivery::Delivered)
    );
    at_turn.await.expect("the turn end waits");
    rig.wait_state(root, &SessionState::Idle).await;
    rig.kernel.sessions.park(root).await.unwrap();
    rig.resume(root).await;
    assert_eq!(rig.queued(root), [child], "queued once, held");
    // Another report rides along: the person's turn does not repeat the
    // steer's text, so no echo of it settles the old steer.
    let late = SessionId::new();
    rig.report(root, late);

    rig.person_writes(root, "what happened?").await;
    rig.assert_report_leads_the_persons_turn(root, child).await;
    let _ = release_turn.send(());
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(rig.queued(root).is_empty(), "nothing handed back");
    rig.kernel.shutdown().await;
}

const DELEGATE_RETRY_INPUT: &str =
    "The provider refused your last turn. Continue where you left off.";

async fn retry_rig(cap: u32) -> (Rig, tokio::sync::mpsc::UnboundedReceiver<DispatchAttempt>) {
    retry_rig_with_option(cap, true).await
}

async fn retry_rig_with_option(
    cap: u32,
    delegate_retries: bool,
) -> (Rig, tokio::sync::mpsc::UnboundedReceiver<DispatchAttempt>) {
    retry_rig_with_limits(
        Limits {
            max_tree_concurrency: cap,
            ..quiet()
        },
        delegate_retries,
    )
    .await
}

async fn retry_rig_with_limits(
    limits: Limits,
    delegate_retries: bool,
) -> (Rig, tokio::sync::mpsc::UnboundedReceiver<DispatchAttempt>) {
    let rig = Rig::with_setup(
        Limits {
            idle_park_after: Duration::from_hours(1),
            ..limits
        },
        None,
        true,
        None,
        delegate_retries,
    )
    .await;
    enable_cutover(&rig).await;
    let (dispatch, attempts) = tokio::sync::mpsc::unbounded_channel();
    *rig.probe.dispatch.lock() = Some(dispatch);
    (rig, attempts)
}

async fn retry_dispatch(
    attempts: &mut tokio::sync::mpsc::UnboundedReceiver<DispatchAttempt>,
) -> DispatchAttempt {
    tokio::time::timeout(WAIT, attempts.recv())
        .await
        .expect("the delegate did not dispatch a turn")
        .unwrap()
}

async fn retry_delegate(
    rig: &Rig,
    parent: SessionId,
    attempts: &mut tokio::sync::mpsc::UnboundedReceiver<DispatchAttempt>,
    prompt: &str,
    failures: u8,
) -> SessionId {
    let (out, (session, turn)) = tokio::join!(
        rig.tool(
            parent,
            "fleet_delegate",
            json!({"agent": format!("fake:chunks=1,steer=1,dispatch_gate=1,retry_failures={failures}"), "prompt": prompt}),
        ),
        async {
            let attempt = retry_dispatch(attempts).await;
            attempt.reply.send(Ok(())).unwrap();
            (attempt.session, attempt.turn)
        },
    );
    let child = out["delegate"].as_str().unwrap().parse().unwrap();
    assert_eq!(session, child);
    rig.turn_ended(child, turn).await;
    child
}

async fn retry_record(
    rig: &Rig,
    parent: SessionId,
    child: SessionId,
) -> fleet_core::model::Delegation {
    wait_for("the broker's idle or terminal delegation", || async {
        rig.kernel
            .broker
            .list(parent, PageRequest::default())
            .await
            .unwrap()
            .items
            .into_iter()
            .find(|record| record.child == child && record.phase == DelegationPhase::Idle)
    })
    .await
}

/// The broker updates its records just after the store commits a settlement,
/// and a retry wait is `Idle` too: wait for the final status.
async fn settled_record(
    rig: &Rig,
    parent: SessionId,
    child: SessionId,
) -> fleet_core::model::Delegation {
    wait_for("the broker's settled delegation", || async {
        let record = retry_record(rig, parent, child).await;
        record.status.is_terminal().then_some(record)
    })
    .await
}

async fn assert_retry_wait(rig: &Rig, parent: SessionId, child: SessionId) {
    assert_wait_count(rig, parent, child, 0).await;
}

async fn assert_wait_count(rig: &Rig, parent: SessionId, child: SessionId, count: u32) {
    let record = retry_record(rig, parent, child).await;
    assert_eq!(
        record.status,
        DelegationStatus::Running,
        "a hinted failure must stay active until its retry"
    );
    assert_eq!(
        record.results,
        [] as [fleet_core::model::DelegationResult; 0]
    );
    assert!(rig.inner().deliver_now(parent).await.is_none());
    assert_eq!(rig.mentions(parent, child).await, 0);
    assert_eq!(rig.kernel.broker.tree_stats(parent).running, count);
}

async fn advance_retry_time(delay: Duration) {
    tokio::time::pause();
    tokio::time::advance(delay).await;
    tokio::time::resume();
}

async fn advance_retry_step(attempt: u32, child: SessionId) {
    let delay = crate::scheduled::short_retry_delay(attempt, child);
    advance_retry_time(Duration::from_millis(delay.try_into().unwrap())).await;
}

fn assert_retry_input(attempt: &DispatchAttempt) {
    assert_eq!(
        attempt.input.content.last(),
        TurnInput::text(DELEGATE_RETRY_INPUT).content.last()
    );
}

async fn retry_generation(
    rig: &Rig,
    parent: SessionId,
    child: SessionId,
) -> fleet_store::broker_delivery::Generation {
    use fleet_store::broker_delivery::{GenerationId, generation};

    let id = GenerationId {
        parent,
        child,
        generation: 1,
    };
    rig.kernel
        .deps
        .store
        .read(move |conn| Ok(generation(conn, id)?.unwrap()))
        .await
        .unwrap()
}

async fn retry_parent_stopped(rig: &Rig, parent: SessionId) {
    use crate::sessions::SessionHooks;

    super::Hooks(Arc::downgrade(rig.inner())).session_ended(stopped(parent));
    drain_broker_events(rig.inner()).await;
    assert_eq!(rig.away(parent), Some(Away::Stopped));
}

async fn wait_for_retry_settlement(rig: &Rig, parent: SessionId, child: SessionId) {
    use fleet_store::broker_delivery::GenerationState;

    wait_for("the delegation's terminal result", || async {
        let original = retry_generation(rig, parent, child).await;
        (original.state == GenerationState::Settled).then_some(())
    })
    .await;
}

async fn retry_parent_reopened(rig: &Rig, parent: SessionId) {
    let id = ReopenId(u64::MAX);
    rig.inner()
        .hold_undelivered(
            parent,
            Reopen {
                id,
                was_stopped: true,
            },
        )
        .await;
    rig.inner().reopen_ended(parent, id);
    assert_eq!(rig.away(parent), None);
}

#[tokio::test]
async fn reopening_a_parked_delegate_without_input_keeps_its_due_retry() {
    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    assert_retry_wait(&rig, parent, child).await;
    rig.kernel.sessions.park(child).await.unwrap();
    assert_eq!(rig.state(child).await, SessionState::Parked);
    let kernel = Arc::clone(&rig.kernel);
    let (opening, release_open) = kernel.sessions.reopen_opened_pause().arm(child);
    let reopen = tokio::spawn(async move {
        kernel
            .sessions
            .resume(&RequestCtx::internal(), child, StopScope::Session)
            .await
    });
    tokio::time::timeout(WAIT, opening).await.unwrap().unwrap();
    assert!(rig.kernel.sessions.has_slot(child));
    assert!(!rig.kernel.sessions.is_live(child));
    let (sending, send) = rig.inner().gates.resume_sending.arm(child);
    let (mut finished, release_finished) = rig.inner().gates.resume_finished.arm(child);
    advance_retry_step(1, child).await;
    tokio::time::timeout(WAIT, sending).await.unwrap().unwrap();
    send.send(()).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(500), &mut finished)
            .await
            .is_err()
    );
    assert!(attempts.try_recv().is_err());
    release_open.send(()).unwrap();
    tokio::time::timeout(WAIT, reopen)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(rig.kernel.sessions.is_live(child));
    let retry = retry_dispatch(&mut attempts).await;
    assert_eq!(retry.session, child);
    assert_retry_input(&retry);
    retry.reply.send(Ok(())).unwrap();
    tokio::time::timeout(WAIT, finished).await.unwrap().unwrap();
    release_finished.send(()).unwrap();
    rig.turn_ended(child, retry.turn).await;
    assert_retry_report(
        &rig,
        parent,
        child,
        DelegationStatus::Completed,
        "completed",
    )
    .await;
    assert!(attempts.try_recv().is_err());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn parent_stop_settles_retry_after_child_reopen() {
    for install in [true, false] {
        let (rig, mut attempts) = retry_rig(1).await;
        let parent = rig.root().await;
        let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
        assert_retry_wait(&rig, parent, child).await;
        let inner = rig.inner();
        let mut reopen = inner
            .begin_reopened_owner(child, retry_owner(&rig, child).await)
            .await
            .unwrap();
        assert!(retry_owner(&rig, child).await.reopening);
        retry_parent_stopped(&rig, parent).await;
        wait_for("the delegation's terminal result", || async {
            (inner.gates.retry_reopen_checks.load(Ordering::Relaxed) >= 2).then_some(())
        })
        .await;
        if install {
            assert!(
                inner
                    .install_reopened_owner(child, reopen)
                    .await
                    .unwrap()
                    .is_some()
            );
        } else {
            reopen.abort().await;
        }
        assert!(!retry_owner(&rig, child).await.reopening);
        wait_for_retry_settlement(&rig, parent, child).await;
        retry_parent_reopened(&rig, parent).await;
        rig.person_writes(parent, "what happened?").await;
        assert_retry_report(
            &rig,
            parent,
            child,
            DelegationStatus::Failed,
            "failed (503)",
        )
        .await;
        assert!(attempts.try_recv().is_err());
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn parent_stop_prevents_retry_for_a_queued_failure() {
    use crate::sessions::SessionHooks;

    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let inner = rig.inner();
    let (ending, apply_end) = inner.gates.turn.arm_any();
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    tokio::time::timeout(WAIT, ending).await.unwrap().unwrap();
    super::Hooks(Arc::downgrade(inner)).session_ended(stopped(parent));
    assert_eq!(rig.away(parent), Some(Away::Stopped));
    retry_parent_reopened(&rig, parent).await;
    apply_end.send(()).unwrap();
    drain_broker_events(inner).await;
    let record = retry_record(&rig, parent, child).await;
    assert_eq!(record.status, DelegationStatus::Failed);
    assert_retry_report(
        &rig,
        parent,
        child,
        DelegationStatus::Failed,
        "failed (503)",
    )
    .await;
    advance_retry_step(1, child).await;
    assert!(attempts.try_recv().is_err());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn accepted_interrupt_prevents_delegate_retry() {
    for (late, accepted) in [(false, true), (true, true), (true, false)] {
        let (rig, mut attempts) = retry_rig(1).await;
        let parent = rig.root().await;
        let (out, first) = tokio::join!(
            rig.tool(
                parent,
                "fleet_delegate",
                json!({
                    "agent": "fake:chunks=1,steer=1,dispatch_gate=1",
                    "prompt": "!wait\n!fail-retry 503",
                })
            ),
            async {
                let first = retry_dispatch(&mut attempts).await;
                first.reply.send(Ok(())).unwrap();
                (first.session, first.turn)
            },
        );
        let (child, turn) = first;
        assert_eq!(out["delegate"], child.to_string());
        wait_for("the delegate enters native wait", || async {
            rig.kernel.sessions.in_native_wait(child).then_some(())
        })
        .await;
        let (probe, interrupt) = tokio::sync::oneshot::channel();
        *rig.probe.interrupt.lock() = Some(probe);
        let kernel = Arc::clone(&rig.kernel);
        let command = tokio::spawn(async move { kernel.sessions.interrupt(child).await });
        let (reply, handle) = tokio::time::timeout(WAIT, interrupt)
            .await
            .unwrap()
            .unwrap();
        if late {
            handle
                .steer(TurnInput::text("finish the turn"))
                .await
                .unwrap();
            rig.turn_ended(child, turn).await;
            assert_retry_wait(&rig, parent, child).await;
        }
        reply
            .send(if accepted {
                Ok(())
            } else {
                Err(HarnessError::Busy)
            })
            .unwrap();
        assert_eq!(command.await.unwrap().is_ok(), accepted);
        if !late {
            handle
                .steer(TurnInput::text("finish the turn"))
                .await
                .unwrap();
            rig.turn_ended(child, turn).await;
        }
        if accepted {
            assert_retry_report(
                &rig,
                parent,
                child,
                DelegationStatus::Failed,
                "failed (503)",
            )
            .await;
            advance_retry_step(1, child).await;
            assert!(attempts.try_recv().is_err());
        } else {
            advance_retry_step(1, child).await;
            let attempt = retry_dispatch(&mut attempts).await;
            assert_retry_input(&attempt);
            attempt.reply.send(Ok(())).unwrap();
            rig.turn_ended(child, attempt.turn).await;
            assert_retry_report(
                &rig,
                parent,
                child,
                DelegationStatus::Completed,
                "completed",
            )
            .await;
        }
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn delegate_retry_respects_queue_limits() {
    for full_queue in [true, false] {
        let (rig, mut attempts) = retry_rig_with_limits(
            Limits {
                max_tree_concurrency: 1,
                max_tree_queue: if full_queue { 1 } else { 2 },
                max_queued_bytes: if full_queue {
                    quiet().max_queued_bytes
                } else {
                    DELEGATE_RETRY_INPUT.len() as u64 - 1
                },
                ..quiet()
            },
            true,
        )
        .await;
        let parent = rig.root().await;
        let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
        assert_retry_wait(&rig, parent, child).await;
        let _holder = rig.delegate(parent, "fake:chunks=1,steer=1", "!wait").await;
        if full_queue {
            rig.tool(
                parent,
                "fleet_delegate",
                json!({"agent": "fake", "prompt": "!wait"}),
            )
            .await;
        }
        let before = rig.kernel.broker.tree_stats(parent).queued;
        let bytes = rig.inner().state.lock().queued_bytes;
        assert_eq!(before, u32::from(full_queue));
        advance_retry_step(1, child).await;
        let queued = wait_for("the delegation's terminal result", || async {
            let count = rig.kernel.broker.tree_stats(parent).queued;
            (count != before || rig.delegation_settled(parent, child).await).then_some(count)
        })
        .await;
        assert_eq!(queued, before);
        assert_eq!(rig.inner().state.lock().queued_bytes, bytes);
        assert_retry_report(
            &rig,
            parent,
            child,
            DelegationStatus::Failed,
            "failed (503)",
        )
        .await;
        assert!(attempts.try_recv().is_err());
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn queued_send_replaces_its_delegate_retry() {
    use super::state::Job;

    let (rig, mut attempts) = retry_rig_with_limits(
        Limits {
            max_tree_concurrency: 1,
            max_tree_queue: 1,
            ..quiet()
        },
        true,
    )
    .await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    assert_retry_wait(&rig, parent, child).await;
    let holder = rig.delegate(parent, "fake:chunks=1,steer=1", "!wait").await;
    advance_retry_step(1, child).await;
    wait_for("one retry is queued", || async {
        (rig.kernel.broker.tree_stats(parent).queued == 1).then_some(())
    })
    .await;
    let mut send = retry_person_send(&rig, child);
    tokio::select! {
        result = &mut send => {
            result.unwrap().unwrap();
            unreachable!();
        }
        () = wait_for("the send is queued", || async {
            let state = rig.inner().state.lock();
            let queue = &state.trees[&parent].queue;
            queue.iter().any(|job| matches!(job, Job::Person(_)) && job.owner() == child).then_some(())
        }) => {}
    }
    assert_eq!(rig.kernel.broker.tree_stats(parent).queued, 1);
    release_retry_holder(&rig, holder).await;
    finish_retry_competitor(&rig, parent, child, &mut attempts, send, true).await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn delegate_preflight_refusal_releases_its_retry_slot() {
    for managed_stdio in [false, true] {
        let (rig, mut attempts) = retry_rig(1).await;
        let parent = rig.root().await;
        let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
        assert_retry_wait(&rig, parent, child).await;
        rig.kernel.sessions.park(child).await.unwrap();
        if managed_stdio {
            rig.kernel
                .sessions
                .mark_managed_stdio_exit_unconfirmed(child);
        } else {
            *rig.probe.refuse_open_launch.lock() = Some(child);
        }
        assert_retry_refusal_releases_slot(&rig, parent, child, &mut attempts).await;
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn delegate_retry_releases_its_slot_when_staging_times_out() {
    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    assert_retry_wait(&rig, parent, child).await;
    *rig.probe.stage_timeout.lock() = Some(child);
    assert_retry_refusal_releases_slot(&rig, parent, child, &mut attempts).await;
    assert!(rig.probe.stage_timeout.lock().is_none());
    rig.kernel.shutdown().await;
}

async fn assert_retry_refusal_releases_slot(
    rig: &Rig,
    parent: SessionId,
    child: SessionId,
    attempts: &mut tokio::sync::mpsc::UnboundedReceiver<DispatchAttempt>,
) {
    let before = retry_owner(rig, child).await;
    let (sending, release) = rig.inner().gates.resume_sending.arm(child);
    let (finished, release_finished) = rig.inner().gates.resume_finished.arm(child);
    advance_retry_step(1, child).await;
    tokio::time::timeout(WAIT, sending).await.unwrap().unwrap();
    let queued = rig
        .tool(
            parent,
            "fleet_delegate",
            json!({"agent": "fake:chunks=1,dispatch_gate=1", "prompt": "finish the turn"}),
        )
        .await;
    assert_eq!(queued["status"], "queued");
    release.send(()).unwrap();
    tokio::time::timeout(WAIT, finished).await.unwrap().unwrap();
    release_finished.send(()).unwrap();
    let restored = retry_owner(rig, child).await;
    assert!(!restored.slot_held);
    assert!(restored.wait.is_none() || restored.wait == before.wait);
    let next = tokio::time::timeout(WAIT, attempts.recv())
        .await
        .ok()
        .flatten();
    assert_eq!(
        next.as_ref().map(|attempt| json!(attempt.session)),
        Some(queued["delegate"].clone())
    );
    let next = next.unwrap();
    next.reply.send(Ok(())).unwrap();
    rig.turn_ended(next.session, next.turn).await;
    wait_for_retry_settlement(rig, parent, child).await;
    assert!(!retry_owner(rig, child).await.slot_held);
}

#[tokio::test]
async fn parent_followup_refusal_leaves_the_delegate_retry_wait_intact() {
    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    assert_retry_wait(&rig, parent, child).await;
    let before = retry_owner(&rig, child).await;
    let refused = rig
        .kernel
        .broker
        .tool_host(parent)
        .call(
            ToolCallCtx::default(),
            "fleet_delegate_message",
            json!({"delegate": child, "message": "finish the turn"}),
        )
        .await;
    let out: Value = serde_json::from_str(&refused.text).unwrap();
    assert_eq!(out["error"]["code"], "delegate_retry_wait");
    assert!(refused.is_error);
    assert_eq!(out["error"]["retryable"], true);
    assert_eq!(
        out["error"]["message"],
        "This delegate is waiting to retry a failed turn. Fleet did not send your message. You can send it again after the wait ends."
    );
    assert_eq!(retry_owner(&rig, child).await, before);
    let stats = rig.kernel.broker.tree_stats(parent);
    assert_eq!((stats.running, stats.queued), (0, 0));
    assert!(attempts.try_recv().is_err());
    advance_retry_step(1, child).await;
    let retry = retry_dispatch(&mut attempts).await;
    assert_eq!(retry.session, child);
    assert_retry_input(&retry);
    retry.reply.send(Ok(())).unwrap();
    rig.turn_ended(child, retry.turn).await;
    assert!(attempts.try_recv().is_err());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn undelivered_parent_followup_reports_its_own_failure() {
    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let (ending, apply_end) = rig.inner().gates.turn.arm_any();
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    tokio::time::timeout(WAIT, ending).await.unwrap().unwrap();
    let accepted = rig
        .tool(
            parent,
            "fleet_delegate_message",
            json!({"delegate": child, "message": "finish the turn"}),
        )
        .await;
    let id = accepted["followup_id"]
        .as_str()
        .unwrap()
        .parse::<uuid::Uuid>()
        .unwrap();
    apply_end.send(()).unwrap();
    let notice = tokio::time::timeout(WAIT, async {
        loop {
            let notice = rig
                .kernel
                .deps
                .store
                .read(move |conn| {
                    Ok(
                        fleet_store::items::page(conn, parent, &fleet_store::Page::default())?
                            .rows
                            .into_iter()
                            .find_map(|row| {
                                if row.item.id.as_uuid() == id
                                    && let ItemBody::Notice(notice) = row.item.body
                                {
                                    return Some(notice.code);
                                }
                                None
                            }),
                    )
                })
                .await
                .unwrap();
            if let Some(notice) = notice {
                break notice;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .ok();
    assert_eq!(notice.as_deref(), Some("followup_requires_new_request"));
    assert!(attempts.try_recv().is_err());
    assert_retry_wait(&rig, parent, child).await;
    advance_retry_step(1, child).await;
    let retry = retry_dispatch(&mut attempts).await;
    assert_eq!(retry.session, child);
    assert_retry_input(&retry);
    retry.reply.send(Ok(())).unwrap();
    rig.turn_ended(child, retry.turn).await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn closing_a_parked_parent_cancels_its_delegate_retry() {
    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    assert_retry_wait(&rig, parent, child).await;
    rig.kernel.sessions.park(parent).await.unwrap();
    assert_eq!(rig.state(parent).await, SessionState::Parked);
    rig.kernel
        .sessions
        .update(parent, None, Some(true), None)
        .await
        .unwrap();
    drain_broker_events(rig.inner()).await;
    advance_retry_step(1, child).await;
    let dispatch = tokio::select! {
        attempt = attempts.recv() => attempt,
        () = wait_for_retry_settlement(&rig, parent, child) => None,
    };
    assert!(dispatch.is_none());
    assert_eq!(rig.state(parent).await, SessionState::Parked);
    assert_eq!(
        settled_record(&rig, parent, child).await.status,
        DelegationStatus::Failed
    );
    assert_eq!(rig.kernel.broker.tree_stats(parent).running, 0);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn parent_stop_ends_a_sleeping_delegate_retry() {
    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    assert_retry_wait(&rig, parent, child).await;
    let other = rig.delegate(parent, "fake:chunks=1,steer=1", "!wait").await;
    retry_parent_stopped(&rig, parent).await;
    wait_for_retry_settlement(&rig, parent, child).await;
    assert_eq!(rig.kernel.broker.tree_stats(parent).running, 1);
    assert!(matches!(
        rig.state(other).await,
        SessionState::Running { .. }
    ));
    assert_eq!(rig.mentions(parent, child).await, 0);
    retry_parent_reopened(&rig, parent).await;
    advance_retry_step(1, child).await;
    rig.person_writes(parent, "what happened?").await;
    assert_retry_report(
        &rig,
        parent,
        child,
        DelegationStatus::Failed,
        "failed (503)",
    )
    .await;
    assert!(attempts.try_recv().is_err());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn parent_stop_removes_a_queued_delegate_retry() {
    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    assert_retry_wait(&rig, parent, child).await;
    let other = rig.delegate(parent, "fake:chunks=1,steer=1", "!wait").await;
    advance_retry_step(1, child).await;
    wait_for("one running retry and one queued retry", || async {
        (rig.kernel.broker.tree_stats(parent).queued == 1).then_some(())
    })
    .await;
    retry_parent_stopped(&rig, parent).await;
    wait_for_retry_settlement(&rig, parent, child).await;
    assert_eq!(rig.kernel.broker.tree_stats(parent).queued, 0);
    assert_eq!(rig.kernel.broker.tree_stats(parent).running, 1);
    let SessionState::Running { turn } = rig.state(other).await else {
        unreachable!()
    };
    rig.kernel
        .sessions
        .steer(other, TurnInput::text("finish the turn"))
        .await
        .unwrap();
    rig.turn_ended(other, turn).await;
    retry_parent_reopened(&rig, parent).await;
    rig.person_writes(parent, "what happened?").await;
    assert_retry_report(
        &rig,
        parent,
        child,
        DelegationStatus::Failed,
        "failed (503)",
    )
    .await;
    assert!(attempts.try_recv().is_err());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn parent_stop_resolves_an_unsent_delegate_retry() {
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    assert_retry_wait(&rig, parent, child).await;
    let (at_dispatch, proceed) = rig.kernel.sessions.verdicts_pause().arm(child);
    advance_retry_step(1, child).await;
    tokio::time::timeout(WAIT, at_dispatch)
        .await
        .unwrap()
        .unwrap();
    let owner = rig
        .kernel
        .deps
        .store
        .read(move |conn| owner_snapshot(conn, child))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(owner.phase, OwnerPhase::Reserved);
    assert!(owner.slot_held);
    assert!(attempts.try_recv().is_err());
    retry_parent_stopped(&rig, parent).await;
    retry_parent_reopened(&rig, parent).await;
    let (finished, release) = rig.inner().gates.resume_finished.arm(child);
    proceed.send(()).unwrap();
    let attempted = tokio::time::timeout(WAIT, async {
        tokio::select! {
            reached = finished => { reached.unwrap(); None }
            dispatch = attempts.recv() => dispatch,
        }
    })
    .await
    .unwrap();
    let _ = release.send(());
    assert!(attempted.is_none());
    wait_for_retry_settlement(&rig, parent, child).await;
    assert_eq!(rig.kernel.broker.tree_stats(parent).running, 0);
    assert_retry_report(
        &rig,
        parent,
        child,
        DelegationStatus::Failed,
        "failed (503)",
    )
    .await;
    assert!(attempts.try_recv().is_err());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn parent_reopen_does_not_restore_a_cancelled_delegate_retry() {
    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    assert_retry_wait(&rig, parent, child).await;
    let (_reached, settle) = rig.inner().persist.before_settle.arm(child);
    retry_parent_stopped(&rig, parent).await;
    retry_parent_reopened(&rig, parent).await;
    settle.send(()).unwrap();
    advance_retry_step(1, child).await;
    let retry_dispatch_count = tokio::select! {
        () = wait_for_retry_settlement(&rig, parent, child) => 0,
        attempt = retry_dispatch(&mut attempts) => {
            assert_retry_input(&attempt);
            1
        }
    };
    assert_eq!(retry_dispatch_count, 0);
    assert_retry_report(
        &rig,
        parent,
        child,
        DelegationStatus::Failed,
        "failed (503)",
    )
    .await;
    assert!(attempts.try_recv().is_err());
    rig.kernel.shutdown().await;
}

async fn release_retry_holder(rig: &Rig, holder: SessionId) {
    let SessionState::Running { turn } = rig.state(holder).await else {
        unreachable!()
    };
    rig.kernel
        .sessions
        .steer(holder, TurnInput::text("finish the turn"))
        .await
        .unwrap();
    rig.turn_ended(holder, turn).await;
}

fn retry_person_send(
    rig: &Rig,
    child: SessionId,
) -> tokio::task::JoinHandle<crate::error::ServiceResult<ResponseBody>> {
    retry_person_send_input(rig, child, "!wait")
}

fn retry_person_send_input(
    rig: &Rig,
    child: SessionId,
    text: &str,
) -> tokio::task::JoinHandle<crate::error::ServiceResult<ResponseBody>> {
    retry_person_turn(rig, child, TurnInput::text(text))
}

fn retry_person_turn(
    rig: &Rig,
    child: SessionId,
    input: TurnInput,
) -> tokio::task::JoinHandle<crate::error::ServiceResult<ResponseBody>> {
    person_send_input(rig, child, input, false)
}

fn person_send_input(
    rig: &Rig,
    child: SessionId,
    input: TurnInput,
    replayed_turn_replies: bool,
) -> tokio::task::JoinHandle<crate::error::ServiceResult<ResponseBody>> {
    use fleet_protocol::request::{RequestMeta, SendOptions, SendTurnIfBusy};

    let kernel = Arc::clone(&rig.kernel);
    tokio::spawn(async move {
        kernel
            .handle(
                &RequestCtx {
                    replayed_turn_replies,
                    queued_turn_replies: replayed_turn_replies,
                    caller: crate::ctx::Caller::Person,
                    meta: RequestMeta::idempotent("stopped-send"),
                    ..RequestCtx::internal()
                },
                RequestBody::SendTurn {
                    session: child,
                    input,
                    options: SendOptions::default(),
                    if_busy: SendTurnIfBusy::Queue,
                    source_label: None,
                },
            )
            .await
    })
}

async fn retry_owner(rig: &Rig, child: SessionId) -> fleet_store::broker_delivery::OwnerSnapshot {
    use fleet_store::broker_delivery::owner_snapshot;

    rig.kernel
        .deps
        .store
        .read(move |conn| owner_snapshot(conn, child))
        .await
        .unwrap()
        .unwrap()
}

fn refuse_retry_competitor(rig: &Rig, child: SessionId) {
    let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
    db.busy_timeout(WAIT).unwrap();
    db.execute_batch(&format!(
        "CREATE TRIGGER refuse_wake_input BEFORE INSERT ON broker_delivery_inputs
         WHEN NEW.parent_id = X'{}' AND NEW.steer_id = zeroblob(16)
         BEGIN SELECT RAISE(ABORT, 'synthetic acceptance refusal'); END;",
        child.as_uuid().simple(),
    ))
    .unwrap();
}

async fn finish_retry_competitor(
    rig: &Rig,
    parent: SessionId,
    child: SessionId,
    attempts: &mut tokio::sync::mpsc::UnboundedReceiver<DispatchAttempt>,
    send: tokio::task::JoinHandle<crate::error::ServiceResult<ResponseBody>>,
    commit: bool,
) {
    if commit {
        let attempt = retry_dispatch(attempts).await;
        assert_eq!(attempt.session, child);
        assert_eq!(
            attempt.input.content.last(),
            TurnInput::text("!wait").content.last()
        );
        assert_eq!(rig.kernel.broker.tree_stats(parent).running, 1);
        attempt.reply.send(Ok(())).unwrap();
        assert!(
            matches!(send.await.unwrap().unwrap(), ResponseBody::TurnStarted { turn } if turn == attempt.turn)
        );
        rig.finish_start_batch(child, attempt.turn).await;
        release_retry_holder(rig, child).await;
        assert_retry_report(rig, parent, child, DelegationStatus::Completed, "completed").await;
    } else {
        assert!(send.await.unwrap().unwrap_err().not_sent);
        assert_retry_report(rig, parent, child, DelegationStatus::Failed, "failed (503)").await;
    }
    assert_eq!(rig.kernel.broker.tree_stats(parent).running, 0);
    assert!(attempts.try_recv().is_err());
}

#[tokio::test]
async fn queued_person_send_takes_precedence_over_a_delegate_retry() {
    use super::state::Job;

    for commit in [true, false] {
        let (rig, mut attempts) = retry_rig(1).await;
        let parent = rig.root().await;
        let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
        assert_retry_wait(&rig, parent, child).await;
        let holder = rig.delegate(parent, "fake:chunks=1,steer=1", "!wait").await;
        let send = retry_person_send(&rig, child);
        wait_for("the send is queued", || async {
            rig.inner().state.lock().trees[&parent]
                .queue
                .iter()
                .any(|job| matches!(job, Job::Person(_)) && job.owner() == child)
                .then_some(())
        })
        .await;
        advance_retry_step(1, child).await;
        drain_broker_events(rig.inner()).await;
        let retry_job_count = rig.inner().state.lock().trees[&parent]
            .queue
            .iter()
            .filter(|job| matches!(job, Job::Resume(_)) && job.owner() == child)
            .count();
        assert_eq!(retry_job_count, 0);
        assert_eq!(rig.kernel.broker.tree_stats(parent).queued, 1);
        if !commit {
            refuse_retry_competitor(&rig, child);
        }
        release_retry_holder(&rig, holder).await;
        finish_retry_competitor(&rig, parent, child, &mut attempts, send, commit).await;
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn reserved_input_takes_precedence_over_a_delegate_retry() {
    use fleet_store::broker_delivery::OwnerPhase;

    for commit in [true, false] {
        let (rig, mut attempts) = retry_rig(2).await;
        let parent = rig.root().await;
        let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
        assert_retry_wait(&rig, parent, child).await;
        let (claimed, proceed) = rig.inner().gates.person_wake_claimed.arm(child);
        let send = retry_person_send(&rig, child);
        tokio::time::timeout(WAIT, claimed).await.unwrap().unwrap();
        let owner = retry_owner(&rig, child).await;
        assert_eq!(owner.phase, OwnerPhase::Reserved);
        assert!(owner.slot_held);
        advance_retry_step(1, child).await;
        drain_broker_events(rig.inner()).await;
        let retry_is_held = rig.inner().state.lock().runs[&child]
            .queued_followup
            .is_some();
        assert!(!retry_is_held);
        assert_eq!(rig.kernel.broker.tree_stats(parent).queued, 0);
        assert_eq!(retry_owner(&rig, child).await, owner);
        assert!(attempts.try_recv().is_err());
        if !commit {
            refuse_retry_competitor(&rig, child);
        }
        proceed.send(()).unwrap();
        finish_retry_competitor(&rig, parent, child, &mut attempts, send, commit).await;
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn unknown_competing_dispatch_keeps_its_owner_and_slot() {
    use fleet_store::broker_delivery::{GenerationState, OwnerPhase};

    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    assert_retry_wait(&rig, parent, child).await;
    let send = retry_person_send(&rig, child);
    let attempt = retry_dispatch(&mut attempts).await;
    assert_eq!(attempt.session, child);
    attempt
        .reply
        .send(Err(HarnessError::Timeout("dispatch")))
        .unwrap();
    assert!(!send.await.unwrap().unwrap_err().not_sent);
    let unresolved = retry_owner(&rig, child).await;
    assert_eq!(unresolved.phase, OwnerPhase::Unresolved);
    retry_parent_stopped(&rig, parent).await;
    advance_retry_step(1, child).await;
    drain_broker_events(rig.inner()).await;
    let after = retry_owner(&rig, child).await;
    assert_eq!(after, unresolved);
    assert!(after.slot_held);
    let original = retry_generation(&rig, parent, child).await;
    assert_eq!(original.state, GenerationState::Active);
    assert!(!original.report);
    assert_eq!(rig.kernel.broker.tree_stats(parent).running, 1);
    assert!(attempts.try_recv().is_err());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn queued_report_wake_takes_precedence_over_a_delegate_retry() {
    use super::state::Job;

    for commit in [true, false] {
        let (rig, mut attempts) = retry_rig(1).await;
        let parent = rig.root().await;
        let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
        assert_retry_wait(&rig, parent, child).await;
        let holder = rig.delegate(parent, "fake:chunks=1,steer=1", "!wait").await;
        let reported = rig.root().await;
        let inner = rig.inner();
        let report = commit_test_report(inner, child, reported).await;
        rig.report(child, reported);
        {
            let mut state = inner.state.lock();
            inner.interest_changed(&state, child);
            state.runs.get_mut(&child).unwrap().wake_queued = true;
            state.push_job(parent, Job::Wake { parent: child }, false);
        }
        advance_retry_step(1, child).await;
        drain_broker_events(inner).await;
        let retry_job_count = inner.state.lock().trees[&parent]
            .queue
            .iter()
            .filter(|job| matches!(job, Job::Resume(_)) && job.owner() == child)
            .count();
        assert_eq!(retry_job_count, 0);
        assert!(inner.state.lock().runs[&child].wake_queued);
        assert_eq!(rig.kernel.broker.tree_stats(parent).queued, 1);
        let before = retry_owner(&rig, child).await;
        assert!(!before.slot_held);
        if !commit {
            refuse_retry_competitor(&rig, child);
        }
        release_retry_holder(&rig, holder).await;
        if commit {
            let attempt = retry_dispatch(&mut attempts).await;
            assert_eq!(attempt.session, child);
            assert_ne!(
                attempt.input.content.last(),
                TurnInput::text(DELEGATE_RETRY_INPUT).content.last()
            );
            assert_eq!(rig.kernel.broker.tree_stats(parent).running, 1);
            attempt.reply.send(Ok(())).unwrap();
            rig.turn_ended(child, attempt.turn).await;
            assert_retry_report(
                &rig,
                parent,
                child,
                DelegationStatus::Completed,
                "completed",
            )
            .await;
            assert!(
                accepted_test_report(&inner.deps.store, report)
                    .await
                    .is_some()
            );
        } else {
            assert_retry_report(
                &rig,
                parent,
                child,
                DelegationStatus::Failed,
                "failed (503)",
            )
            .await;
            assert!(
                accepted_test_report(&inner.deps.store, report)
                    .await
                    .is_none()
            );
        }
        assert!(attempts.try_recv().is_err());
        assert_eq!(rig.kernel.broker.tree_stats(parent).running, 0);
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn late_recovery_leaves_a_live_delegate_retry_wait() {
    use fleet_store::broker_delivery::{GenerationState, TransportProcess};

    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    assert_retry_wait(&rig, parent, child).await;
    let before = retry_owner(&rig, child).await;
    rig.kernel
        .broker
        .reconcile_process_recovery(
            [TransportProcess {
                pid: 11,
                start_time: 101,
            }]
            .into(),
        )
        .await
        .unwrap();
    let after = retry_owner(&rig, child).await;
    assert_eq!(after, before);
    let original = retry_generation(&rig, parent, child).await;
    assert_eq!(original.state, GenerationState::Active);
    assert!(!original.report);
    assert_eq!(rig.kernel.broker.tree_stats(parent).running, 0);
    advance_retry_step(1, child).await;
    let retry = retry_dispatch(&mut attempts).await;
    assert_eq!(retry.session, child);
    assert_retry_input(&retry);
    retry.reply.send(Ok(())).unwrap();
    rig.turn_ended(child, retry.turn).await;
    assert_retry_report(
        &rig,
        parent,
        child,
        DelegationStatus::Completed,
        "completed",
    )
    .await;
    rig.kernel.shutdown().await;
}

async fn assert_retry_report(
    rig: &Rig,
    parent: SessionId,
    child: SessionId,
    status: DelegationStatus,
    label: &str,
) {
    wait_for("the delegation's terminal result", || async {
        rig.delegation_settled(parent, child).await.then_some(())
    })
    .await;
    let record = retry_record(rig, parent, child).await;
    assert_eq!(record.status, status);
    assert_eq!(record.generation, 1);
    assert_eq!(record.results.len(), 1);
    assert_eq!(record.results[0].status, status);
    let line = format!("({child}) finished: {label}");
    wait_for("one terminal report at the parent", || async {
        rig.inner().deliver_now(parent).await;
        let transcript = rig.user_texts(parent).await.join("\n");
        transcript.contains(&line).then_some(())
    })
    .await;
    assert_eq!(rig.mentions(parent, child).await, 1);
}

#[tokio::test]
async fn default_delegate_config_reports_failure_without_retry() {
    assert_delegate_failure_without_retry(DaemonConfig::default().delegate_retries).await;
}

#[tokio::test]
async fn disabled_delegate_retries_report_failure_at_once() {
    assert_delegate_failure_without_retry(false).await;
}

async fn assert_delegate_failure_without_retry(delegate_retries: bool) {
    let (rig, mut attempts) = retry_rig_with_option(1, delegate_retries).await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    assert_eq!(
        retry_record(&rig, parent, child).await.status,
        DelegationStatus::Failed
    );
    let owner = retry_owner(&rig, child).await;
    assert!(owner.wait.is_none());
    assert!(!owner.slot_held);
    let wait_written = rig
        .kernel
        .deps
        .store
        .read(move |conn| {
            Ok(conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM broker_delivery_owner_operations
                 WHERE session_id = ?1 AND kind = 'end_owner' AND outcome = 'waiting')",
                [child.as_bytes()],
                |row| row.get::<_, bool>(0),
            )?)
        })
        .await
        .unwrap();
    assert!(!wait_written);
    assert_retry_report(
        &rig,
        parent,
        child,
        DelegationStatus::Failed,
        "failed (503)",
    )
    .await;
    advance_retry_step(1, child).await;
    drain_broker_events(rig.inner()).await;
    assert!(attempts.try_recv().is_err());
    let stats = rig.kernel.broker.tree_stats(parent);
    assert_eq!((stats.running, stats.queued), (0, 0));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn enabled_delegate_retries_wait_for_the_first_step() {
    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    assert_retry_wait(&rig, parent, child).await;
    advance_retry_time(Duration::from_secs(30)).await;
    drain_broker_events(rig.inner()).await;
    assert!(attempts.try_recv().is_err());
    advance_retry_step(1, child).await;
    let retry = retry_dispatch(&mut attempts).await;
    assert_eq!(retry.session, child);
    assert_retry_input(&retry);
    retry.reply.send(Ok(())).unwrap();
    rig.turn_ended(child, retry.turn).await;
    assert_retry_report(
        &rig,
        parent,
        child,
        DelegationStatus::Completed,
        "completed",
    )
    .await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn restart_during_delegate_retry_wait_reports_failure_to_parent() {
    use fleet_store::broker_delivery::{
        GenerationId, GenerationState, OwnerPhase, generation, owner_snapshot, unread_generation,
    };

    let crash = TempDir::new().unwrap();
    let (mut rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    assert_retry_wait(&rig, parent, child).await;
    let id = GenerationId {
        parent,
        child,
        generation: 1,
    };
    rig.kernel
        .deps
        .store
        .read(move |conn| {
            let owner = owner_snapshot(conn, child)?.unwrap();
            assert_eq!(owner.phase, OwnerPhase::Waiting);
            assert!(!owner.slot_held);
            assert_eq!(
                generation(conn, id)?.unwrap().state,
                GenerationState::Active
            );
            assert!(unread_generation(conn, id)?.is_none());
            Ok(())
        })
        .await
        .unwrap();
    let paths = Paths::new(crash.path());
    rusqlite::Connection::open_with_flags(
        Paths::new(&rig.home).db,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap()
    .execute("VACUUM INTO ?1", [paths.db.to_str().unwrap()])
    .unwrap();
    rig.kernel.shutdown().await;
    let instance = crate::server::InstanceLock::acquire(&paths).await.unwrap();
    rig.kernel = Kernel::open_after_sweep(
        paths,
        DaemonConfig {
            vault_keys: crate::secrets::sealed::VaultKeys::Ephemeral,
            limits: rig.limits.into(),
            delegate_retries: true,
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::clone(&rig.probe) as Arc<dyn HarnessDriver>),
        Supervisor::new(),
        crate::endpoints::RoutingConfig::default(),
        &fleet_proc::SweepReport::default(),
        &instance,
    )
    .await
    .unwrap();
    let (settled, unread) = rig
        .kernel
        .deps
        .store
        .read(move |conn| Ok((generation(conn, id)?.unwrap(), unread_generation(conn, id)?)))
        .await
        .unwrap();
    assert_eq!(settled.state, GenerationState::Settled);
    assert_eq!(settled.record.reason.as_deref(), Some("daemon_restarted"));
    assert!(unread.is_some());
    rig.kernel.worktrees.wait_ready().await.unwrap();
    rig.resume(parent).await;
    rig.person_writes(parent, "what happened?").await;
    assert_retry_report(&rig, parent, child, DelegationStatus::Failed, "failed").await;
    assert!(rig.inner().deliver_now(parent).await.is_none());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_new_person_turn_starts_with_a_fresh_retry_count() {
    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 9).await;
    for step in 1..=4 {
        assert_retry_wait(&rig, parent, child).await;
        advance_retry_step(step, child).await;
        let retry = retry_dispatch(&mut attempts).await;
        assert_eq!(retry.session, child);
        assert_retry_input(&retry);
        retry.reply.send(Ok(())).unwrap();
        rig.turn_ended(child, retry.turn).await;
    }
    assert_retry_wait(&rig, parent, child).await;
    let send = retry_person_send_input(&rig, child, "!fail-retry 503");
    let person = retry_dispatch(&mut attempts).await;
    assert_eq!(person.session, child);
    assert_eq!(
        person.input.content.last(),
        TurnInput::text("!fail-retry 503").content.last()
    );
    person.reply.send(Ok(())).unwrap();
    assert!(
        matches!(send.await.unwrap().unwrap(), ResponseBody::TurnStarted { turn } if turn == person.turn)
    );
    wait_for("the person turn enters the report wait", || async {
        rig.inner()
            .state
            .lock()
            .runs
            .get(&child)?
            .owned_wait
            .filter(|proof| proof.turn.turn == person.turn)
    })
    .await;
    for step in 1..=5 {
        assert_retry_wait(&rig, parent, child).await;
        advance_retry_step(step, child).await;
        let retry = retry_dispatch(&mut attempts).await;
        assert_eq!(retry.session, child);
        assert_retry_input(&retry);
        retry.reply.send(Ok(())).unwrap();
        rig.turn_ended(child, retry.turn).await;
    }
    assert_retry_report(
        &rig,
        parent,
        child,
        DelegationStatus::Failed,
        "failed (503)",
    )
    .await;
    advance_retry_step(5, child).await;
    assert!(attempts.try_recv().is_err());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn hinted_delegate_failure_stops_after_five_retries() {
    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 5).await;
    for number in 1..=5 {
        assert_retry_wait(&rig, parent, child).await;
        advance_retry_step(number, child).await;
        let retry = retry_dispatch(&mut attempts).await;
        assert_eq!(retry.session, child);
        assert_retry_input(&retry);
        retry.reply.send(Ok(())).unwrap();
        rig.turn_ended(child, retry.turn).await;
    }
    assert_retry_report(
        &rig,
        parent,
        child,
        DelegationStatus::Failed,
        "failed (503)",
    )
    .await;
    advance_retry_step(5, child).await;
    assert!(attempts.try_recv().is_err());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn stop_during_delegate_retry_wait_reports_stopped_once() {
    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    assert_retry_wait(&rig, parent, child).await;
    rig.kernel.sessions.stop(child).await.unwrap();
    assert_retry_report(
        &rig,
        parent,
        child,
        DelegationStatus::Stopped,
        "stopped (stopped)",
    )
    .await;
    advance_retry_step(1, child).await;
    assert!(attempts.try_recv().is_err());
    rig.kernel.shutdown().await;
}

const CAPACITY: &str = "Selected model is at capacity. Please try a different model.";

async fn refuse_capacity(rig: &Rig, attempt: DispatchAttempt) -> SessionId {
    let (child, turn) = start_capacity_turn(rig, attempt).await;
    end_capacity_turn(rig, child, turn).await;
    child
}

async fn start_capacity_turn(rig: &Rig, attempt: DispatchAttempt) -> (SessionId, TurnId) {
    let child = attempt.session;
    let turn = attempt.turn;
    attempt.reply.send(Ok(())).unwrap();
    wait_for("the fake waits before refusal", || async {
        rig.kernel.sessions.in_native_wait(child).then_some(())
    })
    .await;
    (child, turn)
}

async fn end_capacity_turn(rig: &Rig, child: SessionId, turn: TurnId) {
    rig.probe
        .sink(child)
        .send(HarnessEvent::CapacityHint { turn })
        .await
        .unwrap();
    rig.end_person_send_turn(child, turn).await;
}

async fn capacity_delegate(
    rig: &Rig,
    attempts: &mut tokio::sync::mpsc::UnboundedReceiver<DispatchAttempt>,
    mode: Option<PermissionMode>,
    effort: Option<&str>,
) -> (SessionId, SessionId) {
    let sender = mode.map(|_| PermissionMode::FullAccess);
    let parent = rig
        .root_with_mode(HarnessKind::Codex, "fake:", sender)
        .await;
    let args = json!({
        "agent": "fake:chunks=1,steer=1,dispatch_gate=1",
        "prompt": format!("!wait\n!fail-retry {CAPACITY}"),
        "permission_mode": mode,
        "model": "fake-deep",
        "reasoning_effort": effort,
    });
    let (_, child) = tokio::join!(rig.tool(parent, "fleet_delegate", args), async {
        refuse_capacity(rig, retry_dispatch(attempts).await).await
    },);
    assert_retry_wait(rig, parent, child).await;
    (parent, child)
}

#[tokio::test]
async fn capacity_retry_requires_exact_child_mode() {
    use PermissionMode::{Ask, FullAccess};
    use fleet_core::Change::Keep;

    for (before, after) in [(FullAccess, Ask), (Ask, FullAccess), (Ask, Ask)] {
        let (rig, mut attempts) = retry_rig_with_option(1, false).await;
        let (parent, child) = capacity_delegate(&rig, &mut attempts, Some(before), None).await;
        let sessions = &rig.kernel.sessions;
        assert_eq!(sessions.get(child).await.unwrap().permission_mode, before);
        sessions.park(child).await.unwrap();
        let (sending, send) = rig.inner().gates.resume_sending.arm(child);
        advance_retry_step(1, child).await;
        tokio::time::timeout(WAIT, sending).await.unwrap().unwrap();
        let row = sessions
            .update_settings(child, Keep, Keep, Some(after), None)
            .await
            .unwrap();
        assert_eq!(row.permission_mode, after);
        let sender = sessions.get(parent).await.unwrap();
        assert_eq!(sender.permission_mode, FullAccess);
        send.send(()).unwrap();
        if before == after {
            let retry = retry_dispatch(&mut attempts).await;
            assert_retry_input(&retry);
            retry.reply.send(Ok(())).unwrap();
        } else {
            let label = format!("failed ({CAPACITY})");
            let failed = DelegationStatus::Failed;
            tokio::select! {
                () = assert_retry_report(&rig, parent, child, failed, &label) => {}
                _ = retry_dispatch(&mut attempts) => panic!("retried {before:?} as {after:?}"),
            }
        }
        assert!(attempts.try_recv().is_err());
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn capacity_retry_keeps_ancestor_sender() {
    use fleet_core::source::{MessageSource, SentSource};

    let (rig, mut attempts) = retry_rig_with_option(2, false).await;
    let root = rig
        .root_with_mode(
            HarnessKind::Codex,
            "fake:",
            Some(PermissionMode::FullAccess),
        )
        .await;
    let middle = rig.delegate(root, "fake:steer=1", "!wait").await;
    let child = retry_delegate(&rig, middle, &mut attempts, "work", 0).await;
    wait_for_retry_settlement(&rig, middle, child).await;
    let message = format!("!wait\n!fail-retry {CAPACITY}");
    let args = json!({"delegate": child, "message": message, "model": "fake-deep"});
    rig.tool(root, "fleet_delegate_message", args).await;
    refuse_capacity(&rig, retry_dispatch(&mut attempts).await).await;
    let record = retry_record(&rig, middle, child).await;
    assert_eq!(record.status, DelegationStatus::Running);
    narrow_peer(&rig, middle).await;
    advance_retry_step(1, child).await;
    let retry = retry_dispatch(&mut attempts).await;
    assert_eq!(retry.session, child);
    retry.reply.send(Ok(())).unwrap();
    rig.turn_ended(child, retry.turn).await;
    let sessions = &rig.kernel.sessions;
    let request = PageRequest::default();
    let page = sessions.transcript(child, request).await.unwrap();
    let source = SentSource::of(MessageSource::Parent { from: Some(root) });
    let mut items = page
        .items
        .iter()
        .filter(|item| item.turn == Some(retry.turn));
    assert!(items.any(|item| item.source.as_ref() == Some(&source)));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn capacity_wait_refuses_peer_message_with_pending_handoff() {
    let (rig, mut attempts) = retry_rig_with_option(1, false).await;
    let (_, child) = capacity_delegate(&rig, &mut attempts, None, None).await;
    let full = Some(PermissionMode::FullAccess);
    let peer = rig
        .root_with_mode(HarnessKind::Fake, "fake:chunks=1", full)
        .await;
    queue_handoff(&rig, child, HarnessKind::Fake).await;
    let sessions = &rig.kernel.sessions;
    let queued = sessions.get(child).await.unwrap();
    assert_eq!(queued.state, SessionState::Idle);
    let reply = peer_wake(&rig, peer, child, "new mail").await.unwrap();
    let saved = sessions.get(child).await.unwrap();
    assert_ne!(saved.state, SessionState::Parked);
    assert!(!reply.is_error);
    assert_eq!(mail_queue(&rig, child), ["new mail"]);
    assert_eq!(saved.harness, queued.harness);
    assert_eq!(saved.handoff, queued.handoff);
    advance_retry_step(1, child).await;
    let retry = retry_dispatch(&mut attempts).await;
    assert_eq!(mail_queue(&rig, child), ["new mail"]);
    assert_eq!(retry.session, child);
    assert_retry_input(&retry);
    retry.reply.send(Ok(())).unwrap();
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn capacity_retry_leaves_peer_mail_queued() {
    for cold in [false, true] {
        let (rig, mut attempts) = retry_rig_with_option(1, false).await;
        let (_, child) = capacity_delegate(&rig, &mut attempts, None, None).await;
        if cold {
            rig.kernel.sessions.park(child).await.unwrap();
        }
        let reported = rig.root().await;
        let report = commit_test_report(rig.inner(), child, reported).await;
        rig.report(child, reported);
        queue_peer_mail(&rig, child, "new mail");
        advance_retry_step(1, child).await;
        let retry = retry_dispatch(&mut attempts).await;
        assert_eq!(retry.input, TurnInput::text(DELEGATE_RETRY_INPUT));
        assert_eq!(mail_queue(&rig, child), ["new mail"]);
        assert_eq!(rig.queued(child), [reported]);
        let receipt = accepted_test_report(&rig.inner().deps.store, report).await;
        assert!(receipt.is_none());
        retry.reply.send(Ok(())).unwrap();
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn capacity_retry_blocks_install_edit() {
    let (rig, mut attempts) = retry_rig_with_option(1, false).await;
    let parent = rig.root_with_harness(HarnessKind::Codex, "fake:").await;
    let inner = rig.inner();
    let db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
    db.execute_batch(
        "CREATE TRIGGER refuse_exact_wait BEFORE UPDATE OF phase ON broker_delivery_turn_owners
         WHEN NEW.phase = 'waiting' AND OLD.phase != 'waiting'
         BEGIN SELECT RAISE(ABORT, 'synthetic End-to-wait rollback'); END;",
    )
    .unwrap();
    let (failed, release) = inner.gates.wait_write_failed.arm_any();
    let args = json!({
        "agent": "fake:chunks=1,steer=1,dispatch_gate=1",
        "prompt": format!("!wait\n!fail-retry {CAPACITY}"),
        "model": "fake-deep",
        "reasoning_effort": "low",
    });
    let (_, child) = tokio::join!(rig.tool(parent, "fleet_delegate", args), async {
        refuse_capacity(&rig, retry_dispatch(&mut attempts).await).await
    });
    tokio::time::timeout(WAIT, failed).await.unwrap().unwrap();
    db.execute_batch("DROP TRIGGER refuse_exact_wait").unwrap();
    drop(db);

    let host = rig.kernel.broker.tool_host(parent);
    let args = json!({"delegate": child, "message": "continue", "reasoning_effort": "high"});
    let refused = host
        .call(ToolCallCtx::default(), "fleet_delegate_message", args)
        .await;
    let row = inner
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, child))
        .await
        .unwrap()
        .unwrap();
    release.send(()).unwrap();
    assert_eq!(row.reasoning_effort.as_deref(), Some("low"));
    assert_eq!(row.model.as_deref(), Some("fake-deep"));
    let out: Value = serde_json::from_str(&refused.text).unwrap();
    assert!(refused.is_error);
    assert_eq!(out["error"]["code"], "delegate_retry_wait");
    assert_retry_wait(&rig, parent, child).await;
    advance_retry_step(1, child).await;
    let retry = retry_dispatch(&mut attempts).await;
    assert_eq!(retry.session, child);
    assert_eq!(retry.input, TurnInput::text(DELEGATE_RETRY_INPUT));
    retry.reply.send(Ok(())).unwrap();
    wait_for_retry_settlement(&rig, parent, child).await;
    assert!(attempts.try_recv().is_err());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn capacity_retry_defers_child_report() {
    for cap in [2, 1] {
        let (rig, mut attempts) = retry_rig_with_option(cap, false).await;
        let (root, parent) = capacity_delegate(&rig, &mut attempts, None, None).await;
        let holder = rig.delegate(root, "fake:chunks=1,steer=1", "!wait").await;
        rig.set_notice_quiet(0).await;
        let inner = rig.inner();
        let child = rig.root().await;
        let report = commit_test_report(inner, parent, child).await;
        let (armed, release) = inner.gates.timer_claim.arm(parent);
        let (exited, _) = inner.gates.timer_exited.arm(parent);
        rig.report(parent, child);
        inner.arm_notice(parent);
        tokio::time::timeout(WAIT, armed).await.unwrap().unwrap();
        release.send(()).unwrap();
        let retry = tokio::select! {
            attempt = retry_dispatch(&mut attempts) => attempt,
            result = exited => {
                result.unwrap();
                assert_eq!(rig.kernel.broker.tree_stats(root).queued, 0);
                release_retry_holder(&rig, holder).await;
                advance_retry_step(1, parent).await;
                retry_dispatch(&mut attempts).await
            }
        };
        assert_eq!(retry.session, parent);
        assert_eq!(retry.input, TurnInput::text(DELEGATE_RETRY_INPUT));
        assert_eq!(rig.queued(parent), [child]);
        retry.reply.send(Ok(())).unwrap();
        rig.turn_ended(parent, retry.turn).await;
        let notice = retry_dispatch(&mut attempts).await;
        assert_eq!(notice.session, parent);
        notice.reply.send(Ok(())).unwrap();
        let receipt = wait_for("the child report", || {
            accepted_test_report(&inner.deps.store, report)
        })
        .await;
        assert_eq!(receipt.target.turn, notice.turn);
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn capacity_retry_keeps_settings_after_refusal() {
    let (rig, mut attempts) = retry_rig_with_option(1, false).await;
    let parent = rig.root_with_harness(HarnessKind::Codex, "fake:").await;
    let message = format!("!wait\n!fail-retry {CAPACITY}");
    let args = json!({"agent":"fake:steer=1,dispatch_gate=1", "reasoning_effort":"low",
        "prompt":format!("!background shell build\n{message}")});
    let (_, child) = tokio::join!(rig.tool(parent, "fleet_delegate", args), async {
        refuse_capacity(&rig, retry_dispatch(&mut attempts).await).await
    });
    assert_retry_wait(&rig, parent, child).await;
    let host = rig.kernel.broker.tool_host(parent);
    let args = json!({"delegate": child, "message": "continue", "reasoning_effort": "high"});
    let refused = host
        .call(ToolCallCtx::default(), "fleet_delegate_message", args)
        .await;
    let out: Value = serde_json::from_str(&refused.text).unwrap();
    assert!(refused.is_error);
    assert_eq!(out["error"]["code"], "delegate_retry_wait");
    let row = rig.kernel.sessions.get(child).await.unwrap();
    assert_eq!(row.reasoning_effort.as_deref(), Some("low"));
    advance_retry_step(1, child).await;
    let retry = retry_dispatch(&mut attempts).await;
    assert_eq!(retry.session, child);
    retry.reply.send(Ok(())).unwrap();
    rig.turn_ended(child, retry.turn).await;
    assert_retry_wait(&rig, parent, child).await;
    let args = json!({"delegate":child,"message":message});
    rig.tool(parent, "fleet_delegate_message", args).await;
    refuse_capacity(&rig, retry_dispatch(&mut attempts).await).await;
    assert_retry_wait(&rig, parent, child).await;
    wait_for("two parent notices", || async {
        (parent_capacity_progress(&rig, parent).await.len() == 2).then_some(())
    })
    .await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn delegate_model_change_refuses_a_concurrent_incompatible_effort() {
    check_concurrent_effort(Some("low"), "max", "invalid_request").await;
}

#[tokio::test]
async fn delegate_model_change_refuses_a_concurrent_compatible_effort() {
    check_concurrent_effort(Some("low"), "high", "conflict").await;
    check_concurrent_effort(None, "high", "conflict").await;
}

async fn check_concurrent_effort(initial: Option<&str>, replacement: &str, broker_code: &str) {
    use fleet_core::Change::{self, Keep, Set};

    let rig = Rig::new().await;
    *rig.probe.advertise_speed.lock() = true;
    let parent = rig.root().await;
    let child = rig.delegate(parent, "fake:chunks=1,steer=1", "!wait").await;
    let host = rig.kernel.broker.tool_host(parent);
    let sessions = &rig.kernel.sessions;
    let set = |effort| sessions.update_settings(child, Keep, effort, None, None);
    for (gate, code) in [
        (&rig.inner().gates.retune_checked, broker_code),
        (sessions.before_settings_edit(), "conflict"),
    ] {
        let before = set(Change::of(initial.map(Into::into))).await.unwrap();
        let (ready, resume) = gate.arm(child);
        let args = json!({"delegate": child, "message": "continue", "model": "fake-deep"});
        let followup = host.call(ToolCallCtx::default(), "fleet_delegate_message", args);
        tokio::pin!(followup);
        tokio::select! {
            result = tokio::time::timeout(WAIT, ready) => result.unwrap().unwrap(),
            _ = &mut followup => panic!("follow-up missed the gate for {code}"),
        }
        set(Set(replacement.into())).await.unwrap();
        resume.send(()).unwrap();
        let reply = followup.await;
        assert!(reply.is_error);
        let out: Value = serde_json::from_str(&reply.text).unwrap();
        assert_eq!(out["error"]["code"], code);
        let row = stored_session(&rig, child).await;
        assert_eq!(row.model, before.model);
        assert_eq!(row.reasoning_effort.as_deref(), Some(replacement));
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn only_restore_checks_retained_effort() {
    use fleet_core::Change::{Keep, Set};
    let (rig, id) = steer_rig().await;
    *rig.probe.advertise_speed.lock() = true;
    let sessions = &rig.kernel.sessions;
    let edit = |model, effort| sessions.update_settings(id, model, effort, None, None);
    let row = edit(Keep, Set("max".into())).await.unwrap();
    let old = (Some("fake-deep".into()), Some("max".into()));
    let restore = sessions.restore_followup_settings(id, old, (None, Some("max".into())));
    let code = restore.await.unwrap_err().code;
    assert_eq!(code, fleet_protocol::ErrorCode::InvalidRequest);
    assert_eq!(sessions.get(id).await.unwrap(), row);
    let changed = edit(Set("fake-deep".into()), Keep).await.unwrap();
    assert_eq!(changed.reasoning_effort, row.reasoning_effort);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn model_reports_limit_restore_retries_and_only_block_dependent_edits() {
    use fleet_core::Change::{Keep, Set};
    let rig = Rig::new().await;
    let sessions = &rig.kernel.sessions;
    let edits = [("model", 1), ("effort", 1)];
    let restores = [("stale", 4), ("fault", 1), ("deadline", 2)];
    for (case, limit) in edits.into_iter().chain(restores) {
        let id = rig.root().await;
        let sink = rig.probe.sink(id);
        let set = |model, effort| sessions.update_settings(id, model, effort, None, None);
        let old = (None, Some("high".into()));
        let mut edit: std::pin::Pin<Box<dyn Future<Output = _>>> = match case {
            "model" => Box::pin(set(Set("new".into()), Keep)),
            "effort" => Box::pin(set(Keep, Set("high".into()))),
            _ => Box::pin(sessions.restore_followup_settings(id, old, (None, None))),
        };
        for attempt in 0..=limit {
            let (ready, resume) = sessions.before_settings_edit().arm(id);
            tokio::select! {
                result = &mut edit => {
                    assert_eq!(attempt, limit, "{case}");
                    let pair = result.map(|row| (row.model, row.reasoning_effort));
                    let written = Ok((Some("new".into()), Some("low".into())));
                    let conflict = Err(fleet_protocol::ErrorCode::Conflict);
                    let expected = if case == "model" { written } else { conflict };
                    assert_eq!(pair.map_err(|err| err.code), expected, "{case}");
                    break;
                }
                _ = ready => assert!(attempt < limit, "{case}"),
            }
            let before = sessions.get(id).await.unwrap();
            assert!(sink.try_send(HarnessEvent::ModelFault {
                origin: fleet_harness::ModelReportOrigin::Observed,
                revision: sink.model_revision(),
                standing: case == "fault",
                running: (case != "fault").then(|| format!("reported-{attempt}").into()),
                running_effort: (case == "model").then(|| "low".into()),
                reason: None,
            }));
            while sessions.get(id).await.unwrap() == before {
                tokio::task::yield_now().await;
            }
            if case == "deadline" {
                advance_retry_time(Duration::from_secs(16)).await;
            }
            resume.send(()).unwrap();
        }
    }
    rig.kernel.shutdown().await;
}

async fn stored_session(rig: &Rig, id: SessionId) -> fleet_core::model::Session {
    rig.kernel
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, id))
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn fast_edit_refuses_a_handoff_or_model_change_after_validation() {
    use fleet_core::Change::{Keep, Set};
    use fleet_core::SessionSpeed::{Fast, Normal};

    let rig = Rig::new().await;
    let sessions = &rig.kernel.sessions;
    for target in [Some(HarnessKind::Claude), Some(HarnessKind::Codex), None] {
        *rig.probe.advertise_speed.lock() = true;
        let id = rig
            .root_with_harness(HarnessKind::Codex, "fake:chunks=1")
            .await;
        let (ready, resume) = sessions.before_settings_edit().arm(id);
        let edit = sessions.update_settings(id, Keep, Keep, None, Some(Fast));
        tokio::pin!(edit);
        tokio::select! {
            result = &mut edit => panic!("edit ended before validation: {result:?}"),
            result = ready => result.unwrap(),
        }
        if let Some(kind) = target {
            sessions.park(id).await.unwrap();
            *rig.probe.advertise_speed.lock() = false;
            queue_handoff(&rig, id, kind).await;
            rig.person_writes(id, "switch").await;
            rig.actor_idle(id).await;
            let row = sessions.get(id).await.unwrap();
            assert_eq!(row.harness, HarnessRef::new(kind));
            assert_eq!(row.model, None);
        } else {
            sessions
                .update_settings(id, Set("fake-deep".into()), Keep, None, None)
                .await
                .unwrap();
        }
        resume.send(()).unwrap();
        let error = edit.await.unwrap_err();
        assert_eq!(error.code, fleet_protocol::ErrorCode::Conflict);
        assert!(error.stale_settings);
        assert_eq!(sessions.get(id).await.unwrap().speed, Normal);
        assert_eq!(stored_session(&rig, id).await.speed, Normal);
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn expired_restore_cannot_change_a_live_or_cold_row() {
    let rig = Rig::new().await;
    let sessions = &rig.kernel.sessions;
    for case in ["cold", "live", "blocked", "stored"] {
        let id = rig.root().await;
        if case == "cold" {
            sessions.park(id).await.unwrap();
        }
        let (ready, resume) = if case == "stored" {
            crate::sessions::BEFORE_EDIT_REPLY.arm(id)
        } else {
            crate::sessions::BEFORE_RESTORE_APPLY.arm(id)
        };
        let old = (Some("fake-deep".into()), None);
        let restore = sessions.restore_followup_settings(id, old, (None, None));
        tokio::pin!(restore);
        tokio::select! {
            result = &mut restore => panic!("{case}: restore missed the gate: {result:?}"),
            result = ready => result.unwrap(),
        }
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(31)).await;
        let result = if matches!(case, "blocked" | "stored") {
            let result = tokio::time::timeout(Duration::from_secs(1), &mut restore).await;
            tokio::time::resume();
            resume.send(()).unwrap();
            if case == "stored" {
                assert!(result.is_err(), "the caller abandoned a submitted write");
                let row = restore.await.unwrap();
                assert_eq!(row.model.as_deref(), Some("fake-deep"));
                continue;
            }
            rig.actor_idle(id).await;
            result.expect("the caller waited for the blocked actor")
        } else {
            tokio::time::resume();
            resume.send(()).unwrap();
            if case == "live" {
                rig.actor_idle(id).await;
            }
            restore.await
        };
        assert_eq!(
            result.unwrap_err().code,
            fleet_protocol::ErrorCode::Conflict
        );
        assert_eq!(sessions.get(id).await.unwrap().model, None);
        assert_eq!(stored_session(&rig, id).await.model, None);
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn capacity_wait_restores_settings_of_refused_followup() {
    for (edit, park) in [(false, false), (true, false), (true, true)] {
        check_refused_settings(edit, park, Some("fake-deep"), "delegate_retry_wait").await;
    }
    check_refused_settings(true, false, None, "delegate_retry_wait").await;
    for park in [false, true] {
        check_refused_settings(true, park, Some("other"), "delegate_retry_wait").await;
    }
}

#[tokio::test]
async fn capacity_wait_restores_settings_despite_cleanup_failure() {
    check_refused_settings(false, false, Some("fake-deep"), "cleanup").await;
}

async fn check_refused_settings(edit: bool, park: bool, initial: Option<&str>, fault: &str) {
    let (rig, mut attempts) = retry_rig_with_option(1, false).await;
    *rig.probe.advertise_speed.lock() = true;
    let swap = initial == Some("other");
    let parent = rig.root_with_harness(HarnessKind::Codex, "fake:").await;
    let args = json!({
        "agent": "fake:chunks=1,steer=1,dispatch_gate=1",
        "prompt": format!("!wait\n!fail-retry {CAPACITY}"),
        "model": initial,
        "reasoning_effort": if swap && !park { "max" } else { "low" },
    });
    let (_, (child, turn)) = tokio::join!(rig.tool(parent, "fleet_delegate", args), async {
        start_capacity_turn(&rig, retry_dispatch(&mut attempts).await).await
    });
    let sessions = &rig.kernel.sessions;
    let host = rig.kernel.broker.tool_host(parent);
    let args = json!({
        "delegate": child, "message": "continue", "model": "fake-fast",
        "reasoning_effort": (swap || !edit || park || initial.is_none()).then_some("high")
    });
    if fault == "cleanup" {
        super::control::FAIL_DISCARD_HELD.arm(child);
    }
    let followup = host.call(ToolCallCtx::default(), "fleet_delegate_message", args);
    tokio::pin!(followup);
    wait_for("the follow-up effort", async || {
        let row = sessions.get(child).await.unwrap();
        if row.model.as_deref() == Some("fake-fast") {
            return Some(());
        }
        assert!(futures::poll!(followup.as_mut()).is_pending());
        None
    })
    .await;
    end_capacity_turn(&rig, child, turn).await;
    assert_retry_wait(&rig, parent, child).await;
    if edit {
        use fleet_core::Change::{Keep, Set};

        let (ready, resume) = sessions.before_settings_edit().arm(child);
        tokio::select! {
            result = tokio::time::timeout(WAIT, ready) => result.unwrap().unwrap(),
            _ = &mut followup => panic!("follow-up returned before restore"),
        }
        if park {
            sessions.park(child).await.unwrap();
        }
        let model = if swap { Set("fake-deep".into()) } else { Keep };
        let effort = if swap { Keep } else { Set("medium".into()) };
        sessions
            .update_settings(child, model, effort, None, None)
            .await
            .unwrap();
        resume.send(()).unwrap();
    }
    let refused = followup.await;
    let out: Value = serde_json::from_str(&refused.text).unwrap();
    assert!(refused.is_error);
    assert_eq!(out["error"]["code"], "delegate_retry_wait");
    let row = rig
        .inner()
        .deps
        .store
        .read(move |conn| fleet_store::sessions::get(conn, child))
        .await
        .unwrap()
        .unwrap();
    if edit {
        let restored = if park { "low" } else { "high" };
        let expected = if swap { restored } else { "medium" };
        assert_eq!(row.reasoning_effort.as_deref(), Some(expected));
        let expected_model = if swap { Some("fake-deep") } else { initial };
        assert_eq!(row.model.as_deref(), expected_model);
        return rig.kernel.shutdown().await;
    }
    assert_eq!(row.model.as_deref(), Some("fake-deep"));
    assert_eq!(row.reasoning_effort.as_deref(), Some("low"));
    advance_retry_step(1, child).await;
    let retry = retry_dispatch(&mut attempts).await;
    assert_eq!(retry.session, child);
    assert_retry_input(&retry);
    retry.reply.send(Ok(())).unwrap();
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn capacity_retry_refuses_changed_speed() {
    use fleet_core::{Change::Keep, SessionSpeed};

    let (rig, mut attempts) = retry_rig_with_option(1, false).await;
    *rig.probe.advertise_speed.lock() = true;
    let (_, child) = capacity_delegate(&rig, &mut attempts, None, None).await;
    let sessions = &rig.kernel.sessions;
    let row = sessions.get(child).await.unwrap();
    assert_eq!(row.speed, SessionSpeed::Normal);
    sessions.park(child).await.unwrap();
    let (sending, send) = rig.inner().gates.resume_sending.arm(child);
    let (mut finished, _) = rig.inner().gates.resume_finished.arm(child);
    advance_retry_step(1, child).await;
    tokio::time::timeout(WAIT, sending).await.unwrap().unwrap();
    sessions
        .update_settings(child, Keep, Keep, None, Some(SessionSpeed::Fast))
        .await
        .unwrap();
    send.send(()).unwrap();
    let dispatched = tokio::select! {
        result = &mut finished => { result.unwrap(); false }
        retry = retry_dispatch(&mut attempts) => {
            retry.reply.send(Ok(())).unwrap();
            tokio::time::timeout(WAIT, finished).await.unwrap().unwrap();
            true
        }
    };
    assert!(!dispatched);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn capacity_retry_refuses_changed_route() {
    check_capacity_route(RouteChange::Assign).await;
}

#[tokio::test]
async fn capacity_retry_refuses_edited_route() {
    check_capacity_route(RouteChange::Keep).await;
    check_capacity_route(RouteChange::Edit).await;
}

#[tokio::test]
async fn capacity_retry_refuses_route_edited_in_turn() {
    check_capacity_route(RouteChange::EditInTurn).await;
}

#[tokio::test]
async fn capacity_retry_checks_resolved_model_before_reopen() {
    check_capacity_route(RouteChange::Map("fake-deep", "fake-deep")).await;
    check_capacity_route(RouteChange::Map("other", "upstream")).await;
    check_capacity_route(RouteChange::Map("fake-deep", "upstream")).await;
}

enum RouteChange {
    Map(&'static str, &'static str),
    Assign,
    Keep,
    Edit,
    EditInTurn,
}

async fn check_capacity_route(change: RouteChange) {
    use fleet_core::endpoint::{
        EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia,
    };
    use std::collections::BTreeMap;

    let unchanged = match change {
        RouteChange::Map(alias, target) => alias != "fake-deep" || target == alias,
        _ => matches!(change, RouteChange::Keep),
    };
    for fail_open in [false, true] {
        if unchanged && fail_open {
            break;
        }
        let (rig, mut attempts) = retry_rig_with_option(1, false).await;
        *rig.probe.advertise_routing.lock() = true;
        let id = fleet_core::EndpointId::new();
        let mut profile = EndpointProfile {
            id,
            name: "retry-route".into(),
            api: EndpointApi::OpenAiResponses,
            base_url: "http://127.0.0.1:1".into(),
            auth: EndpointAuth::None,
            headers: BTreeMap::new(),
            model_map: BTreeMap::new(),
            compat: EndpointCompat::default(),
            via: EndpointVia::Direct,
        };
        let endpoints = &rig.kernel.deps.endpoints;
        endpoints.put(profile.clone()).await.unwrap();
        let sessions = &rig.kernel.sessions;
        let child = if matches!(change, RouteChange::Assign) {
            let (_, child) = capacity_delegate(&rig, &mut attempts, None, None).await;
            assert_eq!(sessions.get(child).await.unwrap().endpoint, None);
            child
        } else {
            let parent = rig.root_with_harness(HarnessKind::Codex, "fake:").await;
            let child = retry_delegate(&rig, parent, &mut attempts, "work", 0).await;
            wait_for_retry_settlement(&rig, parent, child).await;
            sessions.update_endpoint(child, Some(id)).await.unwrap();
            let message = format!("!wait\n!fail-retry {CAPACITY}");
            let args = json!({"delegate": child, "message": message, "model": "fake-deep"});
            rig.tool(parent, "fleet_delegate_message", args).await;
            let attempt = retry_dispatch(&mut attempts).await;
            if matches!(change, RouteChange::EditInTurn) {
                profile.base_url = "http://127.0.0.1:2".into();
                endpoints.put(profile.clone()).await.unwrap();
            }
            refuse_capacity(&rig, attempt).await;
            let record = retry_record(&rig, parent, child).await;
            assert_eq!(record.status, DelegationStatus::Running);
            assert_eq!(sessions.get(child).await.unwrap().endpoint, Some(id));
            child
        };
        sessions.park(child).await.unwrap();
        let (sending, send) = rig.inner().gates.resume_sending.arm(child);
        let (mut finished, _) = rig.inner().gates.resume_finished.arm(child);
        advance_retry_step(1, child).await;
        tokio::time::timeout(WAIT, sending).await.unwrap().unwrap();
        match change {
            RouteChange::Map(alias, target) => {
                profile.model_map.insert(alias.into(), target.into());
                endpoints.put(profile).await.unwrap();
            }
            RouteChange::Assign => {
                let row = sessions.update_endpoint(child, Some(id)).await.unwrap();
                assert_eq!(row.endpoint, Some(id));
            }
            RouteChange::Edit => {
                profile.base_url = "http://127.0.0.1:2".into();
                endpoints.put(profile).await.unwrap();
            }
            RouteChange::Keep | RouteChange::EditInTurn => {}
        }
        let probe = fail_open.then_some(child);
        *rig.probe.fail_open.lock() = probe;
        send.send(()).unwrap();
        let dispatched = tokio::select! {
            result = &mut finished => { result.unwrap(); false }
            retry = retry_dispatch(&mut attempts) => {
                retry.reply.send(Ok(())).unwrap();
                tokio::time::timeout(WAIT, finished).await.unwrap().unwrap();
                true
            }
        };
        assert_eq!(dispatched, unchanged);
        assert_eq!(*rig.probe.fail_open.lock(), probe);
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn capacity_retry_resumes_nested_notice() {
    let (rig, mut attempts) = retry_rig_with_option(2, false).await;
    let root = rig.root_with_harness(HarnessKind::Codex, "fake:").await;
    let parent = rig.delegate(root, "fake:steer=1", "!wait").await;
    let child = rig.long_delegate(parent).await;
    rig.end_person_send_wait(parent).await;
    rig.kernel.sessions.park(parent).await.unwrap();
    let mut row = rig.kernel.sessions.get(parent).await.unwrap();
    row.harness.agent = Some("fake:steer=1,capacity=1,dispatch_gate=1".into());
    row.model = Some("fake-deep".into());
    let store = &rig.inner().deps.store;
    let update = fleet_store::WriteCmd::UpsertSession(row);
    store.write(update).await.unwrap();
    rig.set_notice_quiet(0).await;
    rig.finish(parent, child).await;
    let notice = retry_dispatch(&mut attempts).await;
    assert_eq!(notice.session, parent);
    refuse_capacity(&rig, notice).await;
    assert_retry_wait(&rig, root, parent).await;
    advance_retry_step(1, parent).await;
    let retry = retry_dispatch(&mut attempts).await;
    assert_eq!(retry.session, parent);
    assert_retry_input(&retry);
    retry.reply.send(Ok(())).unwrap();
    rig.finish_start_batch(parent, retry.turn).await;
    assert!(attempts.try_recv().is_err());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn codex_capacity_retries_five_times_by_default() {
    for change in [false, true] {
        capacity_case(change, false).await;
    }
}

#[tokio::test]
async fn capacity_exhaustion_reports_running_child() {
    check_capacity_children(1, false).await;
    check_capacity_children(5, false).await;
}

#[tokio::test]
async fn capacity_exhaustion_preserves_child_snapshot() {
    check_capacity_children(1, true).await;
}

#[tokio::test]
async fn capacity_exhaustion_excludes_committed_child_before_report() {
    let (rig, mut attempts) = retry_rig_with_option(7, false).await;
    let root = rig.root_with_harness(HarnessKind::Codex, "fake:").await;
    let agent = "fake:chunks=1,steer=1,dispatch_gate=1,capacity=1";
    let args = json!({"agent": agent, "prompt": "work", "model": "fake-deep"});
    let (_, parent) = tokio::join!(rig.tool(root, "fleet_delegate", args), async {
        refuse_capacity(&rig, retry_dispatch(&mut attempts).await).await
    });
    for number in 1..=4 {
        assert_retry_wait(&rig, root, parent).await;
        advance_retry_step(number, parent).await;
        refuse_capacity(&rig, retry_dispatch(&mut attempts).await).await;
    }
    assert_retry_wait(&rig, root, parent).await;
    advance_retry_step(5, parent).await;
    let (_, turn) = start_capacity_turn(&rig, retry_dispatch(&mut attempts).await).await;
    let mut kids = Vec::new();
    for _ in 0..6 {
        kids.push(rig.long_delegate(parent).await);
    }
    kids.sort();
    let done = kids.remove(0);
    let (ready, apply) = rig.inner().gates.settlement_receipt_ready.arm(done);
    rig.kernel.sessions.interrupt(done).await.unwrap();
    tokio::time::timeout(WAIT, ready).await.unwrap().unwrap();
    wait_for_retry_settlement(&rig, parent, done).await;
    let continuing = kids[0];
    let (ready, resume) = rig.inner().gates.settlement_receipt_ready.arm(continuing);
    {
        let mut state = rig.inner().state.lock();
        state.runs.get_mut(&continuing).unwrap().resume_after_stop = true;
        state.hold_accepted(continuing, parent, "continue", None);
    }
    rig.kernel.sessions.interrupt(continuing).await.unwrap();
    tokio::time::timeout(WAIT, ready).await.unwrap().unwrap();
    assert_eq!(rig.inner().state.lock().kids_of(parent), 6);
    end_capacity_turn(&rig, parent, turn).await;
    wait_for_retry_settlement(&rig, root, parent).await;
    let record = settled_record(&rig, root, parent).await;
    apply.send(()).unwrap();
    let reason = record.results[0].reason.as_deref().unwrap();
    assert!(reason.ends_with(&format!(
        "Active children at failure (best-effort snapshot): {}, {}, {}, {} (+1 more). Use fleet_delegates under {parent}.",
        kids[0], kids[1], kids[2], kids[3]
    )));
    resume.send(()).unwrap();
    for kid in kids.into_iter().skip(1) {
        rig.finish(parent, kid).await;
    }
    rig.kernel.shutdown().await;
}

async fn check_capacity_children(count: u32, finish_early: bool) {
    let (rig, mut attempts) = retry_rig_with_option(count + 1, false).await;
    let other = rig.root().await;
    let unrelated = rig.long_delegate(other).await;
    let root = rig.root_with_harness(HarnessKind::Codex, "fake:").await;
    let agent = "fake:chunks=1,steer=1,dispatch_gate=1,capacity=1";
    let args = json!({"agent": agent, "prompt": "work", "model": "fake-deep"});
    let (_, (parent, turn)) = tokio::join!(rig.tool(root, "fleet_delegate", args), async {
        start_capacity_turn(&rig, retry_dispatch(&mut attempts).await).await
    });
    let inner = rig.inner();
    let mut kids = Vec::new();
    for _ in 0..count {
        kids.push(rig.long_delegate(parent).await);
    }
    let queued = rig
        .tool(
            parent,
            "fleet_delegate",
            json!({"agent": LONG, "prompt": "cancel"}),
        )
        .await;
    let stopped = rig
        .tool(
            parent,
            "fleet_delegate_stop",
            json!({"delegate": queued["delegate"]}),
        )
        .await;
    assert_eq!(stopped["was_queued"], true);
    kids.sort();
    let check_active = || {
        let state = inner.state.lock();
        assert_eq!(state.kids_of(parent), count);
        assert_eq!(json!(state.kids[&parent]), json!(kids));
        assert_eq!(json!(state.kids[&other]), json!([unrelated]));
        for kid in &kids {
            assert_eq!(state.runs[kid].rec.parent, parent);
            assert!(!state.runs[kid].settling);
        }
    };
    check_active();
    end_capacity_turn(&rig, parent, turn).await;
    let (settling, release) = if finish_early {
        inner.gates.settlement_receipt_ready.arm(parent)
    } else {
        inner.persist.before_settle.arm(parent)
    };
    for number in 1..=5 {
        assert_wait_count(&rig, root, parent, count).await;
        advance_retry_step(number, parent).await;
        refuse_capacity(&rig, retry_dispatch(&mut attempts).await).await;
    }
    tokio::time::timeout(WAIT, settling).await.unwrap().unwrap();
    check_active();
    if finish_early {
        rig.finish(parent, kids[0]).await;
        assert_eq!(inner.state.lock().kids_of(parent), 0);
    }
    release.send(()).unwrap();
    let record = settled_record(&rig, root, parent).await;
    let reason = record.results[0].reason.as_deref().unwrap();
    let list = match kids.as_slice() {
        [only] => format!("{only}."),
        [first, second, third, fourth, _] => format!(
            "{first}, {second}, {third}, {fourth} (+1 more). Use fleet_delegates under {parent}."
        ),
        _ => unreachable!(),
    };
    assert!(reason.ends_with(&format!(
        "Active children at failure (best-effort snapshot): {list}"
    )));
    assert!(reason.contains("5 retries") && reason.contains("6 tries)"));
    assert!(reason.chars().count() <= 300);
    let label = format!("failed ({reason})");
    assert_retry_report(&rig, root, parent, DelegationStatus::Failed, &label).await;
    assert!(!inner.state.lock().runs.contains_key(&parent));
    if !finish_early {
        check_active();
        for &kid in &kids {
            rig.finish(parent, kid).await;
        }
    }
    assert_eq!(inner.state.lock().kids_of(parent), 0);
    rig.finish(other, unrelated).await;
    assert!(inner.state.lock().kids.is_empty());
    inner.deliver_now(root).await;
    assert_eq!(rig.mentions(root, parent).await, 1);
    rig.kernel.shutdown().await;
}

async fn parent_capacity_progress(rig: &Rig, parent: SessionId) -> Vec<String> {
    let page = rig
        .kernel
        .sessions
        .transcript(parent, PageRequest::default())
        .await
        .unwrap();
    let code = crate::scheduled::CAPACITY_RETRY_CODE;
    page.items
        .into_iter()
        .filter_map(|item| match item.body {
            ItemBody::Notice(notice) if notice.code == code => Some(notice.message),
            _ => None,
        })
        .collect()
}

async fn capacity_case(change: bool, reopen: bool) {
    let (rig, mut attempts) =
        retry_rig_with_option(1, DaemonConfig::default().delegate_retries).await;
    let mode = change.then_some(PermissionMode::FullAccess);
    let parent = rig
        .root_with_mode(HarnessKind::Codex, "fake:chunks=1", mode)
        .await;
    let parent_turns = rig.user_texts(parent).await;
    let agent = "fake:chunks=1,steer=1,dispatch_gate=1,capacity=1";
    let (out, child) = tokio::join!(
        rig.tool(
            parent,
            "fleet_delegate",
            json!({"agent": agent, "prompt": "work", "model": "fake-deep"})
        ),
        async { refuse_capacity(&rig, retry_dispatch(&mut attempts).await).await },
    );
    assert_eq!(out["delegate"], child.to_string());
    let inner = rig.inner();
    if change {
        assert_retry_wait(&rig, parent, child).await;
        let (sending, send) = inner.gates.resume_sending.arm(child);
        let (finished, _) = inner.gates.resume_finished.arm(child);
        advance_retry_step(1, child).await;
        tokio::time::timeout(WAIT, sending).await.unwrap().unwrap();
        narrow_peer(&rig, parent).await;
        send.send(()).unwrap();
        tokio::time::timeout(WAIT, finished).await.unwrap().unwrap();
        assert!(attempts.try_recv().is_err());
        return rig.kernel.shutdown().await;
    }
    let settlement = reopen.then(|| inner.persist.before_settle.arm(child));
    let mut expected = Vec::new();
    let mut progress = Vec::new();
    for (number, base) in (1..=5).zip([60, 120, 300, 600, 600]) {
        assert_retry_wait(&rig, parent, child).await;
        {
            let mut state = inner.state.lock();
            let run = state.runs.get_mut(&child).unwrap();
            let stamp = run.observed_turn().unwrap();
            assert_eq!(run.claim_capacity_progress(stamp, number), None);
        }
        let delay = crate::scheduled::short_retry_delay(number, child);
        assert!((base..base + 30).contains(&(delay / 1000)));
        let message = format!("Capacity: retry {number}/5 in {} s", delay / 1000);
        progress.push(format!("Delegate {child} generation 1: {message}"));
        expected.push(message);
        let notices = wait_for("parent retry progress", async || {
            let notices = parent_capacity_progress(&rig, parent).await;
            (notices.len() >= progress.len()).then_some(notices)
        })
        .await;
        assert_eq!(notices, progress);
        assert_eq!(rig.user_texts(parent).await, parent_turns);
        advance_retry_step(number, child).await;
        let retry = retry_dispatch(&mut attempts).await;
        assert_eq!(retry.session, child);
        assert_retry_input(&retry);
        refuse_capacity(&rig, retry).await;
    }
    if let Some((settling, commit)) = settlement {
        tokio::time::timeout(WAIT, settling).await.unwrap().unwrap();
        rig.kernel.sessions.park(child).await.unwrap();
        write_stopped_row(&rig, child).await;
        let (loading, release) = inner.gates.load.arm(child);
        let (opening, _) = inner.gates.reopen_before_begin.arm(child);
        tokio::join!(rig.resume(child), async {
            tokio::time::timeout(WAIT, loading).await.unwrap().unwrap();
            commit.send(()).unwrap();
            release.send(()).unwrap();
            let result = tokio::time::timeout(Duration::from_secs(10), opening).await;
            assert!(matches!(result, Ok(Ok(()))));
        });
        return rig.kernel.shutdown().await;
    }
    let record = retry_record(&rig, parent, child).await;
    assert_eq!(record.status, DelegationStatus::Failed);
    let reason = record.results[0].reason.as_deref().unwrap();
    assert!(reason.contains(CAPACITY));
    assert!(reason.contains("5 retries; 6 tries"));
    let label = format!("failed ({reason})");
    assert_retry_report(&rig, parent, child, DelegationStatus::Failed, &label).await;
    assert_eq!(parent_capacity_progress(&rig, parent).await, progress);
    let sessions = &rig.kernel.sessions;
    let page = wait_for("the retry limit notice", async || {
        let page = sessions
            .transcript(child, PageRequest::default())
            .await
            .ok()?;
        let code = crate::scheduled::RETRY_EXHAUSTED_CODE;
        let found = page
            .items
            .iter()
            .any(|item| matches!(&item.body, ItemBody::Notice(notice) if notice.code == code));
        found.then_some(page)
    })
    .await;
    let notices: Vec<_> = page
        .items
        .into_iter()
        .filter_map(|item| match item.body {
            ItemBody::Notice(notice) => Some(notice.message),
            _ => None,
        })
        .collect();
    let (last, waits) = notices.split_last().unwrap();
    assert_eq!(waits, expected);
    let message = "The provider kept refusing the turn; there are no more automatic tries.";
    assert!(last.contains(message));
    assert!(last.contains("5 retries; 6 tries"));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn unhinted_delegate_failure_settles_without_retry() {
    use fleet_core::event::TurnOutcome;

    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry try again", 0).await;
    let row = rig.kernel.sessions.get(child).await.unwrap();
    assert!(matches!(
        row.last_turn.unwrap().outcome,
        TurnOutcome::Failed {
            retryable: true,
            ..
        }
    ));
    assert_retry_report(
        &rig,
        parent,
        child,
        DelegationStatus::Failed,
        "failed (try again)",
    )
    .await;
    assert!(retry_owner(&rig, child).await.wait.is_none());
    advance_retry_step(1, child).await;
    assert!(attempts.try_recv().is_err());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn person_turn_supersedes_sleeping_delegate_retry() {
    use fleet_protocol::{
        RequestBody, ResponseBody,
        request::{SendOptions, SendTurnIfBusy},
    };

    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let child = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    assert_retry_wait(&rig, parent, child).await;
    let kernel = Arc::clone(&rig.kernel);
    let send = tokio::spawn(async move {
        kernel
            .handle(
                &RequestCtx::internal(),
                RequestBody::SendTurn {
                    session: child,
                    input: TurnInput::text("!wait"),
                    options: SendOptions::default(),
                    if_busy: SendTurnIfBusy::Reject,
                    source_label: None,
                },
            )
            .await
            .unwrap()
    });
    let person = retry_dispatch(&mut attempts).await;
    assert_eq!(person.session, child);
    person.reply.send(Ok(())).unwrap();
    assert!(
        matches!(send.await.unwrap(), ResponseBody::TurnStarted { turn } if turn == person.turn)
    );
    rig.wait_state(child, &SessionState::Running { turn: person.turn })
        .await;
    wait_for("the person's new broker turn stamp", || async {
        let stamp = rig.inner().state.lock().runs[&child].turn;
        stamp.filter(|stamp| stamp.turn == person.turn)
    })
    .await;
    advance_retry_step(1, child).await;
    rig.kernel
        .sessions
        .steer(child, TurnInput::text("finish the turn"))
        .await
        .unwrap();
    rig.turn_ended(child, person.turn).await;
    assert_retry_report(
        &rig,
        parent,
        child,
        DelegationStatus::Completed,
        "completed",
    )
    .await;
    assert!(attempts.try_recv().is_err());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn delegate_retries_obey_the_tree_slot_limit() {
    let (rig, mut attempts) = retry_rig(1).await;
    let parent = rig.root().await;
    let first = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    assert_retry_wait(&rig, parent, first).await;
    let second = retry_delegate(&rig, parent, &mut attempts, "!fail-retry 503", 0).await;
    assert_retry_wait(&rig, parent, second).await;
    assert_eq!(rig.kernel.broker.tree_stats(parent).active, 2);
    advance_retry_time(Duration::from_secs(90)).await;
    let retry = retry_dispatch(&mut attempts).await;
    assert_retry_input(&retry);
    let other = if retry.session == first {
        second
    } else {
        first
    };
    wait_for("one running retry and one queued retry", || async {
        let stats = rig.kernel.broker.tree_stats(parent);
        (stats.running == 1 && stats.queued == 1).then_some(())
    })
    .await;
    assert!(attempts.try_recv().is_err());
    retry.reply.send(Ok(())).unwrap();
    rig.turn_ended(retry.session, retry.turn).await;
    let queued = retry_dispatch(&mut attempts).await;
    assert_eq!(queued.session, other);
    assert_retry_input(&queued);
    assert_eq!(rig.kernel.broker.tree_stats(parent).running, 1);
    queued.reply.send(Ok(())).unwrap();
    rig.turn_ended(other, queued.turn).await;
    for child in [first, second] {
        assert_retry_report(
            &rig,
            parent,
            child,
            DelegationStatus::Completed,
            "completed",
        )
        .await;
    }
    assert!(attempts.try_recv().is_err());
    rig.kernel.shutdown().await;
}

/// Wait for the broker to handle a delegate's completed turn (not merely
/// the actor's Idle row, which precedes the hook).
async fn background_idle(rig: &Rig, parent: SessionId, child: SessionId) {
    wait_for("background turn handled", || async {
        let page = rig
            .kernel
            .broker
            .list(parent, PageRequest::default())
            .await
            .unwrap();
        page.items
            .into_iter()
            .find(|d| d.child == child && d.phase == DelegationPhase::Idle)
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_turn_waits_for_followup_and_counts_until_exactly_one_report() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let out = rig
        .tool(
            root,
            "fleet_delegate",
            json!({
                "agent": "fake:chunks=1", "prompt": "!background shell build"
            }),
        )
        .await;
    let child: SessionId = out["delegate"].as_str().unwrap().parse().unwrap();
    background_idle(&rig, root, child).await;
    assert!(
        rig.inner().deliver_now(root).await.is_none(),
        "a completed turn with live background work must not send a finished notice"
    );
    assert_eq!(rig.kernel.broker.tree_stats(root).active, 1);
    assert_eq!(rig.kernel.broker.tree_stats(root).running, 0);

    // Another report must still count the waiting delegate in its footer.
    let other = rig.long_delegate(root).await;
    rig.finish(root, other).await;
    rig.inner().deliver_now(root).await.unwrap();
    wait_for("other report", || async {
        (rig.mentions(root, other).await == 1).then_some(())
    })
    .await;
    rig.wait_state(root, &SessionState::Idle).await;
    rig.actor_idle(root).await;
    assert!(
        rig.user_texts(root)
            .await
            .last()
            .unwrap()
            .contains("1 of your delegates is still running")
    );

    let turn = rig.send(child, "!background clear\nfinal answer").await;
    rig.turn_ended(child, turn).await;
    wait_for("background delegation settled", || async {
        rig.delegation_settled(root, child).await.then_some(())
    })
    .await;
    rig.inner().deliver_now(root).await.unwrap();
    wait_for("final report", || async {
        (rig.mentions(root, child).await == 1).then_some(())
    })
    .await;
    assert!(rig.inner().deliver_now(root).await.is_none());
    assert_eq!(rig.kernel.broker.tree_stats(root).active, 0);
    let page = rig
        .kernel
        .broker
        .list(root, PageRequest::default())
        .await
        .unwrap();
    let rec = page.items.iter().find(|d| d.child == child).unwrap();
    assert_eq!(rec.generation, 1);
    assert_eq!(rec.results.len(), 1);
    assert_eq!(rec.status, DelegationStatus::Completed);
    assert!(
        rig.user_texts(root)
            .await
            .last()
            .unwrap()
            .contains("none of your delegates is still running")
    );
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_idle_stop_ends_the_generation() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let out = rig
        .tool(
            root,
            "fleet_delegate",
            json!({
                "agent": "fake:chunks=1", "prompt": "!background shell build"
            }),
        )
        .await;
    let child: SessionId = out["delegate"].as_str().unwrap().parse().unwrap();
    background_idle(&rig, root, child).await;
    rig.kernel
        .sessions
        .stop(child)
        .await
        .expect("idle background wait can be stopped");
    wait_for("stopped background delegation", || async {
        rig.delegation_settled(root, child).await.then_some(())
    })
    .await;
    let page = rig
        .kernel
        .broker
        .list(root, PageRequest::default())
        .await
        .unwrap();
    let rec = page.items.iter().find(|d| d.child == child).unwrap();
    assert_eq!(rec.status, DelegationStatus::Stopped);
    assert_eq!(rec.reason.as_deref(), Some("stopped"));
    assert_eq!(rec.results.len(), 1);
    assert_eq!(rig.kernel.broker.tree_stats(root).active, 0);
    rig.kernel.shutdown().await;
}

async fn start_background(rig: &Rig, root: SessionId) -> SessionId {
    start_background_with(rig, root, "fake:chunks=1").await
}

async fn start_background_with(rig: &Rig, root: SessionId, agent: &str) -> SessionId {
    let out = rig
        .tool(
            root,
            "fleet_delegate",
            json!({
                "agent": agent, "prompt": "!background shell build"
            }),
        )
        .await;
    let child = out["delegate"].as_str().unwrap().parse().unwrap();
    background_idle(rig, root, child).await;
    child
}

async fn clear_background(rig: &Rig, child: SessionId) {
    rig.probe
        .sink(child)
        .send(HarnessEvent::BackgroundWork {
            tasks: Vec::new(),
            truncated: false,
        })
        .await
        .unwrap();
    wait_for("background cleared", || async {
        rig.kernel
            .sessions
            .get(child)
            .await
            .unwrap()
            .background
            .is_empty()
            .then_some(())
    })
    .await;
}

async fn native_start(rig: &Rig, child: SessionId) -> TurnId {
    let turn = TurnId::new();
    rig.probe
        .sink(child)
        .emit(fleet_core::EventKind::TurnStarted {
            turn,
            provenance: fleet_core::event::Provenance::System,
        })
        .await
        .unwrap();
    wait_for("native follow-up started", || async {
        (rig.state(child).await == SessionState::Running { turn }).then_some(())
    })
    .await;
    turn
}

async fn native_end(rig: &Rig, child: SessionId, turn: TurnId) {
    rig.probe
        .sink(child)
        .emit(fleet_core::EventKind::TurnEnded {
            turn,
            outcome: fleet_core::event::TurnOutcome::Completed,
            usage: None,
        })
        .await
        .unwrap();
    rig.turn_ended(child, turn).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_clear_before_native_followup_does_not_settle() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = start_background(&rig, root).await;
    clear_background(&rig, child).await;
    assert!(rig.inner().deliver_now(root).await.is_none());
    assert!(!rig.delegation_settled(root, child).await);
    let turn = native_start(&rig, child).await;
    assert!(rig.inner().deliver_now(root).await.is_none());
    native_end(&rig, child, turn).await;
    wait_for("native follow-up settled", || async {
        rig.delegation_settled(root, child).await.then_some(())
    })
    .await;
    rig.inner().deliver_now(root).await.unwrap();
    wait_for("one report", || async {
        (rig.mentions(root, child).await == 1).then_some(())
    })
    .await;
    assert!(rig.inner().deliver_now(root).await.is_none());
    rig.kernel.shutdown().await;
}

async fn idle_after_native_background_turn(rig: &Rig, root: SessionId) -> SessionId {
    idle_after_native_background_turn_with(rig, root, "fake:chunks=1").await
}

async fn idle_after_native_background_turn_with(
    rig: &Rig,
    root: SessionId,
    agent: &str,
) -> SessionId {
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    let child = start_background_with(rig, root, agent).await;
    let (proof, epoch) = {
        let state = rig.inner().state.lock();
        let run = &state.runs[&child];
        (
            run.owned_wait.unwrap(),
            run.background_wait.as_ref().unwrap().epoch,
        )
    };
    clear_background(rig, child).await;
    let turn = native_start(rig, child).await;
    native_end(rig, child, turn).await;
    rig.actor_idle(child).await;
    assert_eq!(rig.state(child).await, SessionState::Idle);
    let owner = rig
        .inner()
        .deps
        .store
        .read(move |conn| owner_snapshot(conn, child))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(owner.phase, OwnerPhase::Waiting);
    assert_eq!(owner.key, proof.key);
    assert_eq!(owner.provider_fence, None);
    let state = rig.inner().state.lock();
    let run = &state.runs[&child];
    assert_eq!(run.owned_wait, Some(proof));
    assert_eq!(run.background_wait.as_ref().unwrap().epoch, epoch);
    child
}

#[tokio::test]
async fn cutover_idle_scan_preserves_the_live_background_timeout() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let sessions = &rig.kernel.sessions;
    sessions
        .update_with_pin(root, None, None, None, Some(true), None)
        .await
        .unwrap();
    let child = idle_after_native_background_turn(&rig, root).await;
    let life = sessions.writer_life(child).unwrap();

    let parked = sessions.run_idle_park().await;
    let after_scan = rig.state(child).await;
    let after_scan_life = sessions.writer_life(child);
    tokio::time::pause();
    tokio::time::advance(super::settle::BACKGROUND_WAIT_LIMIT).await;
    tokio::time::resume();
    wait_for("the timeout or the retired timer", || async {
        let state = rig.inner().state.lock();
        state
            .runs
            .get(&child)
            .is_none_or(|run| after_scan == SessionState::Parked && run.background_wait.is_none())
            .then_some(())
    })
    .await;
    let result = record(&rig, root, child).await;
    let after_tick = rig.state(child).await;
    assert_eq!(
        (
            parked,
            after_scan,
            after_tick,
            result.reason.as_deref(),
            result.results.len()
        ),
        (
            0,
            SessionState::Idle,
            SessionState::Idle,
            Some("background_wait_timeout"),
            1
        ),
        "the scan must leave the actor live so the timer can settle the wait"
    );
    assert_eq!(after_scan_life, Some(life));
    assert_eq!(result.generation, 1);
    assert_eq!(result.status, DelegationStatus::Failed);
    let confirmed: u32 = rig
        .inner()
        .deps
        .store
        .read(move |conn| {
            Ok(conn.query_row(
                "SELECT COUNT(*) FROM broker_delivery_owner_operations
                 WHERE session_id = ?1 AND kind = 'confirm_expired_wait_close'",
                [child.as_uuid()],
                |row| row.get(0),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(confirmed, 0);
    assert_eq!(rig.state(root).await, SessionState::Idle);
    rig.inner().deliver_now(root).await.unwrap();
    wait_for("one timeout report", || async {
        (rig.mentions(root, child).await == 1).then_some(())
    })
    .await;
    assert!(
        rig.user_texts(root)
            .await
            .iter()
            .any(|text| text.contains("background_wait_timeout"))
    );
    assert!(rig.inner().deliver_now(root).await.is_none());
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_idle_control_plain_session_parks() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let session = rig.root().await;
    assert_eq!(rig.kernel.sessions.run_idle_park().await, 1);
    assert_eq!(rig.state(session).await, SessionState::Parked);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_idle_control_wait_without_timer_parks() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = rig.delegate(root, "fake:chunks=1,steer=1", "!wait").await;
    let grandchild = rig.delegate(child, "fake:chunks=1", "!wait").await;
    rig.kernel
        .sessions
        .steer(child, TurnInput::text("finish this turn"))
        .await
        .unwrap();
    background_idle(&rig, root, child).await;
    rig.actor_idle(child).await;
    {
        let state = rig.inner().state.lock();
        let run = &state.runs[&child];
        assert!(run.owned_wait.is_some());
        assert!(run.wait_completion.is_some());
        assert!(run.background_wait.is_none());
    }
    assert_eq!(rig.kernel.sessions.run_idle_park().await, 1);
    assert_eq!(rig.state(child).await, SessionState::Parked);
    assert!(matches!(
        rig.state(grandchild).await,
        SessionState::Running { .. }
    ));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_idle_control_retired_timer_parks() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = idle_after_native_background_turn(&rig, root).await;
    let inner = rig.inner();
    let epoch = {
        let mut state = inner.state.lock();
        let run = state.runs.get_mut(&child).unwrap();
        let mut obsolete = run.owned_wait.unwrap();
        obsolete.turn.turn = TurnId::new();
        run.owned_wait = Some(obsolete);
        run.background_wait.as_mut().unwrap().proof = Some(obsolete);
        run.background_epoch
    };
    inner.background_expired(child, 1, epoch);
    wait_for("the obsolete turn to retire the timer", || async {
        inner.state.lock().runs[&child]
            .background_wait
            .is_none()
            .then_some(())
    })
    .await;
    rig.actor_idle(child).await;
    assert_eq!(rig.kernel.sessions.run_idle_park().await, 1);
    assert_eq!(rig.state(child).await, SessionState::Parked);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_idle_control_person_park_closes() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = idle_after_native_background_turn(&rig, root).await;
    rig.kernel.sessions.park(child).await.unwrap();
    assert_eq!(rig.state(child).await, SessionState::Parked);
    assert!(!rig.delegation_settled(root, child).await);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_idle_control_parent_park_closes() {
    use crate::ctx::{Caller, Evidence, SessionCaller};
    use fleet_protocol::{RequestBody, ResponseBody};

    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = idle_after_native_background_turn(&rig, root).await;
    let mut ctx = RequestCtx::internal();
    ctx.caller = Caller::Session(SessionCaller {
        session: Some(root),
        harness: None,
        evidence: Evidence::Credential,
    });
    assert!(matches!(
        rig.kernel
            .handle(&ctx, RequestBody::ParkSession { id: child })
            .await
            .unwrap(),
        ResponseBody::Ok
    ));
    assert_eq!(rig.state(child).await, SessionState::Parked);
    assert!(!rig.delegation_settled(root, child).await);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_idle_control_capacity_reclaimer_parks() {
    let rig = Rig::with(Limits {
        max_live_sessions: 2,
        idle_park_after: Duration::from_hours(1),
        ..quiet()
    })
    .await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = idle_after_native_background_turn(&rig, root).await;
    let admitted = rig.root().await;
    assert!(rig.kernel.sessions.is_live(admitted));
    assert_eq!(rig.state(child).await, SessionState::Parked);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_idle_control_interrupt_requires_a_turn() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = idle_after_native_background_turn(&rig, root).await;
    let sessions = &rig.kernel.sessions;
    assert_eq!(
        sessions.interrupt(child).await.unwrap_err().message,
        "no turn is running"
    );
    let turn = native_start(&rig, child).await;
    sessions.interrupt(child).await.unwrap();
    rig.probe
        .sink(child)
        .emit(fleet_core::EventKind::TurnEnded {
            turn,
            outcome: fleet_core::event::TurnOutcome::Interrupted,
            usage: None,
        })
        .await
        .unwrap();
    rig.turn_ended(child, turn).await;
    rig.actor_idle(child).await;
    assert_eq!(rig.state(child).await, SessionState::Idle);
    assert!(!rig.delegation_settled(root, child).await);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_idle_control_stop_before_timeout_preserves_its_reason() {
    use fleet_protocol::RequestBody;

    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    for parent_stop in [true, false] {
        let child = idle_after_native_background_turn(&rig, root).await;
        let epoch = rig.inner().state.lock().runs[&child].background_epoch;
        let reason = if parent_stop {
            rig.tool(root, "fleet_delegate_stop", json!({"delegate": child}))
                .await;
            "stopped_by_parent"
        } else {
            let mut ctx = RequestCtx::internal();
            ctx.caller = crate::ctx::Caller::Person;
            rig.kernel
                .handle(
                    &ctx,
                    RequestBody::StopSession {
                        id: child,
                        scope: StopScope::Session,
                    },
                )
                .await
                .unwrap();
            "stopped"
        };
        wait_for("the stop settlement", || async {
            rig.delegation_settled(root, child).await.then_some(())
        })
        .await;
        rig.inner().background_expired(child, 1, epoch);
        let result = record(&rig, root, child).await;
        assert_eq!(result.status, DelegationStatus::Stopped);
        assert_eq!(result.reason.as_deref(), Some(reason));
        assert_eq!(result.results.len(), 1);
        assert_eq!(rig.inner().deliver_now(root).await.is_none(), parent_stop);
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_idle_control_timeout_before_stop_preserves_one_result() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = idle_after_native_background_turn(&rig, root).await;
    let sessions = &rig.kernel.sessions;
    let (committed, close) = sessions.background_expiry_commit_gate().arm(child);
    let epoch = rig.inner().state.lock().runs[&child].background_epoch;
    rig.inner().background_expired(child, 1, epoch);
    tokio::time::timeout(WAIT, committed)
        .await
        .unwrap()
        .unwrap();
    let mut stop = Box::pin(sessions.stop(child));
    assert!(futures::poll!(&mut stop).is_pending());
    close.send(()).unwrap();
    stop.await.unwrap();
    wait_for("one timeout settlement", || async {
        rig.delegation_settled(root, child).await.then_some(())
    })
    .await;
    let result = record(&rig, root, child).await;
    assert_eq!(result.status, DelegationStatus::Failed);
    assert_eq!(result.reason.as_deref(), Some("background_wait_timeout"));
    assert_eq!(result.results.len(), 1);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_idle_control_shutdown_parks_and_does_not_restore_the_timer() {
    let mut rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = idle_after_native_background_turn(&rig, root).await;
    tokio::time::timeout(Duration::from_secs(10), rig.restart())
        .await
        .expect("shutdown parks the delegate before the fallback deadline");
    assert_eq!(rig.state(child).await, SessionState::Parked);
    assert!(
        rig.inner()
            .state
            .lock()
            .runs
            .get(&child)
            .is_none_or(|run| run.background_wait.is_none())
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_idle_undo_keeps_the_original_timer() {
    expiry_gate_person_send_undoes_wake(Some(UndoTimer::Exact)).await;
}

#[tokio::test]
async fn cutover_idle_unregister_releases_only_its_grant() {
    use crate::sessions::SessionHooks;

    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let sessions = &rig.kernel.sessions;
    let victim =
        idle_after_native_background_turn_with(&rig, root, "fake:chunks=1,panic_on_park=1").await;
    for _ in 0..7 {
        idle_after_native_background_turn(&rig, root).await;
    }
    assert_eq!(sessions.run_idle_park().await, 0);
    let hooks = super::Hooks(Arc::downgrade(rig.inner()));
    let (incarnation, life) = sessions.writer_life(victim).unwrap();
    hooks.actor_unregistered(SessionId::new(), (incarnation, life));
    hooks.actor_unregistered(victim, (incarnation + 1, life));
    hooks.actor_unregistered(victim, (incarnation, life - 1));
    assert_eq!(rig.inner().state.lock().idle_wait_grants.len(), 8);
    let next = idle_after_native_background_turn(&rig, root).await;
    assert!(
        tokio::time::timeout(WAIT, sessions.park(victim))
            .await
            .unwrap()
            .is_err()
    );
    wait_for("the actor registration is gone", || async {
        (!sessions.is_live(victim)).then_some(())
    })
    .await;
    assert!(
        rig.inner().state.lock().runs[&victim]
            .installed_timed_wait()
            .is_some()
    );
    assert_eq!(rig.state(victim).await, SessionState::Idle);
    assert_eq!(
        hooks.protect_idle_wait(next, sessions.writer_life(next).unwrap()),
        Some(true),
        "only seven registered actors still hold grants"
    );
    assert_eq!(rig.inner().state.lock().idle_wait_grants.len(), 8);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_idle_wait_cap_is_shared_and_reuses_grants() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let roots = [rig.root().await, rig.root().await];
    let sessions = &rig.kernel.sessions;
    let mut children = Vec::new();
    for index in 0..9 {
        let root = roots[index % roots.len()];
        children.push((root, idle_after_native_background_turn(&rig, root).await));
    }
    let output = rig.home.join("idle-scan.jsonl");
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(std::fs::File::create(&output).unwrap())
        .json()
        .finish();
    let capture = tracing::subscriber::set_default(subscriber);
    assert_eq!(sessions.run_idle_park().await, 1);
    let mut protected = Vec::new();
    let mut parked = None;
    for (root, child) in children {
        if sessions.is_live(child) {
            assert_eq!(rig.state(child).await, SessionState::Idle);
            protected.push((root, child));
        } else {
            assert_eq!(rig.state(child).await, SessionState::Parked);
            assert!(parked.replace(child).is_none());
        }
    }
    assert_eq!(protected.len(), 8);
    assert_eq!(
        sessions.run_idle_park().await,
        0,
        "keep the eight existing grants"
    );
    drop(capture);
    let output = std::fs::read_to_string(output).unwrap();
    let cap_note = "The timed-wait limit of eight is full. The idle scan can park this session.";
    let notes: Vec<Value> = output
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|event| event["fields"]["message"] == cap_note)
        .collect();
    let [note] = notes.as_slice() else {
        panic!("the periodic scan records exactly one cap note: {notes:?}");
    };
    assert_eq!(note["level"], "INFO");
    assert_eq!(
        note["fields"],
        json!({
            "message": cap_note, "session": parked.unwrap().to_string(),
            "policy": "IdleTimeout", "timed_wait": true, "protected": false,
        })
    );
    let (root, victim) = protected[0];
    rig.tool(root, "fleet_delegate_stop", json!({"delegate": victim}))
        .await;
    wait_for("the stopped delegate to release its wait", || async {
        rig.delegation_settled(root, victim).await.then_some(())
    })
    .await;
    let next = idle_after_native_background_turn(&rig, root).await;
    assert_eq!(sessions.run_idle_park().await, 0);
    assert!(sessions.is_live(next));
    rig.kernel.shutdown().await;
}

async fn assert_idle_wait_releases_grant(release: impl FnOnce(&Rig, SessionId)) {
    use crate::sessions::SessionHooks;

    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let victim = idle_after_native_background_turn(&rig, root).await;
    for _ in 0..7 {
        idle_after_native_background_turn(&rig, root).await;
    }
    let sessions = &rig.kernel.sessions;
    assert_eq!(sessions.run_idle_park().await, 0, "fill all eight grants");
    release(&rig, victim);
    let next = idle_after_native_background_turn(&rig, root).await;
    let hooks = super::Hooks(Arc::downgrade(rig.inner()));
    assert_eq!(
        hooks.protect_idle_wait(next, sessions.writer_life(next).unwrap()),
        Some(true),
        "the next wait can get a grant before the prior holder parks"
    );
    assert_eq!(
        sessions.run_idle_park().await,
        1,
        "park only the prior holder"
    );
    assert_eq!(rig.state(victim).await, SessionState::Parked);
    assert_eq!(rig.state(next).await, SessionState::Idle);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_idle_wait_release_on_timer_removal() {
    assert_idle_wait_releases_grant(|rig, child| {
        let mut state = rig.inner().state.lock();
        assert!(
            state
                .runs
                .get_mut(&child)
                .unwrap()
                .background_wait
                .take()
                .is_some()
        );
    })
    .await;
}

#[tokio::test]
async fn cutover_idle_wait_release_on_turn_reset() {
    assert_idle_wait_releases_grant(|rig, child| {
        let mut state = rig.inner().state.lock();
        state.runs.get_mut(&child).unwrap().reset_turns(true);
    })
    .await;
}

#[tokio::test]
async fn cutover_idle_wait_release_on_owned_submission() {
    use crate::sessions::SessionHooks;

    assert_idle_wait_releases_grant(|rig, child| {
        let inner = rig.inner();
        let owner = {
            let mut state = inner.state.lock();
            let issuer = inner.reservation_issuer.read();
            let run = state.runs.get_mut(&child).unwrap();
            let mut owner = run.owned_wait.unwrap().key;
            owner.reservation = Some(run.reserve_slot(issuer.as_ref().unwrap()).id());
            owner
        };
        super::Hooks(Arc::downgrade(inner)).owned_turn_submitting(
            child,
            TurnId::new(),
            owner,
            false,
        );
        assert!(inner.state.lock().runs[&child].owned_wait.is_none());
    })
    .await;
}

#[tokio::test]
async fn cutover_idle_wait_rejects_a_different_proof_on_the_same_marker() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = idle_after_native_background_turn(&rig, root).await;
    let sessions = &rig.kernel.sessions;
    assert_eq!(sessions.run_idle_park().await, 0);
    {
        let mut state = rig.inner().state.lock();
        let proof = state
            .runs
            .get_mut(&child)
            .unwrap()
            .owned_wait
            .as_mut()
            .unwrap();
        proof.key.revision += 1;
    }
    assert_eq!(sessions.run_idle_park().await, 1);
    assert_eq!(rig.state(child).await, SessionState::Parked);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_idle_wait_rejects_stale_writer_life() {
    use crate::sessions::SessionHooks;

    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = idle_after_native_background_turn(&rig, root).await;
    let (incarnation, life) = rig.kernel.sessions.writer_life(child).unwrap();
    let hooks = super::Hooks(Arc::downgrade(rig.inner()));
    assert_eq!(
        hooks.protect_idle_wait(child, (incarnation + 1, life)),
        None
    );
    assert_eq!(
        hooks.protect_idle_wait(child, (incarnation, life + 1)),
        None
    );
    assert_eq!(
        hooks.protect_idle_wait(child, (incarnation, life)),
        Some(true)
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn cutover_idle_wait_requires_current_owned_wait_and_result() {
    use crate::sessions::SessionHooks;
    use fleet_store::broker_delivery::EndEvidence;

    type StateEdit = fn(&mut super::state::Run);
    let edits: &[(&str, StateEdit)] = &[
        ("owned proof", |run| run.owned_wait = None),
        ("settling", |run| run.settling = true),
        ("settlement pending", |run| run.settlement_pending = true),
        ("timer epoch", |run| run.background_epoch += 1),
        ("waiting evidence", |run| {
            run.owned_wait.as_mut().unwrap().evidence = EndEvidence::DefinitelyUnsent(None);
        }),
        ("owner parent", |run| {
            run.owned_wait.as_mut().unwrap().key.parent = None;
        }),
        ("owner generation", |run| {
            run.owned_wait.as_mut().unwrap().key.generation = Some(run.rec.generation + 1);
        }),
        ("owner reservation", |run| {
            run.owned_wait.as_mut().unwrap().key.reservation =
                Some(fleet_core::ReservationId::new());
        }),
        ("owned turn life", |run| {
            run.owned_wait.as_mut().unwrap().turn.life += 1;
        }),
        ("owned turn", |run| {
            run.owned_wait.as_mut().unwrap().turn.turn = TurnId::new();
        }),
        ("result generation", |run| {
            let stamp = &mut run.wait_completion.as_mut().unwrap().0;
            stamp.generation += 1;
            run.turn = Some(*stamp);
        }),
        ("result life", |run| run.turn_life = uuid::Uuid::now_v7()),
        ("observed turn", |run| run.turn = None),
    ];
    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let child = idle_after_native_background_turn(&rig, root).await;
        let life = rig.kernel.sessions.writer_life(child).unwrap();
        let inner = rig.inner();
        let hooks = super::Hooks(Arc::downgrade(inner));
        let (proof, turn, turn_life, epoch, stamp) = {
            let state = inner.state.lock();
            let run = &state.runs[&child];
            (
                run.owned_wait.unwrap(),
                run.turn,
                run.turn_life,
                run.background_epoch,
                run.wait_completion.as_ref().unwrap().0,
            )
        };
        for (name, edit) in edits {
            assert_eq!(hooks.protect_idle_wait(child, life), Some(true));
            {
                let mut state = inner.state.lock();
                let run = state.runs.get_mut(&child).unwrap();
                edit(run);
                if let Some(proof) = run.owned_wait {
                    run.background_wait.as_mut().unwrap().proof = Some(proof);
                }
            }
            assert_eq!(hooks.protect_idle_wait(child, life), None, "{name}");
            let mut state = inner.state.lock();
            let run = state.runs.get_mut(&child).unwrap();
            run.owned_wait = Some(proof);
            run.background_wait.as_mut().unwrap().proof = Some(proof);
            run.turn = turn;
            run.turn_life = turn_life;
            run.background_epoch = epoch;
            run.wait_completion.as_mut().unwrap().0 = stamp;
            run.settling = false;
            run.settlement_pending = false;
        }
        let saved = inner
            .state
            .lock()
            .runs
            .get_mut(&child)
            .unwrap()
            .wait_completion
            .take();
        assert_eq!(hooks.protect_idle_wait(child, life), None, "saved result");
        inner
            .state
            .lock()
            .runs
            .get_mut(&child)
            .unwrap()
            .wait_completion = saved;
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cutover_idle_wait_park_releases_an_exact_grant_without_a_reader() {
    use crate::sessions::SessionHooks;
    use fleet_store::broker_delivery::owner_snapshot;

    for capacity in [false, true] {
        tokio::time::timeout(WAIT, async {
            let rig = Rig::with(Limits {
                max_live_sessions: 9,
                idle_park_after: Duration::from_hours(1),
                ..quiet()
            })
            .await;
            enable_cutover(&rig).await;
            let root = rig.root().await;
            let mut holders = Vec::new();
            for _ in 0..8 {
                holders.push(idle_after_native_background_turn(&rig, root).await);
            }
            let sessions = &rig.kernel.sessions;
            let inner = rig.inner();
            assert_eq!(sessions.run_idle_park().await, 0);
            let oldest = holders[0];
            let (incarnation, life) = sessions.writer_life(oldest).unwrap();
            inner.left(
                &SessionEnd {
                    state: SessionState::Parked,
                    writer_life: Some((incarnation, life + 1)),
                    ..stopped(oldest)
                },
                false,
            );
            assert_eq!(inner.state.lock().idle_wait_grants.len(), 8);
            inner.left(
                &SessionEnd {
                    state: SessionState::Parked,
                    writer_life: Some((incarnation, life)),
                    ..stopped(oldest)
                },
                false,
            );
            assert_eq!(sessions.writer_life(oldest), Some((incarnation, life)));
            assert!(
                inner.state.lock().runs[&oldest]
                    .installed_timed_wait()
                    .is_some()
            );
            assert_eq!(
                inner.state.lock().idle_wait_grants.len(),
                7,
                "the Park end hook must release the grant before the actor unregisters"
            );
            assert_eq!(
                super::Hooks(Arc::downgrade(inner)).protect_idle_wait(oldest, (incarnation, life)),
                Some(true)
            );
            if !capacity {
                sessions.park(oldest).await.unwrap();
            }
            let next = idle_after_native_background_turn(&rig, root).await;
            let parked: Vec<_> = holders
                .into_iter()
                .filter(|child| !sessions.is_live(*child))
                .collect();
            let [parked] = parked.as_slice() else {
                panic!("one holder must park before the next grant: {parked:?}");
            };
            assert_eq!(rig.state(*parked).await, SessionState::Parked);
            assert!(inner.state.lock().runs[parked].background_wait.is_some());
            let mut readers = Vec::new();
            for _ in 0..fleet_store::StoreConfig::default().read_pool_size {
                let store = inner.deps.store.clone();
                let (leased, ready) = tokio::sync::oneshot::channel();
                let (release, hold) = std::sync::mpsc::channel();
                let reader = tokio::spawn(async move {
                    store
                        .read(move |_| {
                            leased.send(()).unwrap();
                            hold.recv_timeout(WAIT).unwrap();
                            Ok(())
                        })
                        .await
                        .unwrap();
                });
                readers.push((release, reader));
                ready.await.unwrap();
            }
            let parked = *parked;
            let read = inner
                .deps
                .store
                .read(move |conn| owner_snapshot(conn, parked));
            assert!(
                tokio::time::timeout(Duration::from_millis(10), read)
                    .await
                    .is_err()
            );
            let life = sessions.writer_life(next).unwrap();
            assert_eq!(
                super::Hooks(Arc::downgrade(inner)).protect_idle_wait(next, life),
                Some(true)
            );
            for (release, reader) in readers {
                release.send(()).unwrap();
                reader.await.unwrap();
            }
            assert_eq!(sessions.run_idle_park().await, 0);
            assert!(sessions.is_live(next));
            rig.kernel.shutdown().await;
        })
        .await
        .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cutover_background_expiry_commits_the_exact_wait_once() {
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let child = start_background(&rig, root).await;
        let inner = rig.inner();
        let (generation, epoch) = {
            let state = inner.state.lock();
            let run = &state.runs[&child];
            (
                run.rec.generation,
                run.background_wait.as_ref().unwrap().epoch,
            )
        };
        let store = &inner.deps.store;
        let previous = store
            .read(move |conn| owner_snapshot(conn, child))
            .await
            .unwrap()
            .unwrap();
        let (closing, continue_close) = inner.sessions.background_expiry_commit_gate().arm(child);
        let (settling, commit_settlement) = inner.persist.before_settle.arm(child);
        let (projecting, finish_projection) = inner.persist.receipt.before_projection.arm(child);
        inner.background_expired(child, generation, epoch);
        closing.await.unwrap();
        let (owner, decisions) = store
            .read(move |conn| {
                Ok((
                    owner_snapshot(conn, child)?.unwrap(),
                    conn.query_row(
                        "SELECT count(*) FROM broker_delivery_owner_operations
                         WHERE session_id = ?1 AND kind = 'expire_wait'
                           AND json_extract(outcome, '$.reason') = 'background_wait_timeout'",
                        [child.as_uuid()],
                        |row| row.get::<_, u32>(0),
                    )?,
                ))
            })
            .await
            .unwrap();
        assert_eq!(decisions, 1);
        assert_eq!(owner.turn, previous.turn);
        assert_eq!(owner.wait, previous.wait);
        assert_eq!(owner.key.revision, previous.key.revision + 1);
        continue_close.send(()).unwrap();
        settling.await.unwrap();
        let closed = store
            .read(move |conn| owner_snapshot(conn, child))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(closed.phase, OwnerPhase::WaitExpiring);
        let mut ctx = RequestCtx::internal();
        ctx.caller = crate::ctx::Caller::Person;
        let resume = || async {
            rig.kernel
                .sessions
                .resume(&ctx, child, StopScope::Session)
                .await
                .map(|_| ())
                .unwrap_err()
                .message
        };
        assert_eq!(resume().await, RETRY_ANSWER);
        commit_settlement.send(()).unwrap();
        projecting.await.unwrap();
        let settled_owner = store
            .read(move |conn| owner_snapshot(conn, child))
            .await
            .unwrap()
            .unwrap();
        assert!(!matches!(
            settled_owner.phase,
            OwnerPhase::WaitClosed | OwnerPhase::WaitExpiring
        ));
        let legacy = store
            .read(move |conn| fleet_store::delegations::get(conn, child))
            .await
            .unwrap()
            .unwrap();
        assert_ne!(legacy.reason.as_deref(), Some("background_wait_timeout"));
        let check = store.read(move |conn| fleet_store::broker_delivery::wait_expired(conn, child));
        assert!(!check.await.unwrap());
        finish_projection.send(()).unwrap();
        wait_for("exact background timeout settled", || async {
            rig.delegation_settled(root, child).await.then_some(())
        })
        .await;
        let page = rig
            .kernel
            .broker
            .list(root, PageRequest::default())
            .await
            .unwrap();
        let record = page
            .items
            .iter()
            .find(|record| record.child == child)
            .unwrap();
        assert_eq!(record.status, DelegationStatus::Failed);
        assert_eq!(record.reason.as_deref(), Some("background_wait_timeout"));
        assert_eq!(record.results.len(), 1);
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn background_timeout_fails_wait_without_stopping_session() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = start_background(&rig, root).await;
    expire_background(&rig, child);
    wait_for("background timeout settlement", || async {
        rig.delegation_settled(root, child).await.then_some(())
    })
    .await;
    assert_eq!(rig.state(child).await, SessionState::Idle);
    let result = rig
        .tool(root, "fleet_delegate_output", json!({"delegate": child}))
        .await;
    assert_eq!(result["result_status"], "failed");
    assert_eq!(result["reason"], "background_wait_timeout");
    rig.inner().deliver_now(root).await.unwrap();
    wait_for("timeout report", || async {
        (rig.mentions(root, child).await == 1).then_some(())
    })
    .await;
    let notice = rig.user_texts(root).await.concat();
    assert!(notice.contains("timed out") && notice.contains("session continues"));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn background_timeout_allows_fresh_input_and_followup() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = start_background(&rig, root).await;
    expire_background(&rig, child);
    wait_for("background timeout settlement", || async {
        rig.delegation_settled(root, child).await.then_some(())
    })
    .await;
    let input = "!background clear\nfresh input";
    let turn = rig
        .kernel
        .sessions
        .send_turn(&RequestCtx::internal(), child, TurnInput::text(input))
        .await
        .expect("the child accepts fresh input");
    rig.turn_ended(child, turn).await;
    rig.actor_idle(child).await;
    let page = rig
        .kernel
        .sessions
        .transcript(child, PageRequest::default())
        .await
        .unwrap();
    let answer = page
        .items
        .iter()
        .filter(|item| item.turn == Some(turn))
        .find_map(super::read::message_text);
    assert_eq!(answer, Some(format!("echo: {input}")));
    let followup = expiry_follow_up(&rig, root, child).await.unwrap();
    assert_eq!(followup["generation"], 2);
    let result = wait_for("follow-up answer", || async {
        let result = record(&rig, root, child).await;
        (result.generation == 2 && result.status.is_terminal()).then_some(result)
    })
    .await;
    assert_eq!(result.status, DelegationStatus::Completed);
    assert_eq!(result.latest_result().unwrap().excerpt, "echo: continue");
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn park_during_expiry_blocks_followup() {
    let (rig, root) = delegate_open_fixture(None).await;
    enable_cutover(&rig).await;
    let child = idle_after_native_background_turn(&rig, root).await;
    let gates = &rig.inner().gates;
    let (live, probe) = gates.background_expiring.arm(child);
    let (ready, apply) = gates.settlement_receipt_ready.arm(child);
    expire_background(&rig, child);
    tokio::time::timeout(WAIT, live).await.unwrap().unwrap();
    rig.kernel.sessions.park(child).await.unwrap();
    let parked = || async { (!rig.kernel.sessions.is_live(child)).then_some(()) };
    wait_for("park", parked).await;
    probe.send(()).unwrap();
    tokio::time::timeout(WAIT, ready).await.unwrap().unwrap();
    let reply = expiry_follow_up(&rig, root, child).await;
    assert!(matches!(reply, Err(error) if error.code == "conflict" && error.retryable));
    apply.send(()).unwrap();
    check_timeout(&rig, root, child).await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn expiry_followup_before_apply() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = start_background(&rig, root).await;
    let inner = rig.inner();
    let (ready, apply) = inner.gates.settlement_receipt_ready.arm(child);
    expire_background(&rig, child);
    tokio::time::timeout(WAIT, ready).await.unwrap().unwrap();
    let reply = expiry_follow_up(&rig, root, child).await;
    apply.send(()).unwrap();
    assert!(matches!(reply, Err(error) if error.code == "conflict" && error.retryable));
    let removed = || async { (!inner.state.lock().runs.contains_key(&child)).then_some(()) };
    wait_for("expired run removal", removed).await;
    clear_background(&rig, child).await;
    let followup = expiry_follow_up(&rig, root, child).await.unwrap();
    assert_eq!(followup["generation"], 2);
    wait_for("follow-up settlement", removed).await;
    let transcript = inner.sessions.transcript(child, PageRequest::default());
    let page = transcript.await.unwrap();
    let answers = page.items.iter().filter_map(super::read::message_text);
    assert_eq!(answers.filter(|text| text == "echo: continue").count(), 1);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn native_after_expiry_can_park() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = start_background(&rig, root).await;
    let inner = rig.inner();
    let (ready, apply) = inner.gates.settlement_receipt_ready.arm(child);
    expire_background(&rig, child);
    tokio::time::timeout(WAIT, ready).await.unwrap().unwrap();
    apply.send(()).unwrap();
    let removed = || async { (!inner.state.lock().runs.contains_key(&child)).then_some(()) };
    wait_for("expired run removal", removed).await;
    let turn = native_start(&rig, child).await;
    native_end(&rig, child, turn).await;
    rig.actor_idle(child).await;
    clear_background(&rig, child).await;
    rig.kernel.sessions.park(child).await.unwrap();
    assert_eq!(rig.state(child).await, SessionState::Parked);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn expiry_park_stop_resume() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = start_background(&rig, root).await;
    clear_background(&rig, child).await;
    let (settling, settle) = rig.inner().persist.before_settle.arm(child);
    expire_background(&rig, child);
    tokio::time::timeout(WAIT, settling).await.unwrap().unwrap();
    rig.kernel.sessions.park(child).await.unwrap();
    let removed = || async { (!rig.kernel.sessions.is_live(child)).then_some(()) };
    wait_for("the parked actor to unregister", removed).await;
    let mut ctx = RequestCtx::internal();
    ctx.caller = crate::ctx::Caller::Person;
    let stop = RequestBody::StopSession {
        id: child,
        scope: StopScope::Session,
    };
    rig.kernel.handle(&ctx, stop).await.unwrap();
    settle.send(()).unwrap();
    rig.resume(child).await;
    assert!(!rig.inner().state.lock().runs.contains_key(&child));
    let result = record(&rig, root, child).await;
    assert_eq!(result.results.len(), 1);
    assert_eq!(result.results[0].status, DelegationStatus::Stopped);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn native_pair_while_marked() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = start_background(&rig, root).await;
    clear_background(&rig, child).await;
    let (settling, settle) = rig.inner().persist.before_settle.arm(child);
    expire_background(&rig, child);
    tokio::time::timeout(WAIT, settling).await.unwrap().unwrap();
    let phase = retry_owner(&rig, child).await.phase;
    assert_eq!(
        phase,
        fleet_store::broker_delivery::OwnerPhase::WaitExpiring
    );
    let turn = native_start(&rig, child).await;
    native_end(&rig, child, turn).await;
    rig.actor_idle(child).await;
    assert_eq!(rig.state(child).await, SessionState::Idle);
    settle.send(()).unwrap();
    check_timeout(&rig, root, child).await;
    assert_eq!(retry_owner(&rig, child).await.provider_fence, None);
    rig.person_writes(child, "continue").await;
    rig.kernel.shutdown().await;
}

async fn check_timeout(rig: &Rig, root: SessionId, child: SessionId) {
    wait_for("expired run removal", || async {
        (!rig.inner().state.lock().runs.contains_key(&child)).then_some(())
    })
    .await;
    let result = record(rig, root, child).await;
    assert_eq!(result.reason.as_deref(), Some("background_wait_timeout"));
    assert_eq!(result.results.len(), 1);
}

async fn expired_tasks() -> (Rig, SessionId, SessionId) {
    let rig = Rig::with(Limits {
        max_live_sessions: 2,
        idle_park_after: Duration::from_hours(1),
        ..quiet()
    })
    .await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = start_background(&rig, root).await;
    let turn = native_start(&rig, child).await;
    let fail = fleet_core::event::TurnOutcome::Failed {
        message: "native failure".into(),
        retryable: false,
    };
    let sink = rig.probe.sink(child);
    sink.emit_turn_end(turn, fail, None, false).await.unwrap();
    rig.turn_ended(child, turn).await;
    rig.actor_idle(child).await;
    expire_background(&rig, child);
    check_timeout(&rig, root, child).await;
    (rig, root, child)
}

#[tokio::test]
async fn reclaim_notifies_idle_busy_and_parked_parents() {
    for case in ["idle", "busy", "parked"] {
        Box::pin(check_reclaim(case)).await;
    }
}

#[tokio::test]
async fn reclaim_checks_stop_cause_authority_and_retries() {
    for case in ["manual", "shutdown", "gone", "denied", "close", "conflict"] {
        Box::pin(check_reclaim(case)).await;
    }
}

#[tokio::test]
async fn reclaim_keeps_process_authority_after_exit() {
    Box::pin(check_reclaim("narrow")).await;
    Box::pin(check_reclaim("pid")).await;
}

#[tokio::test]
async fn reclaim_rechecks_stopped_parents() {
    Box::pin(check_reclaim("live_stop")).await;
    Box::pin(check_reclaim("cold_stop")).await;
}

#[tokio::test]
async fn reclaim_respects_capacity_and_shutdown() {
    Box::pin(check_reclaim("full")).await;
    Box::pin(check_reclaim("closing")).await;
}

async fn check_reclaim(case: &str) {
    let (rig, root, mut attempts) = Box::pin(mail_timer_rig()).await;
    let sessions = &rig.kernel.sessions;
    let inner = rig.inner();
    let refusal = rig.probe.close_refusal.get_or_init(Arc::default);
    let process = matches!(case, "pid" | "narrow").then(|| {
        let child = tokio::process::Command::new("git")
            .args(["hash-object", "--stdin"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();
        *rig.probe.next_pid.lock() = child.id();
        child
    });
    let mode = (case == "denied").then_some("plan");
    let args = json!({"agent":"fake:chunks=1,plan=1", "prompt":"!background shell build", "permission_mode":mode});
    let out = rig.tool(root, "fleet_delegate", args).await;
    let child = out["delegate"].as_str().unwrap().parse().unwrap();
    background_idle(&rig, root, child).await;
    let (committed, release) = sessions.background_expiry_commit_gate().arm(child);
    expire_background(&rig, child);
    mail_step("wait expiry", committed).await.unwrap();
    release.send(()).unwrap();
    check_timeout(&rig, root, child).await;
    let accept = async |attempts: &mut _| {
        let attempt = retry_dispatch(attempts).await;
        assert_eq!(attempt.session, root);
        attempt.reply.send(Ok(())).unwrap();
        rig.turn_ended(root, attempt.turn).await;
        rig.actor_idle(root).await;
    };
    tokio::join!(Box::pin(inner.deliver_now(root)), accept(&mut attempts));
    drain_broker_events(inner).await;
    let (taken, send) = inner.gates.mail_taken.arm(root);
    let mut busy = None;
    match case {
        "busy" => busy = Some(native_start(&rig, root).await),
        "parked" | "cold_stop" => sessions.park(root).await.unwrap(),
        "gone" => sessions.stop(root).await.unwrap(),
        _ => (),
    }
    advance_retry_time(Duration::from_secs(299)).await;
    assert!(sessions.is_live(child));
    assert_eq!(mail_queue(&rig, root).len(), 0);
    if case == "shutdown" {
        rig.kernel.shutdown().await;
    } else if case == "manual" {
        sessions.stop(child).await.unwrap();
    } else {
        if case == "close" {
            *refusal.lock() = Some(child);
            let (closing, resume) = rig.probe.close_without_exit.arm(child);
            advance_retry_time(Duration::from_secs(1)).await;
            mail_step("first close", closing).await.unwrap();
            resume.send(()).unwrap();
            rig.actor_idle(child).await;
            drain_broker_events(inner).await;
            assert_eq!(mail_queue(&rig, root).len(), 0);
        }
        let (ended, _) = inner.gates.ended.arm(child);
        let credentials = &rig.kernel.deps.credentials;
        let count = inner.limits().max_queued_messages as usize;
        if case == "full" {
            for _ in 0..count {
                queue_peer_mail(&rig, root, "x");
            }
        }
        let stop = matches!(case, "live_stop" | "cold_stop");
        let push = stop.then(|| inner.gates.peer_sending.arm(root));
        let pause = (process.is_some() || case == "closing")
            .then(|| rig.probe.close_without_exit.arm(child));
        if case == "narrow" {
            let identity = sessions.harness_identities(child).identities[0];
            credentials.lower_floor(identity, PermissionMode::Plan);
        }
        advance_retry_time(Duration::from_secs(1)).await;
        if let Some((closing, resume)) = pause {
            mail_step("close started", closing).await.unwrap();
            if let Some(mut process) = process {
                let identity = sessions.harness_identities(child).identities[0];
                assert_eq!(process.id(), Some(identity.pid));
                assert!(credentials.process_authority(identity).is_some());
                assert!(process.wait().await.unwrap().success());
                assert!(credentials.process_authority(identity).is_none());
            } else {
                rig.kernel.deps.shutdown.cancel();
            }
            resume.send(()).unwrap();
        }
        if let Some((ready, resume)) = push {
            mail_step("parent read", ready).await.unwrap();
            assert_eq!(inner.state.lock().kids_of(root), 0);
            sessions.stop(root).await.unwrap();
            assert_eq!(rig.state(root).await, SessionState::Stopped);
            resume.send(()).unwrap();
        }
        mail_step("confirmed stop", ended).await.unwrap();
        if case == "full" {
            assert_eq!(mail_queue(&rig, root), vec!["x"; count]);
            assert_eq!(inner.state.lock().queued_bytes, count);
            sessions.stop(root).await.unwrap();
        }
        assert_eq!(rig.state(child).await, SessionState::Stopped);
        check_timeout(&rig, root, child).await;
    }
    drain_broker_events(inner).await;
    if case == "pid" || matches!(case, "idle" | "busy" | "parked" | "close" | "conflict") {
        let text = format!(
            "Fleet stopped delegate {child} because background tasks remained five minutes after wait expiry."
        );
        assert_eq!(mail_queue(&rig, root), [text.as_str()], "{case}");
        if case == "conflict" {
            mail_step("mail claim", taken).await.unwrap();
            let (exiting, finish) = inner.gates.mail_exiting.arm(root);
            busy = Some(native_start(&rig, root).await);
            send.send(()).unwrap();
            let error = mail_step("busy refusal", exiting).await.unwrap();
            assert_eq!(error, Some(fleet_protocol::ErrorCode::Conflict));
            let (finished, _) = inner.gates.mail_finished.arm(root);
            finish.send(()).unwrap();
            mail_step("worker exit", finished).await.unwrap();
            assert_eq!(mail_queue(&rig, root), [text.as_str()]);
        } else {
            drop(send);
        }
        if let Some(turn) = busy {
            native_end(&rig, root, turn).await;
        }
        let carrier = async {
            if case == "parked" {
                assert_eq!(rig.state(root).await, SessionState::Parked);
                rig.person_writes(root, "continue").await;
            }
        };
        tokio::join!(Box::pin(carrier), accept(&mut attempts));
        let expected = format!("[message from agent session {child}]\n{text}");
        let inputs = rig.user_texts(root).await.concat();
        assert_eq!(inputs.matches(&expected).count(), 1);
        drain_broker_events(inner).await;
    }
    assert!(attempts.try_recv().is_err());
    assert_eq!(mail_queue(&rig, root).len(), 0);
    assert_eq!(inner.state.lock().queued_bytes, 0);
    if case != "shutdown" {
        rig.kernel.shutdown().await;
    }
}

#[tokio::test]
async fn native_turn_cancels_background_grace() {
    let (rig, _, child) = expired_tasks().await;
    native_end(&rig, child, native_start(&rig, child).await).await;
    rig.actor_idle(child).await;
    tokio::time::pause();
    tokio::time::sleep(Duration::from_secs(301)).await;
    tokio::time::resume();
    assert!(rig.kernel.sessions.idle_mail_actor(child, false).is_some());
    assert_eq!(rig.inner().state.lock().mail.len(), 0);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn expired_tasks_free_permit() {
    let (rig, root, child) = expired_tasks().await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(300 - 1)).await;
    assert!(rig.kernel.sessions.is_live(child));
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::time::resume();
    rig.wait_state(child, &SessionState::Stopped).await;
    check_timeout(&rig, root, child).await;
    rig.delegate(root, "fake:chunks=1", "!wait").await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn reordered_tasks_keep_deadline() {
    refresh_tasks("!background shell A\n!background shell B", true).await;
}

#[tokio::test]
async fn refreshed_unkeyed_task_cancels_deadline() {
    refresh_tasks("!background-norun shell A\n!background shell B", false).await;
}

async fn refresh_tasks(prompt: &str, keyed: bool) {
    let (rig, root) = delegate_open_fixture(None).await;
    enable_cutover(&rig).await;
    let args = json!({"agent": "fake:chunks=1", "prompt": prompt});
    let out = rig.tool(root, "fleet_delegate", args).await;
    let child = out["delegate"].as_str().unwrap().parse().unwrap();
    background_idle(&rig, root, child).await;
    expire_background(&rig, child);
    check_timeout(&rig, root, child).await;
    let mut tasks = rig.kernel.sessions.get(child).await.unwrap().background;
    assert_eq!(tasks[0].run.is_some(), keyed);
    tasks[0].token = None;
    tasks.swap(0, 1);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(299)).await;
    let work = HarnessEvent::BackgroundWork {
        tasks,
        truncated: false,
    };
    rig.probe.sink(child).send(work).await.unwrap();
    wait_for("reordered tasks", || async {
        let row = rig.kernel.sessions.get(child).await.unwrap();
        (row.background[0].description == "B").then_some(())
    })
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    tokio::time::resume();
    if keyed {
        rig.wait_state(child, &SessionState::Stopped).await;
    } else {
        assert!(rig.kernel.sessions.idle_mail_actor(child, false).is_some());
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn old_deadline_spares_work() {
    let (rig, root, child) = expired_tasks().await;
    clear_background(&rig, child).await;
    rig.person_writes(child, "!background clear\n!background shell next")
        .await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(301)).await;
    tokio::time::resume();
    check_timeout(&rig, root, child).await;
    rig.actor_idle(child).await;
    assert_eq!(mail_queue(&rig, root).len(), 0);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn refused_wait_keeps_background_tasks_live() {
    use fleet_protocol::event::{EventBody, SubscriptionFilter};
    use fleet_store::broker_delivery::{EndDisposition, EndOwner, Write};

    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let prompt = "!wait\n!background shell build";
    let child = rig.delegate(root, "fake:chunks=1,steer=1", prompt).await;
    let inner = rig.inner();
    let sessions = &rig.kernel.sessions;
    let (ended, proceed) = inner.gates.turn.arm(child);
    let input = TurnInput::text("finish");
    sessions.steer(child, input).await.unwrap();
    tokio::time::timeout(WAIT, ended).await.unwrap().unwrap();
    let pending = inner.state.lock().runs[&child].installing.unwrap();
    let first = EndOwner {
        operation: uuid::Uuid::now_v7(),
        session: child,
        owner: pending.key,
        turn: pending.turn,
        evidence: pending.evidence,
        disposition: EndDisposition::Wait(uuid::Uuid::now_v7()),
    };
    let write = Write::EndOwner(Box::new(first));
    let command = fleet_store::WriteCmd::BrokerDelivery(Box::new(write));
    inner.deps.store.write(command).await.unwrap();
    let (released, _) = inner.gates.install_released.arm(child);
    proceed.send(()).unwrap();
    tokio::time::timeout(WAIT, released).await.unwrap().unwrap();
    assert_eq!(sessions.get(child).await.unwrap().background.len(), 1);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(301)).await;
    tokio::time::resume();
    sessions.open_snapshot(child, 1, false).await.unwrap();
    assert!(sessions.idle_mail_actor(child, false).is_some());
    assert_eq!(sessions.get(child).await.unwrap().background.len(), 1);
    let refusal = sessions.park(child).await.unwrap_err();
    assert_eq!(refusal.code, fleet_protocol::ErrorCode::Conflict);

    let mut events = rig
        .kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    rig.probe
        .sink(child)
        .send(HarnessEvent::BackgroundWork {
            tasks: Vec::new(),
            truncated: false,
        })
        .await
        .unwrap();
    restart_event(&mut events, |body| {
        matches!(body, EventBody::SessionUpserted(row) if row.id == child && row.background.is_empty())
    })
    .await;
    assert_eq!(sessions.get(child).await.unwrap().background.len(), 0);
    sessions.park(child).await.unwrap();
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn release_skips_later_wait() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = start_background(&rig, root).await;
    {
        let state = rig.inner().state.lock();
        let run = &state.runs[&child];
        let turn = run.owned_wait.unwrap().turn;
        let mut other = turn;
        other.turn = TurnId::new();
        assert!(run.another_turn_waits(other));
        assert!(!run.another_turn_waits(turn));
        let fresh = super::state::Run::new(run.rec.clone());
        assert!(!fresh.another_turn_waits(other));
    }
    rig.kernel.shutdown().await;
}

async fn parked_wait() -> (Rig, SessionId, SessionId) {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = idle_after_native_background_turn(&rig, root).await;
    rig.kernel.sessions.park(child).await.unwrap();
    let removed = || async { (!rig.kernel.sessions.is_live(child)).then_some(()) };
    wait_for("the parked actor to unregister", removed).await;
    (rig, root, child)
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn parked_stop_beats_expiry() {
    let (rig, root, child) = parked_wait().await;
    let gates = &rig.inner().gates;
    let (expiring, decide) = gates.background_expiring.arm(child);
    let (checked, _) = gates.background_checked.arm(child);
    expire_background(&rig, child);
    tokio::time::timeout(WAIT, expiring).await.unwrap().unwrap();
    let (_, settle) = gates.end.arm(child);
    rig.kernel.sessions.stop(child).await.unwrap();
    decide.send(()).unwrap();
    tokio::time::timeout(WAIT, checked).await.unwrap().unwrap();
    settle.send(()).unwrap();
    wait_for_retry_settlement(&rig, root, child).await;
    let result = retry_generation(&rig, root, child).await.record;
    assert_eq!(result.status, DelegationStatus::Stopped);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn parked_expiry_before_stop() {
    stop_during_expiry(false, false).await;
    stop_during_expiry(false, true).await;
}

#[tokio::test]
async fn person_stop_before_expiry_projection() {
    stop_during_expiry(true, false).await;
}

async fn stop_during_expiry(person: bool, late: bool) {
    let (rig, root, child) = parked_wait().await;
    let inner = rig.inner();
    let (ready, write) = inner.gates.background_expiring.arm(child);
    let (pending, settle) = inner.persist.before_settle.arm(child);
    expire_background(&rig, child);
    tokio::time::timeout(WAIT, ready).await.unwrap().unwrap();
    let (written, project) = inner.gates.background_expiring.arm(child);
    write.send(()).unwrap();
    tokio::time::timeout(WAIT, written).await.unwrap().unwrap();
    let (sender, verdict) = tokio::sync::oneshot::channel();
    {
        let mut state = inner.state.lock();
        let run = state.runs.get_mut(&child).unwrap();
        run.settlement_waiters.push(sender);
    }
    if person {
        let mut ctx = RequestCtx::internal();
        ctx.caller = crate::ctx::Caller::Person;
        let stop = RequestBody::StopSession {
            id: child,
            scope: StopScope::Session,
        };
        rig.kernel.handle(&ctx, stop).await.unwrap();
        assert!(tokio::time::timeout(WAIT, verdict).await.unwrap().unwrap());
        project.send(()).unwrap();
        drop(settle);
        assert!(!inner.state.lock().runs.contains_key(&child));
        let result = record(&rig, root, child).await;
        assert_eq!(result.status, DelegationStatus::Stopped);
        assert_eq!(result.reason.as_deref(), Some("stale_owner_released"));
        rig.kernel.shutdown().await;
        return;
    }
    rig.kernel.sessions.stop(child).await.unwrap();
    tokio::time::timeout(WAIT, pending).await.unwrap().unwrap();
    project.send(()).unwrap();
    if late {
        wait_for("pending expiry", || async {
            inner.state.lock().runs[&child].pending_expiry
        })
        .await;
        tokio::time::pause();
        let budget = super::persist::SETTLEMENT_ACK_BUDGET + WAIT;
        let confirmed = tokio::time::timeout(budget, verdict).await.unwrap();
        assert!(!confirmed.unwrap());
        tokio::time::resume();
    }
    settle.send(()).unwrap();
    check_timeout(&rig, root, child).await;
    let result = record(&rig, root, child).await;
    assert_eq!(result.status, DelegationStatus::Failed);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn parent_reads_wait_release_after_settlement() {
    let (rig, root, child) = parked_wait().await;
    rig.kernel.sessions.stop(root).await.unwrap();
    drain_broker_events(rig.inner()).await;
    expire_background(&rig, child);
    check_timeout(&rig, root, child).await;
    rig.resume(root).await;
    wait_for("timeout notice", || async {
        (!rig.inner().state.lock().notices.get(&root)?.is_empty()).then_some(())
    })
    .await;
    rig.person_writes(root, "Show the session status.").await;
    let notice = rig.user_texts(root).await.concat();
    assert_eq!(notice.matches("the session continues").count(), 1);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn reopened_parent_reads_wait_release() {
    let (rig, root, child) = parked_wait().await;
    let inner = rig.inner();
    let (ready, apply) = inner.gates.settlement_receipt_ready.arm(child);
    expire_background(&rig, child);
    tokio::time::timeout(WAIT, ready).await.unwrap().unwrap();
    rig.kernel.sessions.stop(root).await.unwrap();
    rig.resume(root).await;
    wait_for("queued timeout", || async {
        let mut state = inner.state.lock();
        let batch = state.notices.get_mut(&root)?;
        let mut entries = batch.take();
        let (_, released) = entries.first_mut()?.reason.as_mut().unwrap();
        assert!(std::mem::take(released));
        batch.restore(entries);
        Some(())
    })
    .await;
    apply.send(()).unwrap();
    check_timeout(&rig, root, child).await;
    rig.person_writes(root, "what happened?").await;
    let notice = rig.user_texts(root).await.concat();
    assert_eq!(notice.matches("the session continues").count(), 1);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn parked_due() {
    let (rig, root, child) = parked_wait().await;
    expire_background(&rig, child);
    wait_for("the parked wait to settle", || async {
        rig.delegation_settled(root, child).await.then_some(())
    })
    .await;
    let result = record(&rig, root, child).await;
    assert_eq!(result.results.len(), 1);
    assert_eq!(result.results[0].status, DelegationStatus::Failed);
    assert_eq!(result.reason.as_deref(), Some("background_wait_timeout"));
    assert!(!rig.inner().state.lock().runs.contains_key(&child));
    assert_eq!(rig.state(child).await, SessionState::Parked);
    rig.kernel.sessions.stop(root).await.unwrap();
    rig.resume(root).await;
    rig.person_writes(root, "what happened?").await;
    let notice = rig.user_texts(root).await.concat();
    assert_eq!(notice.matches("the session continues").count(), 1);
    rig.resume(child).await;
    rig.actor_idle(child).await;
    assert_eq!(record(&rig, root, child).await.results.len(), 1);
    rig.kernel.shutdown().await;
}

const RETRY_ANSWER: &str = "Retry this delegate after settlement.";
const EXPIRED_ANSWER: &str = "the wait expired; start a new delegate";

fn expire_background(rig: &Rig, child: SessionId) {
    let inner = rig.inner();
    let (generation, epoch) = {
        let state = inner.state.lock();
        let run = &state.runs[&child];
        (
            run.rec.generation,
            run.background_wait.as_ref().unwrap().epoch,
        )
    };
    inner.background_expired(child, generation, epoch);
}

async fn expiry_follow_up(
    rig: &Rig,
    root: SessionId,
    child: SessionId,
) -> Result<Value, super::error::ToolError> {
    rig.inner()
        .message(
            root,
            serde_json::from_value(json!({"delegate": child, "message": "continue"})).unwrap(),
            None,
        )
        .await
}

#[tokio::test]
async fn notice_requires_release() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let args = json!({"prompt": "!fail background_wait_timeout", "agent": "fake:chunks=1"});
    let response = rig.tool(root, "fleet_delegate", args).await;
    let child = response["delegate"].as_str().unwrap().parse().unwrap();
    wait_for("failure report", || async {
        rig.inner().deliver_now(root).await;
        (rig.mentions(root, child).await == 1).then_some(())
    })
    .await;
    let notice = rig.user_texts(root).await.concat();
    assert!(notice.contains(&format!(
        "({child}) finished: failed (background_wait_timeout)"
    )));
    assert!(!notice.contains("session continues"));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn expiry_answers_ordinary_failure_text_does_not_refuse_live_child() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let response = rig
        .tool(
            root,
            "fleet_delegate",
            json!({"prompt": "!fail background_wait_timeout", "agent": "fake:chunks=1"}),
        )
        .await;
    let child = response["delegate"].as_str().unwrap().parse().unwrap();
    wait_for("ordinary failure settles and the child is idle", || async {
        (rig.delegation_settled(root, child).await && rig.state(child).await == SessionState::Idle)
            .then_some(())
    })
    .await;
    let stored = rig
        .inner()
        .deps
        .store
        .read(move |conn| fleet_store::delegations::get(conn, child))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.reason.as_deref(), Some("background_wait_timeout"));
    assert!(rig.kernel.sessions.is_live(child));
    let mut ctx = RequestCtx::internal();
    ctx.caller = crate::ctx::Caller::Person;
    let resume = rig
        .kernel
        .sessions
        .resume(&ctx, child, StopScope::Session)
        .await;
    let followup = expiry_follow_up(&rig, root, child).await;
    assert!(
        resume.is_ok() && followup.is_ok(),
        "resume: {resume:?}, follow-up: {followup:?}"
    );
    rig.kernel.shutdown().await;
}

async fn assert_live_expiry_answer(resume: bool) {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = start_background(&rig, root).await;
    let sessions = &rig.kernel.sessions;
    let (committed, close) = sessions.background_expiry_commit_gate().arm(child);
    expire_background(&rig, child);
    tokio::time::timeout(WAIT, committed)
        .await
        .unwrap()
        .unwrap();
    assert!(sessions.is_live(child));
    let mut ctx = RequestCtx::internal();
    ctx.caller = crate::ctx::Caller::Person;
    let response = tokio::time::timeout(Duration::from_secs(3), async {
        if resume {
            sessions
                .resume(&ctx, child, StopScope::Session)
                .await
                .map(|_| ())
        } else {
            sessions
                .send_turn(&ctx, child, TurnInput::text("continue"))
                .await
                .map(|_| ())
        }
    })
    .await;
    close.send(()).unwrap();
    let error = response.expect("reply before close").unwrap_err();
    assert_eq!(error.message, RETRY_ANSWER);
    assert_eq!(error.code, fleet_protocol::ErrorCode::Unavailable);
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn expiry_answers_live_resume_refuses_before_close() {
    assert_live_expiry_answer(true).await;
}

#[tokio::test]
async fn expiry_answers_live_send_refuses_before_close() {
    assert_live_expiry_answer(false).await;
}

#[tokio::test]
async fn expiry_answers_parent_refuses_before_projection() {
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = start_background(&rig, root).await;
    let (committed, project) = rig
        .kernel
        .sessions
        .before_expiry_projection_gate()
        .arm(child);
    expire_background(&rig, child);
    tokio::time::timeout(WAIT, committed)
        .await
        .unwrap()
        .unwrap();
    let store = &rig.inner().deps.store;
    let owner = store
        .read(move |conn| owner_snapshot(conn, child))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(owner.phase, OwnerPhase::WaitExpiring);
    assert!(!rig.inner().state.lock().runs[&child].settling);
    let reply = tokio::time::timeout(WAIT, expiry_follow_up(&rig, root, child))
        .await
        .unwrap();
    let writes = store
        .read(move |conn| {
            Ok(conn.query_row(
                "SELECT count(*) FROM broker_delivery_owner_operations
             WHERE followup_target = ?1 AND kind = 'held_followup'",
                [child.as_uuid()],
                |row| row.get::<_, u32>(0),
            )?)
        })
        .await
        .unwrap();
    project.send(()).unwrap();
    let error = reply.unwrap_err();
    assert_eq!(error.message, RETRY_ANSWER);
    assert_eq!(error.code, "runtime_error");
    assert!(error.retryable);
    assert_eq!(writes, 0);
    rig.kernel.shutdown().await;
}

fn expiry_write(rig: &Rig, child: SessionId, stale: bool) -> fleet_store::WriteCmd {
    use fleet_store::broker_delivery::{DispatchTransport, EndDisposition, EndOwner, Write};

    let mut proof = rig.inner().state.lock().runs[&child].owned_wait.unwrap();
    proof.key.revision += i64::from(stale);
    fleet_store::WriteCmd::BrokerDelivery(Box::new(Write::EndOwner(Box::new(EndOwner {
        operation: uuid::Uuid::now_v7(),
        session: child,
        owner: proof.key,
        turn: proof.turn,
        evidence: proof.evidence,
        disposition: EndDisposition::ExpireWait(Some(DispatchTransport::InProcess)),
    }))))
}

#[tokio::test]
async fn expiry_answers_person_continuation_refuses_before_projection() {
    use fleet_protocol::{
        RequestBody,
        request::{SendOptions, SendTurnIfBusy},
    };

    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = start_background(&rig, root).await;
    clear_background(&rig, child).await;
    let (committed, project) = rig
        .kernel
        .sessions
        .before_expiry_projection_gate()
        .arm(child);
    expire_background(&rig, child);
    tokio::time::timeout(WAIT, committed)
        .await
        .unwrap()
        .unwrap();
    assert!(
        rig.inner().state.lock().runs[&child]
            .wait_completion
            .is_some()
    );
    let mut ctx = RequestCtx::internal();
    ctx.caller = crate::ctx::Caller::Person;
    let reply = tokio::time::timeout(
        Duration::from_secs(3),
        rig.kernel.handle(
            &ctx,
            RequestBody::SendTurn {
                session: child,
                input: TurnInput::text("continue"),
                options: SendOptions::default(),
                if_busy: SendTurnIfBusy::Queue,
                source_label: None,
            },
        ),
    )
    .await;
    project.send(()).unwrap();
    assert_eq!(
        reply.expect("reply before projection").unwrap_err().message,
        RETRY_ANSWER
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn expiry_answers_parent_refuses_without_a_writer_reply() {
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = start_background(&rig, root).await;
    let store = &rig.inner().deps.store;
    store
        .write_nowait(expiry_write(&rig, child, false))
        .await
        .unwrap();
    wait_for("expiry with no reply channel", || async {
        let owner = store
            .read(move |conn| owner_snapshot(conn, child))
            .await
            .unwrap();
        owner.filter(|owner| owner.phase == OwnerPhase::WaitExpiring)
    })
    .await;
    assert!(!rig.inner().state.lock().runs[&child].settling);
    assert_eq!(
        expiry_follow_up(&rig, root, child)
            .await
            .unwrap_err()
            .message,
        EXPIRED_ANSWER
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn expiry_answers_refused_write_does_not_close_the_wait() {
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = start_background(&rig, root).await;
    let store = &rig.inner().deps.store;
    let error = store
        .write(expiry_write(&rig, child, true))
        .await
        .unwrap_err();
    assert!(matches!(error, fleet_store::StoreError::Refused(_)));
    let owner = store
        .read(move |conn| owner_snapshot(conn, child))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(owner.phase, OwnerPhase::Waiting);
    rig.resume(child).await;
    assert!(expiry_follow_up(&rig, root, child).await.is_ok());
    rig.kernel.shutdown().await;
}

async fn seed_stopped_wait(rig: &Rig, root: SessionId, expired: bool) -> SessionId {
    let child = start_background(rig, root).await;
    if expired {
        expire_background(rig, child);
        wait_for("timeout report", || async {
            rig.queued(root).first().copied()
        })
        .await;
        rig.kernel.sessions.stop(child).await.unwrap();
    } else {
        rig.kernel.sessions.stop(child).await.unwrap();
    }
    wait_for("the old Stopped row and its settlement", || async {
        (!rig.kernel.sessions.has_slot(child) && rig.delegation_settled(root, child).await)
            .then_some(())
    })
    .await;
    assert_eq!(rig.state(child).await, SessionState::Stopped);
    let stored = rig
        .inner()
        .deps
        .store
        .read(move |conn| fleet_store::delegations::get(conn, child))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored.reason.as_deref(),
        Some(if expired {
            "background_wait_timeout"
        } else {
            "stopped"
        })
    );
    child
}

#[tokio::test]
async fn expiry_answers_legacy_stopped_keeps_parent_refusal() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = seed_stopped_wait(&rig, root, true).await;
    assert_eq!(
        expiry_follow_up(&rig, root, child)
            .await
            .unwrap_err()
            .message,
        "that delegate was stopped and cannot take messages; start a new one with fleet_delegate"
    );
    rig.kernel.shutdown().await;
}

async fn assert_stopped_person_answer(resume: bool, expired: bool) {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = seed_stopped_wait(&rig, root, expired).await;
    let sessions = &rig.kernel.sessions;
    let mut ctx = RequestCtx::internal();
    ctx.caller = crate::ctx::Caller::Person;
    let result = if resume {
        sessions
            .resume(&ctx, child, StopScope::Session)
            .await
            .map(|_| ())
    } else {
        sessions
            .send_turn(&ctx, child, TurnInput::text("continue"))
            .await
            .map(|_| ())
    };
    result.unwrap();
    assert!(sessions.is_live(child));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn expiry_answers_legacy_stopped_person_can_resume() {
    assert_stopped_person_answer(true, true).await;
}

#[tokio::test]
async fn expiry_answers_legacy_stopped_person_can_send() {
    assert_stopped_person_answer(false, true).await;
}

#[tokio::test]
async fn expiry_answers_plain_stop_stays_reopenable() {
    assert_stopped_person_answer(true, false).await;
    assert_stopped_person_answer(false, false).await;
}

async fn seed_receipt_matched_stopped_wait(rig: &Rig, root: SessionId) -> SessionId {
    use fleet_store::WriteCmd::BrokerDelivery;
    use fleet_store::broker_delivery::{EndDisposition, Write};

    let child = start_background(rig, root).await;
    let inner = rig.inner();
    inner.state.lock().runs.get_mut(&child).unwrap().settling = true;
    let store = &inner.deps.store;
    store.write(expiry_write(rig, child, false)).await.unwrap();
    rig.kernel.sessions.stop(child).await.unwrap();
    if let BrokerDelivery(mut close) = expiry_write(rig, child, false)
        && let Write::EndOwner(end) = close.as_mut()
    {
        end.owner.revision += 1;
        end.disposition = EndDisposition::ConfirmExpiredWaitClose;
        store.write(BrokerDelivery(close)).await.unwrap();
    }
    inner.state.lock().runs.get_mut(&child).unwrap().settling = false;
    expire_background(rig, child);
    let sessions = &rig.kernel.sessions;
    wait_for("owned timeout settles and the child closes", || async {
        (!sessions.has_slot(child) && rig.delegation_settled(root, child).await).then_some(())
    })
    .await;
    assert_eq!(rig.state(child).await, SessionState::Stopped);
    child
}

#[tokio::test]
async fn expiry_answers_receipt_matched_stopped_refuses_parent_and_person() {
    use fleet_protocol::{
        RequestBody,
        request::{SendOptions, SendTurnIfBusy},
    };

    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = seed_receipt_matched_stopped_wait(&rig, root).await;
    let sessions = &rig.kernel.sessions;
    assert_eq!(
        expiry_follow_up(&rig, root, child)
            .await
            .unwrap_err()
            .message,
        EXPIRED_ANSWER
    );
    let mut ctx = RequestCtx::internal();
    ctx.caller = crate::ctx::Caller::Person;
    assert_eq!(
        sessions
            .resume(&ctx, child, StopScope::Session)
            .await
            .unwrap_err()
            .message,
        EXPIRED_ANSWER
    );
    let error = rig
        .kernel
        .handle(
            &ctx,
            RequestBody::SendTurn {
                session: child,
                input: TurnInput::text("continue"),
                options: SendOptions::default(),
                if_busy: SendTurnIfBusy::Queue,
                source_label: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.message, EXPIRED_ANSWER);
    assert_eq!(rig.state(child).await, SessionState::Stopped);
    assert!(!sessions.has_slot(child));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn expiry_answers_requires_exact_current_settlement_receipts() {
    use fleet_store::broker_delivery::wait_expired;

    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = seed_receipt_matched_stopped_wait(&rig, root).await;
    let mut db = rusqlite::Connection::open(Paths::new(&rig.home).db).unwrap();
    let args = [child.as_uuid()];
    assert!(wait_expired(&db, child).unwrap());
    {
        let tx = db.transaction().unwrap();
        tx.execute(
            "UPDATE delegations SET child_id = randomblob(16) WHERE child_id = ?1",
            args,
        )
        .unwrap();
        assert!(fleet_store::delegations::get(&tx, child).unwrap().is_none());
        assert!(wait_expired(&tx, child).unwrap());
    }
    for (label, sql) in [
        ("latest generation", "INSERT INTO broker_delivery_generations (parent_id, child_id, generation, state, data)
            SELECT parent_id, child_id, generation + 1, 'active', data FROM broker_delivery_generations WHERE child_id = ?1"),
        ("settled state", "UPDATE broker_delivery_generations SET state = 'quarantined', report = 0, accepted_by = NULL WHERE child_id = ?1"),
        ("timeout result", "UPDATE broker_delivery_generations SET data = json_remove(data, '$.reason') WHERE child_id = ?1"),
        ("settlement kind", "UPDATE broker_delivery_owner_operations SET kind = 'other' WHERE session_id = ?1 AND kind = 'end_owner' AND outcome = 'settled'"),
        ("settlement child", "UPDATE broker_delivery_owner_operations SET session_id = zeroblob(16) WHERE session_id = ?1 AND kind IN ('end_owner', 'confirm_expired_wait_close')"),
        ("current incarnation", "UPDATE broker_delivery_owner_operations SET session_incarnation = session_incarnation + 1 WHERE session_id = ?1 AND kind IN ('end_owner', 'confirm_expired_wait_close')"),
        ("close child", "UPDATE broker_delivery_owner_operations SET session_id = randomblob(16) WHERE session_id = ?1 AND kind = 'confirm_expired_wait_close'"),
        ("close incarnation", "UPDATE broker_delivery_owner_operations SET session_incarnation = session_incarnation + 1 WHERE session_id = ?1 AND kind = 'confirm_expired_wait_close'"),
        ("close reservation", "UPDATE broker_delivery_owner_operations SET reservation_id = randomblob(16) WHERE session_id = ?1 AND kind = 'confirm_expired_wait_close'"),
        ("close kind", "UPDATE broker_delivery_owner_operations SET kind = 'other' WHERE session_id = ?1 AND kind = 'confirm_expired_wait_close'"),
        ("receipt order", "UPDATE broker_delivery_owner_operations SET sequence = (SELECT max(sequence) + 1 FROM broker_delivery_owner_operations)
            WHERE session_id = ?1 AND kind = 'confirm_expired_wait_close'"),
    ] {
        let tx = db.transaction().unwrap();
        assert!(tx.execute(sql, args).unwrap() > 0, "{label}");
        assert!(!wait_expired(&tx, child).unwrap(), "{label}");
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn expiry_answers_saturated_reader_times_out_without_admission() {
    use fleet_store::{Store, StoreConfig};

    let tmp = tempfile::tempdir().unwrap();
    let store = Store::open(
        tmp.path().join("store.sqlite"),
        StoreConfig {
            read_pool_size: 1,
            ..StoreConfig::default()
        },
    )
    .unwrap();
    let (leased, ready) = tokio::sync::oneshot::channel();
    let (release, hold) = std::sync::mpsc::channel();
    let occupied = store.clone();
    let reader = tokio::spawn(async move {
        occupied
            .read(move |_| {
                leased.send(()).unwrap();
                hold.recv_timeout(WAIT).unwrap();
                Ok(())
            })
            .await
            .unwrap();
    });
    tokio::time::timeout(WAIT, ready).await.unwrap().unwrap();
    tokio::time::pause();
    let child = SessionId::new();
    {
        let request = crate::sessions::check_wait_expiry(&store, child);
        tokio::pin!(request);
        assert!(futures::poll!(request.as_mut()).is_pending());
        tokio::time::advance(Duration::from_millis(4_999)).await;
        assert!(futures::poll!(request.as_mut()).is_pending());
        tokio::time::advance(Duration::from_millis(2)).await;
        let std::task::Poll::Ready(Err(error)) = futures::poll!(request.as_mut()) else {
            panic!("the request must refuse after five seconds");
        };
        assert_eq!(error.code, fleet_protocol::error::ErrorCode::Unavailable);
        assert!(error.not_sent);
        let error = super::error::ToolError::from(error);
        assert!(error.retryable);
        assert_eq!(
            error.message,
            "could not check whether the wait expired. Retry the request."
        );
    }
    tokio::time::resume();
    release.send(()).unwrap();
    tokio::time::timeout(WAIT, async {
        reader.await.unwrap();
        crate::sessions::check_wait_expiry(&store, child)
            .await
            .unwrap();
        store.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn expiry_gate_person_send_returns_before_readers_release_and_undoes_wake() {
    expiry_gate_person_send_undoes_wake(None).await;
}

enum UndoTimer {
    Exact,
    OtherEpoch,
    OtherProof,
    #[cfg(feature = "test-support")]
    Reserved,
    #[cfg(feature = "test-support")]
    Restored,
    #[cfg(feature = "test-support")]
    RestoredWithNativeTurn,
    #[cfg(feature = "test-support")]
    Fenced {
        early: bool,
        due: bool,
    },
}

#[tokio::test]
async fn cutover_idle_undo_does_not_refresh_a_different_epoch() {
    expiry_gate_person_send_undoes_wake(Some(UndoTimer::OtherEpoch)).await;
}

#[tokio::test]
async fn cutover_idle_undo_does_not_refresh_a_different_proof() {
    expiry_gate_person_send_undoes_wake(Some(UndoTimer::OtherProof)).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn cutover_due_wait_survives_reserved_wake() {
    expiry_gate_person_send_undoes_wake(Some(UndoTimer::Reserved)).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn cutover_due_wait_survives_wake_publication() {
    expiry_gate_person_send_undoes_wake(Some(UndoTimer::Restored)).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn cutover_due_wait_survives_wake_and_native_turn() {
    expiry_gate_person_send_undoes_wake(Some(UndoTimer::RestoredWithNativeTurn)).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn cutover_due_wait_restores_wake_after_native_end() {
    for (early, due) in [(true, true), (false, true), (false, false)] {
        expiry_gate_person_send_undoes_wake(Some(UndoTimer::Fenced { early, due })).await;
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn cutover_parked_wake_restores_after_send_refusal() {
    refused_wake_allows_next_send(true, false, false).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn cutover_wake_returns_send_refusal_before_native_end() {
    refused_wake_allows_next_send(false, false, false).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn cutover_wake_restores_after_undo_replay() {
    refused_wake_allows_next_send(false, true, false).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn cutover_reopened_wait_settles_after_send_refusal() {
    refused_wake_allows_next_send(false, false, true).await;
}

#[cfg(feature = "test-support")]
async fn refused_wake_allows_next_send(parked: bool, replay: bool, reopened: bool) {
    use fleet_protocol::{
        RequestBody, ResponseBody, SessionStateKind,
        error::ErrorCode,
        request::{SendOptions, SendTurnIfBusy},
    };

    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = idle_after_native_background_turn(&rig, root).await;
    let sessions = &rig.kernel.sessions;
    if parked || reopened {
        sessions.park(child).await.unwrap();
        assert_eq!(rig.state(child).await, SessionState::Parked);
        assert!(!sessions.is_live(child));
    }
    if reopened {
        rig.resume(child).await;
        rig.actor_idle(child).await;
        for session in [root, child] {
            sessions
                .update_with_pin(session, None, None, None, Some(true), None)
                .await
                .unwrap();
        }
    }
    let inner = rig.inner();
    let mut ctx = RequestCtx::internal();
    ctx.caller = crate::ctx::Caller::Person;
    let send = |text: &str, options| {
        rig.kernel.handle(
            &ctx,
            RequestBody::SendTurn {
                session: child,
                input: TurnInput::text(text),
                options,
                if_busy: SendTurnIfBusy::Reject,
                source_label: None,
            },
        )
    };
    let (claimed, proceed) = inner.gates.person_wake_claimed.arm(child);
    let (blocked, restore) = inner.gates.wake_blocked.arm(child);
    let requested = if parked {
        SessionStateKind::Idle
    } else {
        SessionStateKind::Parked
    };
    let request = send(
        "first message",
        SendOptions {
            if_state: Some(vec![requested]),
            ..SendOptions::default()
        },
    );
    tokio::pin!(request);
    tokio::select! {
        result = &mut request => panic!("send finished before its wake claim: {result:?}"),
        reached = tokio::time::timeout(WAIT, claimed) => reached.unwrap().unwrap(),
    }
    if reopened {
        let state = inner.state.lock();
        let run = &state.runs[&child];
        assert_ne!(run.background_wait.as_ref().unwrap().proof, run.owned_wait);
    }
    let native = if replay {
        inner.gates.wake_undo_unknown.arm(child);
        let (undo, reply) = inner.gates.wake_undo_reply.arm(child);
        proceed.send(()).unwrap();
        tokio::select! {
            result = &mut request => panic!("send finished before its undo reply: {result:?}"),
            reached = tokio::time::timeout(WAIT, undo) => reached.unwrap().unwrap(),
        }
        let turn = native_start(&rig, child).await;
        reply.send(()).unwrap();
        Some(turn)
    } else {
        let native = if parked {
            None
        } else {
            Some(native_start(&rig, child).await)
        };
        if reopened {
            let (checked, _release) = inner.gates.background_checked.arm(child);
            tokio::time::pause();
            tokio::time::advance(super::settle::BACKGROUND_WAIT_LIMIT).await;
            tokio::time::resume();
            tokio::time::timeout(WAIT, checked).await.unwrap().unwrap();
            let state = inner.state.lock();
            let run = &state.runs[&child];
            let wait = run.background_wait.as_ref().unwrap();
            assert_eq!(wait.proof, run.owned_wait);
            assert!(matches!(wait.phase, super::state::ExpiryPhase::Deferred));
        }
        proceed.send(()).unwrap();
        native
    };

    let error = tokio::time::timeout(WAIT, request)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::StateMismatch, "{error:?}");
    assert!(error.not_sent);
    if parked {
        assert_eq!(error.actual_state, Some(SessionStateKind::Parked));
    }
    if let Some(turn) = native {
        tokio::time::timeout(WAIT, blocked).await.unwrap().unwrap();
        assert!(inner.state.lock().runs[&child].reservation.is_some());
        native_end(&rig, child, turn).await;
        restore.send(()).unwrap();
        wait_for("the wake slot is released", || async {
            inner
                .state
                .lock()
                .runs
                .get(&child)
                .is_none_or(|run| run.reservation.is_none())
                .then_some(())
        })
        .await;
    }
    if reopened {
        assert_due_timeout(&rig, root, child).await;
        rig.kernel.shutdown().await;
        return;
    }
    let reply = tokio::time::timeout(WAIT, send("next message", SendOptions::default()))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(reply, ResponseBody::TurnStarted { .. }));
    rig.kernel.shutdown().await;
}

async fn expiry_gate_person_send_undoes_wake(check_timer: Option<UndoTimer>) {
    use crate::sessions::SessionHooks;
    use fleet_protocol::{
        RequestBody,
        error::ErrorCode,
        request::{SendOptions, SendTurnIfBusy},
    };
    use fleet_store::broker_delivery::owner_snapshot;
    use tokio::sync::oneshot;

    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let sessions = &rig.kernel.sessions;
    let child = if check_timer.is_some() {
        sessions
            .update_with_pin(root, None, None, None, Some(true), None)
            .await
            .unwrap();
        let child = idle_after_native_background_turn(&rig, root).await;
        assert_eq!(sessions.run_idle_park().await, 0);
        child
    } else {
        start_background(&rig, root).await
    };
    let age = Duration::from_mins(20);
    let at_capacity = matches!(check_timer, Some(UndoTimer::Exact));
    #[cfg(feature = "test-support")]
    let at_capacity = at_capacity || matches!(check_timer, Some(UndoTimer::Restored));
    let ninth = if at_capacity {
        tokio::time::pause();
        tokio::time::advance(age).await;
        tokio::time::resume();
        for _ in 0..7 {
            idle_after_native_background_turn(&rig, root).await;
        }
        assert_eq!(sessions.run_idle_park().await, 0);
        assert_eq!(rig.inner().state.lock().idle_wait_grants.len(), 8);
        Some(idle_after_native_background_turn(&rig, root).await)
    } else {
        None
    };
    let inner = rig.inner();
    let store = &inner.deps.store;
    let predecessor = store
        .read(move |conn| owner_snapshot(conn, child))
        .await
        .unwrap()
        .unwrap();
    let (claimed, proceed) = inner.gates.person_wake_claimed.arm(child);
    let mut ctx = RequestCtx::internal();
    ctx.caller = crate::ctx::Caller::Person;
    let request = rig.kernel.handle(
        &ctx,
        RequestBody::SendTurn {
            session: child,
            input: TurnInput::text("continue while the readers are busy"),
            options: SendOptions::default(),
            if_busy: SendTurnIfBusy::Queue,
            source_label: None,
        },
    );
    let mut request = Box::pin(request);
    tokio::select! {
        claimed = tokio::time::timeout(WAIT, claimed) => claimed.unwrap().unwrap(),
        result = &mut request => panic!("send finished before its wake claim: {result:?}"),
    }
    let current = store
        .read(move |conn| owner_snapshot(conn, child))
        .await
        .unwrap()
        .unwrap();
    assert_ne!(current.key.reservation, predecessor.key.reservation);
    assert!(current.key.reservation.is_some());
    #[cfg(feature = "test-support")]
    let native_undo = if let Some(UndoTimer::Fenced { early, due }) = check_timer {
        let turn = native_start(&rig, child).await;
        let fenced = store
            .read(move |conn| owner_snapshot(conn, child))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fenced.key, current.key);
        assert_eq!(fenced.provider_fence, Some(turn.as_uuid()));
        let epoch = inner.state.lock().runs[&child].background_epoch;
        if due {
            let (checked, _release) = inner.gates.background_checked.arm(child);
            inner.background_expired(child, 1, epoch);
            tokio::time::timeout(WAIT, checked).await.unwrap().unwrap();
        }
        Some((turn, epoch, early, due, inner.gates.wake_blocked.arm(child)))
    } else {
        None
    };
    #[cfg(feature = "test-support")]
    let (epoch, combined, wake_gap, close_gate) = {
        let epoch = inner.state.lock().runs[&child].background_epoch;
        let reserved = matches!(check_timer, Some(UndoTimer::Reserved));
        let combined = matches!(check_timer, Some(UndoTimer::RestoredWithNativeTurn));
        if reserved {
            let (checked, _release) = inner.gates.background_checked.arm(child);
            inner.background_expired(child, 1, epoch);
            tokio::time::timeout(WAIT, checked).await.unwrap().unwrap();
            assert_eq!(rig.state(child).await, SessionState::Idle);
        }
        let wake_gap = (combined || matches!(check_timer, Some(UndoTimer::Restored)))
            .then(|| inner.gates.wake_restored.arm(child));
        let close_gate = reserved.then(|| inner.gates.background_expiring.arm(child));
        (epoch, combined, wake_gap, close_gate)
    };
    let other_marker = if matches!(
        check_timer,
        Some(UndoTimer::OtherEpoch | UndoTimer::OtherProof)
    ) {
        let mut state = inner.state.lock();
        let marker = state
            .runs
            .get_mut(&child)
            .unwrap()
            .background_wait
            .as_mut()
            .unwrap();
        match check_timer {
            Some(UndoTimer::OtherEpoch) => {
                marker.epoch += 1;
                Some(marker.proof)
            }
            Some(UndoTimer::OtherProof) => {
                marker.proof = None;
                Some(marker.proof)
            }
            _ => None,
        }
    } else {
        None
    };

    let mut readers = Vec::new();
    for _ in 0..fleet_store::StoreConfig::default().read_pool_size {
        let (leased, ready) = oneshot::channel();
        let (release, hold) = std::sync::mpsc::channel();
        let store = store.clone();
        let reader = tokio::spawn(async move {
            store
                .read(move |_| {
                    leased.send(()).unwrap();
                    let _ = hold.recv_timeout(WAIT);
                    Ok(())
                })
                .await
                .unwrap();
        });
        readers.push((release, reader));
        tokio::time::timeout(WAIT, ready).await.unwrap().unwrap();
    }

    tokio::time::pause();
    proceed.send(()).unwrap();
    assert!(futures::poll!(request.as_mut()).is_pending());
    tokio::time::advance(Duration::from_millis(4_999)).await;
    assert!(futures::poll!(request.as_mut()).is_pending());
    tokio::time::advance(Duration::from_millis(2)).await;
    let std::task::Poll::Ready(Err(error)) = futures::poll!(request.as_mut()) else {
        panic!("the send must return after the five-second proof check while readers stay held");
    };
    tokio::time::resume();
    assert_eq!(error.code, ErrorCode::Unavailable);
    assert!(error.not_sent);
    assert_eq!(
        error.message,
        "could not check whether the wait expired. Retry the request."
    );
    assert!(inner.state.lock().runs[&child].reservation.is_some());
    for (release, reader) in readers {
        release.send(()).unwrap();
        reader.await.unwrap();
    }
    #[cfg(feature = "test-support")]
    if let Some((turn, epoch, early, due, (blocked, retry))) = native_undo {
        tokio::time::timeout(WAIT, blocked).await.unwrap().unwrap();
        assert!(inner.state.lock().runs[&child].reservation.is_some());
        assert!(!rig.delegation_settled(root, child).await);
        if early {
            let (checked, _release) = inner.gates.background_checked.arm(child);
            native_end(&rig, child, turn).await;
            tokio::time::timeout(WAIT, checked).await.unwrap().unwrap();
            assert_ordinary_input_with_undo(&rig, retry).await;
        } else {
            let (waiting, _release) = inner.gates.wake_waiting.arm(child);
            retry.send(()).unwrap();
            tokio::time::timeout(WAIT, waiting).await.unwrap().unwrap();
            native_end(&rig, child, turn).await;
        }
        if !due {
            wait_for("the wake slot is released", || async {
                inner.state.lock().runs[&child]
                    .reservation
                    .is_none()
                    .then_some(())
            })
            .await;
            assert!(!rig.delegation_settled(root, child).await);
            inner.background_expired(child, 1, epoch);
        }
        assert_due_timeout(&rig, root, child).await;
        assert!(
            !rig.user_texts(child)
                .await
                .iter()
                .any(|text| text == "continue while the readers are busy")
        );
        let undos: u32 = store
            .read(move |conn| {
                Ok(conn.query_row(
                    "SELECT COUNT(*) FROM broker_delivery_owner_operations
                     WHERE session_id = ?1 AND kind = 'undo_wake'",
                    [child.as_uuid()],
                    |row| row.get(0),
                )?)
            })
            .await
            .unwrap();
        assert_eq!(undos, 1);
        rig.kernel.shutdown().await;
        return;
    }
    #[cfg(feature = "test-support")]
    let old_observation = if let Some((restored, publish)) = wake_gap {
        tokio::time::timeout(WAIT, restored).await.unwrap().unwrap();
        let (observed, classify) = inner.gates.background_observed.arm(child);
        inner.background_expired(child, 1, epoch);
        tokio::time::timeout(WAIT, observed).await.unwrap().unwrap();
        publish.send(()).unwrap();
        Some(classify)
    } else {
        None
    };
    wait_for("the wake slot is released", || async {
        inner
            .state
            .lock()
            .runs
            .get(&child)
            .is_none_or(|run| run.reservation.is_none())
            .then_some(())
    })
    .await;
    assert!(
        !rig.user_texts(child)
            .await
            .iter()
            .any(|text| text == "continue while the readers are busy")
    );
    #[cfg(feature = "test-support")]
    if let Some((closing, release)) = close_gate {
        if let Ok(Ok(())) = tokio::time::timeout(Duration::from_secs(2), closing).await {
            release.send(()).unwrap();
        }
        assert_due_timeout(&rig, root, child).await;
        rig.kernel.shutdown().await;
        return;
    }
    let restored = store
        .read(move |conn| owner_snapshot(conn, child))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored.key.reservation, predecessor.key.reservation);
    assert_eq!(restored.phase, predecessor.phase);
    assert_eq!(
        inner.state.lock().runs[&child].owned_wait.unwrap().key,
        restored.key
    );
    if let Some(proof) = other_marker {
        assert_eq!(
            inner.state.lock().runs[&child]
                .background_wait
                .as_ref()
                .unwrap()
                .proof,
            proof,
            "undo must not replace a marker that does not match the previous wait"
        );
    }
    if let Some(ninth) = ninth {
        let hooks = super::Hooks(Arc::downgrade(inner));
        assert_eq!(
            (
                hooks.protect_idle_wait(ninth, sessions.writer_life(ninth).unwrap()),
                hooks.protect_idle_wait(child, sessions.writer_life(child).unwrap()),
            ),
            (Some(false), Some(true)),
            "the ninth wait must not take the restored wait's grant"
        );
    }
    #[cfg(feature = "test-support")]
    if let Some(classify) = old_observation {
        if combined {
            let turn = native_start(&rig, child).await;
            let (checked, _release) = inner.gates.background_checked.arm(child);
            classify.send(()).unwrap();
            tokio::time::timeout(WAIT, checked).await.unwrap().unwrap();
            assert_eq!(rig.state(child).await, SessionState::Running { turn });
            assert!(!rig.delegation_settled(root, child).await);
            native_end(&rig, child, turn).await;
        } else {
            classify.send(()).unwrap();
        }
        assert_due_timeout(&rig, root, child).await;
        rig.kernel.shutdown().await;
        return;
    }
    if let Some(ninth) = ninth {
        let parked = sessions.run_idle_park().await;
        assert_eq!(rig.state(ninth).await, SessionState::Parked);
        let after_scan = rig.state(child).await;
        let remaining = super::settle::BACKGROUND_WAIT_LIMIT
            .checked_sub(age)
            .unwrap();
        tokio::time::pause();
        tokio::time::advance(remaining).await;
        tokio::time::resume();
        wait_for("the original timer settles or retires", || async {
            let state = rig.inner().state.lock();
            state
                .runs
                .get(&child)
                .is_none_or(|run| {
                    after_scan == SessionState::Parked && run.background_wait.is_none()
                })
                .then_some(())
        })
        .await;
        let result = record(&rig, root, child).await;
        assert_eq!(
            (
                parked,
                after_scan,
                rig.state(child).await,
                result.reason.as_deref(),
                result.results.len()
            ),
            (
                1,
                SessionState::Idle,
                SessionState::Idle,
                Some("background_wait_timeout"),
                1
            ),
            "the restored wait must keep the original timer and settle at its tick"
        );
        rig.inner().deliver_now(root).await.unwrap();
        wait_for("one timeout report", || async {
            (rig.mentions(root, child).await == 1).then_some(())
        })
        .await;
        assert!(rig.inner().deliver_now(root).await.is_none());
    }
    rig.kernel.shutdown().await;
}

#[cfg(feature = "test-support")]
async fn assert_ordinary_input_with_undo(rig: &Rig, retry: tokio::sync::oneshot::Sender<()>) {
    use fleet_store::WriteCmd;

    let ordinary = rig.root().await;
    let store = &rig.kernel.deps.store;
    store.write(WriteCmd::Batch(Vec::new())).await.unwrap();
    let db = rusqlite::Connection::open(&rig.kernel.deps.paths.db).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    store.try_write_nowait(WriteCmd::Batch(Vec::new())).unwrap();
    let budget = Duration::from_secs(5);
    let backlog = 32;
    let check = async {
        wait_for("the writer takes a command", || async {
            (store.stats().queue_depth == 0).then_some(())
        })
        .await;
        for _ in 0..backlog {
            store.try_write_nowait(WriteCmd::Batch(Vec::new())).unwrap();
        }
        retry.send(()).unwrap();
        wait_for("the wake undo enters the queue", || async {
            (store.stats().queue_depth > backlog).then_some(())
        })
        .await;
        let mut ctx = RequestCtx::internal();
        ctx.caller = crate::ctx::Caller::Person;
        ctx.meta.deadline_ms = Some(budget.as_millis().try_into().unwrap());
        let input =
            rig.kernel
                .sessions
                .send_turn(&ctx, ordinary, TurnInput::text("ordinary input"));
        tokio::pin!(input);
        let queued = wait_for("the input enters the queue", || async {
            (store.stats().queue_depth > backlog + 1).then_some(())
        });
        tokio::select! {
            () = queued => db.execute_batch("COMMIT").unwrap(),
            result = &mut input => panic!("input finished before the writer resumed: {result:?}"),
        }
        input.await.unwrap()
    };
    let turn = tokio::time::timeout(budget, check)
        .await
        .expect("ordinary input must finish before its deadline");
    rig.turn_ended(ordinary, turn).await;
}

async fn mark_expiry_gate_interruption(
    rig: &Rig,
    child: SessionId,
) -> Box<fleet_core::model::Interruption> {
    use fleet_core::model::{Interruption, InterruptionCause};

    let mut row = rig.kernel.sessions.get(child).await.unwrap();
    let interruption = Box::new(Interruption {
        at: Timestamp::now(),
        cause: InterruptionCause::Crash,
        mid_turn: true,
        cancelled_approvals: 0,
        continued: false,
        resume_error: None,
        limit: None,
    });
    row.interrupted = Some(interruption.clone());
    rig.inner()
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(row))
        .await
        .unwrap();
    interruption
}

#[tokio::test]
async fn expiry_gate_resume_interrupted_refusal_preserves_the_record() {
    use fleet_protocol::{RequestBody, ResponseBody};

    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = seed_receipt_matched_stopped_wait(&rig, root).await;
    let interruption = mark_expiry_gate_interruption(&rig, child).await;
    let mut ctx = RequestCtx::internal();
    ctx.caller = crate::ctx::Caller::Person;
    for continue_turns in [false, true] {
        let response = rig
            .kernel
            .handle(
                &ctx,
                RequestBody::ResumeInterrupted {
                    sessions: vec![child],
                    all: false,
                    continue_turns,
                    cause: None,
                },
            )
            .await
            .unwrap();
        let ResponseBody::InterruptedOutcome(outcome) = response else {
            panic!("expected an interruption recovery result: {response:?}");
        };
        assert_eq!(outcome.failed.len(), 1);
        assert_eq!(outcome.failed[0].session, child);
        assert_eq!(outcome.failed[0].reason, EXPIRED_ANSWER);
        assert_eq!(
            rig.kernel
                .sessions
                .get(child)
                .await
                .unwrap()
                .interrupted
                .as_ref(),
            Some(&interruption)
        );
    }
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn expiry_gate_resume_interrupted_broker_read_failure_preserves_the_record() {
    expiry_gate_restart_proof_read_failure(false).await;
}

#[tokio::test]
async fn expiry_gate_resume_interrupted_dispatch_read_failure_preserves_the_record() {
    expiry_gate_restart_proof_read_failure(true).await;
}

async fn expiry_gate_restart_proof_read_failure(dispatch: bool) {
    use fleet_protocol::{RequestBody, ResponseBody};

    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = seed_stopped_wait(&rig, root, false).await;
    let interruption = mark_expiry_gate_interruption(&rig, child).await;
    let mut ctx = RequestCtx::internal();
    ctx.caller = crate::ctx::Caller::Person;
    let inner = rig.inner();
    let gate = if dispatch {
        &inner.gates.resume_sending
    } else {
        &inner.gates.message
    };
    let (reached, proceed) = gate.arm(child);
    let request = rig.kernel.handle(
        &ctx,
        RequestBody::ResumeInterrupted {
            sessions: vec![child],
            all: false,
            continue_turns: true,
            cause: None,
        },
    );
    tokio::pin!(request);
    tokio::select! {
        reached = tokio::time::timeout(WAIT, reached) => reached.unwrap().unwrap(),
        result = &mut request => panic!("recovery finished before its proof check: {result:?}"),
    }
    crate::sessions::FAIL_WAIT_EXPIRY_READ.arm(child);
    proceed.send(()).unwrap();
    let response = tokio::time::timeout(WAIT, request).await.unwrap().unwrap();
    let ResponseBody::InterruptedOutcome(outcome) = response else {
        panic!("expected an interruption recovery result: {response:?}");
    };
    assert_eq!(outcome.failed.len(), 1);
    assert_eq!(outcome.failed[0].session, child);
    assert_eq!(
        outcome.failed[0].reason,
        "could not check whether the wait expired. Retry the request."
    );
    assert_eq!(
        rig.kernel.sessions.get(child).await.unwrap().interrupted,
        Some(interruption)
    );
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn expiry_answers_refusal_preserves_root_and_descendant_interruptions() {
    use fleet_core::model::{Interruption, InterruptionCause};

    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = seed_receipt_matched_stopped_wait(&rig, root).await;
    let sessions = &rig.kernel.sessions;
    let mut row = sessions.get(child).await.unwrap();
    let interruption = Box::new(Interruption {
        at: Timestamp::now(),
        cause: InterruptionCause::Crash,
        mid_turn: false,
        cancelled_approvals: 0,
        continued: false,
        resume_error: None,
        limit: None,
    });
    row.interrupted = Some(interruption.clone());
    rig.inner()
        .deps
        .store
        .write(fleet_store::WriteCmd::UpsertSession(row))
        .await
        .unwrap();
    let mut ctx = RequestCtx::internal();
    ctx.caller = crate::ctx::Caller::Person;
    assert_eq!(
        sessions
            .resume(&ctx, child, StopScope::Session)
            .await
            .unwrap_err()
            .message,
        EXPIRED_ANSWER
    );
    assert_eq!(
        sessions.get(child).await.unwrap().interrupted,
        Some(interruption.clone())
    );
    let outcome = sessions.resume(&ctx, root, StopScope::Tree).await.unwrap();
    assert_eq!(outcome.refused.len(), 1);
    assert_eq!(outcome.refused[0].session, child);
    assert_eq!(outcome.refused[0].reason, EXPIRED_ANSWER);
    assert_eq!(
        sessions.get(child).await.unwrap().interrupted,
        Some(interruption)
    );
    rig.kernel.shutdown().await;
}

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cutover_due_wait_resumes_after_native_end() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = idle_after_native_background_turn(&rig, root).await;
    let turn = native_start(&rig, child).await;
    let inner = rig.inner();
    let epoch = inner.state.lock().runs[&child].background_epoch;
    let (checked, _release) = inner.gates.background_checked.arm(child);
    inner.background_expired(child, 1, epoch);
    tokio::time::timeout(WAIT, checked).await.unwrap().unwrap();
    assert_eq!(rig.state(child).await, SessionState::Running { turn });
    assert!(!rig.delegation_settled(root, child).await);
    native_end(&rig, child, turn).await;
    assert_due_timeout(&rig, root, child).await;
    rig.kernel.shutdown().await;
}

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cutover_due_wait_resumes_after_late_native_end() {
    due_wait_with_native_start(false).await;
}

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cutover_due_wait_resumes_after_early_native_end() {
    due_wait_with_native_start(true).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn cutover_armed_wait_expires_after_reopen() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = idle_after_native_background_turn(&rig, root).await;
    let sessions = &rig.kernel.sessions;
    let life = sessions.writer_life(child).unwrap();
    sessions.park(child).await.unwrap();
    rig.resume(child).await;
    rig.actor_idle(child).await;
    assert_ne!(sessions.writer_life(child).unwrap(), life);
    for session in [root, child] {
        sessions
            .update_with_pin(session, None, None, None, Some(true), None)
            .await
            .unwrap();
    }
    tokio::time::pause();
    tokio::time::advance(super::settle::BACKGROUND_WAIT_LIMIT).await;
    tokio::time::resume();
    assert_due_timeout(&rig, root, child).await;
    rig.kernel.shutdown().await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn native_end_before_install() {
    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let prompt = "!wait\n!background shell build";
    let child = rig.delegate(root, "fake:chunks=1,steer=1", prompt).await;
    let sessions = &rig.kernel.sessions;
    let (at_end, release_end) = rig.inner().gates.turn.arm(child);
    let input = TurnInput::text("finish the turn");
    sessions.steer(child, input).await.unwrap();
    tokio::time::timeout(WAIT, at_end).await.unwrap().unwrap();
    let turn = native_start(&rig, child).await;
    native_end(&rig, child, turn).await;
    rig.actor_idle(child).await;
    clear_background(&rig, child).await;
    let refusal = sessions.park(child).await.unwrap_err();
    assert_eq!(refusal.code, fleet_protocol::ErrorCode::Conflict);
    release_end.send(()).unwrap();
    background_idle(&rig, root, child).await;
    expire_background(&rig, child);
    assert_due_timeout(&rig, root, child).await;
    assert!(sessions.is_live(child));
    rig.kernel.shutdown().await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn native_end_after_reopen() {
    use fleet_core::background::{BackgroundKind, BackgroundTask};

    let rig = Rig::new().await;
    enable_cutover(&rig).await;
    let root = rig.root().await;
    let child = idle_after_native_background_turn(&rig, root).await;
    let sessions = &rig.kernel.sessions;
    let life = sessions.writer_life(child).unwrap();
    sessions.park(child).await.unwrap();
    rig.resume(child).await;
    rig.actor_idle(child).await;
    assert_ne!(sessions.writer_life(child).unwrap(), life);
    let turn = native_start(&rig, child).await;
    let task = BackgroundTask::new("test", BackgroundKind::Shell, "test");
    rig.probe
        .sink(child)
        .send(HarnessEvent::BackgroundWork {
            tasks: vec![task],
            truncated: false,
        })
        .await
        .unwrap();
    native_end(&rig, child, turn).await;
    rig.actor_idle(child).await;
    clear_background(&rig, child).await;
    let refusal = sessions.park(child).await.unwrap_err();
    assert_eq!(refusal.code, fleet_protocol::ErrorCode::Conflict);
    expire_background(&rig, child);
    assert_due_timeout(&rig, root, child).await;
    assert!(sessions.is_live(child));
    rig.kernel.shutdown().await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn parent_wins_during_check() {
    use super::state::ExpiryPhase::{Checking, CheckingAgain};

    for phase in [Checking, CheckingAgain] {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let child = start_background(&rig, root).await;
        let inner = rig.inner();
        let (expiring, decide) = inner.gates.background_expiring.arm(child);
        expire_background(&rig, child);
        tokio::time::timeout(WAIT, expiring).await.unwrap().unwrap();
        clear_background(&rig, child).await;
        if phase == CheckingAgain {
            let turn = native_start(&rig, child).await;
            native_end(&rig, child, turn).await;
            rig.actor_idle(child).await;
        }
        {
            let state = inner.state.lock();
            let wait = state.runs[&child].background_wait.as_ref().unwrap();
            assert!(wait.phase == phase);
        }
        let reply = expiry_follow_up(&rig, root, child).await.unwrap();
        assert_eq!(reply["generation"], 1);
        assert_eq!(reply["delivery"], "started");
        wait_for("follow-up settlement", || async {
            rig.delegation_settled(root, child).await.then_some(())
        })
        .await;
        let (checked, _release) = inner.gates.background_checked.arm(child);
        decide.send(()).unwrap();
        tokio::time::timeout(WAIT, checked).await.unwrap().unwrap();
        let result = record(&rig, root, child).await;
        assert_eq!(result.results.len(), 1);
        assert_eq!(result.results[0].generation, 1);
        assert_eq!(result.results[0].status, DelegationStatus::Completed);
        assert_eq!(result.results[0].excerpt, "echo: continue");
        rig.kernel.shutdown().await;
    }
}

#[cfg(feature = "test-support")]
async fn assert_due_timeout(rig: &Rig, root: SessionId, child: SessionId) {
    let result = tokio::time::timeout(Duration::from_secs(5), async {
        wait_for("the confirmed timeout", || async {
            rig.delegation_settled(root, child).await.then_some(())
        })
        .await;
        record(rig, root, child).await
    })
    .await
    .expect("the due wait must settle after the blocker ends");
    assert_eq!(result.reason.as_deref(), Some("background_wait_timeout"));
    assert_eq!(result.results.len(), 1);
    assert_eq!(rig.state(child).await, SessionState::Idle);
    let confirmed: u32 = rig
        .inner()
        .deps
        .store
        .read(move |conn| {
            Ok(conn.query_row(
                "SELECT COUNT(*) FROM broker_delivery_owner_operations
                 WHERE session_id = ?1 AND kind = 'confirm_expired_wait_close'",
                [child.as_uuid()],
                |row| row.get(0),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(confirmed, 0);
    rig.inner().deliver_now(root).await.unwrap();
    wait_for("one timeout report", || async {
        (rig.mentions(root, child).await == 1).then_some(())
    })
    .await;
    assert!(rig.inner().deliver_now(root).await.is_none());
}

#[cfg(feature = "test-support")]
async fn due_wait_with_native_start(early_end: bool) {
    use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let child = start_background(&rig, root).await;
        let inner = rig.inner();
        let epoch = inner.state.lock().runs[&child]
            .background_wait
            .as_ref()
            .unwrap()
            .epoch;
        let (expiring, decide) = inner.gates.background_expiring.arm(child);
        inner.background_expired(child, 1, epoch);
        expiring.await.unwrap();
        let turn = native_start(&rig, child).await;
        let store = &inner.deps.store;
        let before = store
            .read(move |conn| owner_snapshot(conn, child))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(before.provider_fence, Some(turn.as_uuid()));
        assert_eq!(before.phase, OwnerPhase::Waiting);
        let (refused, classify) = inner.gates.background_refused.arm(child);
        let (checked, _release) = inner.gates.background_checked.arm(child);
        decide.send(()).unwrap();
        tokio::time::timeout(WAIT, refused).await.unwrap().unwrap();
        let after = store
            .read(move |conn| owner_snapshot(conn, child))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after, before);
        assert_eq!(rig.state(child).await, SessionState::Running { turn });
        assert!(!rig.delegation_settled(root, child).await);
        if early_end {
            native_end(&rig, child, turn).await;
            rig.actor_idle(child).await;
            classify.send(()).unwrap();
        } else {
            classify.send(()).unwrap();
            tokio::time::timeout(WAIT, checked).await.unwrap().unwrap();
            native_end(&rig, child, turn).await;
        }
        assert_due_timeout(&rig, root, child).await;
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cutover_background_expiry_probe_cannot_hide_a_continuations_end() {
    use fleet_protocol::{
        RequestBody, ResponseBody,
        request::{SendOptions, SendTurnIfBusy},
    };

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let child = start_background(&rig, root).await;
        let inner = rig.inner();
        let epoch = inner.state.lock().runs[&child]
            .background_wait
            .as_ref()
            .unwrap()
            .epoch;
        let (expiring, decide) = inner.gates.background_expiring.arm(child);
        inner.background_expired(child, 1, epoch);
        expiring.await.unwrap();
        clear_background(&rig, child).await;
        let reply = rig
            .kernel
            .handle(
                &RequestCtx::internal(),
                RequestBody::SendTurn {
                    session: child,
                    input: TurnInput::text("continue instead of expiring"),
                    options: SendOptions::default(),
                    if_busy: SendTurnIfBusy::Queue,
                    source_label: None,
                },
            )
            .await
            .unwrap();
        let ResponseBody::TurnStarted { turn } = reply else {
            panic!("the contender sends with a free slot");
        };
        rig.turn_ended(child, turn).await;
        wait_for(
            "the continuation settles before the old expiry reaches the actor",
            || async { rig.delegation_settled(root, child).await.then_some(()) },
        )
        .await;
        let page = rig
            .kernel
            .broker
            .list(root, PageRequest::default())
            .await
            .unwrap();
        let record = page
            .items
            .iter()
            .find(|record| record.child == child)
            .unwrap();
        assert_eq!(record.status, DelegationStatus::Completed);
        assert_eq!(record.results.len(), 1);
        let sent = rig.user_texts(child).await;
        assert_eq!(
            sent.iter()
                .filter(|text| *text == "continue instead of expiring")
                .count(),
            1
        );
        decide.send(()).unwrap();
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cutover_background_expiry_restart_requires_proof_for_the_recorded_actor() {
    use fleet_store::broker_delivery::{
        GenerationId, GenerationState, OwnerPhase, generation, owner_snapshot,
    };

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let child = start_background(&rig, root).await;
        let inner = rig.inner();
        let (id, epoch) = {
            let state = inner.state.lock();
            let run = &state.runs[&child];
            (
                GenerationId::from(&run.rec),
                run.background_wait.as_ref().unwrap().epoch,
            )
        };
        let (committed, close) = rig
            .kernel
            .sessions
            .background_expiry_commit_gate()
            .arm(child);
        inner.background_expired(child, id.generation, epoch);
        committed.await.unwrap();
        for transport_missing in [false, true] {
            let crash = TempDir::new().unwrap();
            let paths = Paths::new(crash.path());
            {
                let db = rusqlite::Connection::open_with_flags(
                    Paths::new(&rig.home).db,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )
                .unwrap();
                db.execute("VACUUM INTO ?1", [paths.db.to_str().unwrap()])
                    .unwrap();
                if transport_missing {
                    let copy = rusqlite::Connection::open(&paths.db).unwrap();
                    assert_eq!(
                        copy.execute(
                            "UPDATE broker_delivery_owner_operations
                         SET outcome = json_remove(outcome, '$.released_only', '$.transport')
                         WHERE session_id = ?1 AND kind = 'expire_wait'",
                            [child.as_uuid()],
                        )
                        .unwrap(),
                        1
                    );
                }
            }
            let instance = crate::server::InstanceLock::acquire(&paths).await.unwrap();
            let kernel = Kernel::open_after_sweep(
                paths,
                DaemonConfig {
                    vault_keys: crate::secrets::sealed::VaultKeys::Ephemeral,
                    limits: rig.limits.into(),
                    ..DaemonConfig::default()
                },
                DriverRegistry::new().with(Arc::new(ControlledFake::default())),
                Supervisor::new(),
                crate::endpoints::RoutingConfig::default(),
                &fleet_proc::SweepReport::default(),
                &instance,
            )
            .await
            .unwrap();
            let (owner, result) = kernel
                .deps
                .store
                .read(move |conn| {
                    Ok((
                        owner_snapshot(conn, child)?.unwrap(),
                        generation(conn, id)?.unwrap(),
                    ))
                })
                .await
                .unwrap();
            if transport_missing {
                assert_eq!(owner.phase, OwnerPhase::WaitExpiring);
                assert_eq!(result.state, GenerationState::Active);
                assert!(!result.report);
            } else {
                assert_eq!(owner.phase, OwnerPhase::Idle);
                assert_eq!(result.state, GenerationState::Settled);
                assert_eq!(
                    result.record.reason.as_deref(),
                    Some("background_wait_timeout")
                );
                assert!(
                    !kernel
                        .deps
                        .store
                        .read(move |conn| fleet_store::broker_delivery::wait_expired(conn, child))
                        .await
                        .unwrap()
                );
                assert_eq!(result.record.results.len(), 1);
                assert!(result.report);
            }
            kernel.shutdown().await;
        }
        close.send(()).unwrap();
        wait_for("original expires after the restart snapshots", || async {
            rig.delegation_settled(root, child).await.then_some(())
        })
        .await;
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cutover_background_expiry_cannot_settle_from_an_unconfirmed_close() {
    use fleet_store::broker_delivery::{
        GenerationId, GenerationState, OwnerPhase, generation, owner_snapshot,
    };

    tokio::time::timeout(WAIT, async {
        let rig = Rig::new().await;
        enable_cutover(&rig).await;
        let root = rig.root().await;
        let launched = rig.tool(root, "fleet_delegate", json!({
            "agent": "fake:chunks=1,close_without_exit=1", "prompt": "!background shell build"
        })).await;
        let child: SessionId = launched["delegate"].as_str().unwrap().parse().unwrap();
        background_idle(&rig, root, child).await;
        let inner = rig.inner();
        let (id, epoch) = {
            let state = inner.state.lock();
            let run = &state.runs[&child];
            (
                GenerationId::from(&run.rec),
                run.background_wait.as_ref().unwrap().epoch,
            )
        };
        let (closing, release_close) = rig.probe.close_without_exit.arm(child);
        assert_eq!(epoch, inner.state.lock().runs[&child].background_epoch);
        inner
            .deps
            .store
            .write(expiry_write(&rig, child, false))
            .await
            .unwrap();
        inner.state.lock().runs.get_mut(&child).unwrap().settling = true;
        let sessions = Arc::clone(&rig.kernel.sessions);
        let stop = tokio::spawn(async move { sessions.stop(child).await });
        closing.await.unwrap();
        let store = &inner.deps.store;
        let decided = store
            .read(move |conn| owner_snapshot(conn, child))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(decided.phase, OwnerPhase::WaitExpiring);
        rig.probe
            .sink(child)
            .send(HarnessEvent::UnconfirmedExit { error: None })
            .await
            .unwrap();
        release_close.send(()).unwrap();
        let _ = stop.await.unwrap();
        wait_for(
            "the unconfirmed actor left without proving cessation",
            || async { (!rig.kernel.sessions.has_slot(child)).then_some(()) },
        )
        .await;
        assert_ne!(
            rig.state(child).await,
            SessionState::Failed {
                reason: "background_wait_timeout".into()
            }
        );
        let (owner, generation) = store
            .read(move |conn| {
                Ok((
                    owner_snapshot(conn, child)?.unwrap(),
                    generation(conn, id)?.unwrap(),
                ))
            })
            .await
            .unwrap();
        assert_eq!(owner, decided);
        assert_eq!(generation.state, GenerationState::Active);
        assert!(!generation.report);
        rig.kernel.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_timeout_keeps_session_with_or_without_tasks() {
    for clear in [false, true] {
        let rig = Rig::new().await;
        *rig.inner().background_wait_limit.lock() = Duration::from_secs(1);
        let root = rig.root().await;
        let child = start_background(&rig, root).await;
        if clear {
            clear_background(&rig, child).await;
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            wait_for("background timeout settlement", || async {
                rig.delegation_settled(root, child).await.then_some(())
            })
            .await;
        })
        .await
        .expect("background wait must expire even if no follow-up ever starts");
        assert_eq!(rig.state(child).await, SessionState::Idle);
        let page = rig
            .kernel
            .broker
            .list(root, PageRequest::default())
            .await
            .unwrap();
        let rec = page.items.iter().find(|d| d.child == child).unwrap();
        assert_eq!(rec.status, DelegationStatus::Failed, "clear={clear}");
        assert_eq!(rec.reason.as_deref(), Some("background_wait_timeout"));
        assert_eq!(rec.results.len(), 1);
        assert_eq!(rig.kernel.broker.tree_stats(root).active, 0);
        rig.inner().deliver_now(root).await.unwrap();
        wait_for("timeout report", || async {
            rig.user_texts(root)
                .await
                .iter()
                .any(|t| t.contains("background_wait_timeout"))
                .then_some(())
        })
        .await;
        assert!(rig.inner().deliver_now(root).await.is_none());
        rig.kernel.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_stale_expiry_cannot_stop_followup_or_later_generation() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = start_background(&rig, root).await;
    let epoch = rig.inner().state.lock().runs[&child]
        .background_wait
        .as_ref()
        .unwrap()
        .epoch;
    let earlier_turn = native_start(&rig, child).await;
    native_end(&rig, child, earlier_turn).await;
    wait_for("a new background wait epoch", || async {
        rig.inner().state.lock().runs[&child]
            .background_wait
            .as_ref()
            .is_some_and(|w| w.epoch > epoch)
            .then_some(())
    })
    .await;
    rig.inner().background_expired(child, 1, epoch);
    assert!(!rig.delegation_settled(root, child).await);
    clear_background(&rig, child).await;
    let turn = native_start(&rig, child).await;
    wait_for("timer cancelled at native start", || async {
        rig.inner().state.lock().runs[&child]
            .background_wait
            .is_none()
            .then_some(())
    })
    .await;
    rig.inner().background_expired(child, 1, epoch);
    assert_eq!(rig.state(child).await, SessionState::Running { turn });
    native_end(&rig, child, turn).await;
    wait_for("first generation settled", || async {
        rig.delegation_settled(root, child).await.then_some(())
    })
    .await;
    let out = rig
        .tool(
            root,
            "fleet_delegate_message",
            json!({"delegate":child,"message":"!background shell next build"}),
        )
        .await;
    assert_eq!(out["generation"], 2);
    background_idle(&rig, root, child).await;
    let later_epoch = rig.inner().state.lock().runs[&child]
        .background_wait
        .as_ref()
        .unwrap()
        .epoch;
    // Same epoch is possible when a new Run was allocated: generation must match too.
    rig.inner().background_expired(child, 1, later_epoch);
    rig.inner().background_expired(child, 2, later_epoch + 1);
    assert!(!rig.delegation_settled(root, child).await);
    rig.kernel.sessions.stop(child).await.unwrap();
    wait_for("second generation stopped", || async {
        rig.delegation_settled(root, child).await.then_some(())
    })
    .await;
    rig.inner().background_expired(child, 2, later_epoch);
    let page = rig
        .kernel
        .broker
        .list(root, PageRequest::default())
        .await
        .unwrap();
    let rec = page.items.iter().find(|d| d.child == child).unwrap();
    assert_eq!(rec.results.len(), 2);
    assert_eq!(rec.status, DelegationStatus::Stopped);
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_followup_interrupt_settles_once() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = start_background(&rig, root).await;
    let turn = rig.send(child, "!background clear\n!wait").await;
    wait_for("running follow-up", || async {
        (rig.state(child).await == SessionState::Running { turn }).then_some(())
    })
    .await;
    rig.kernel.sessions.interrupt(child).await.unwrap();
    wait_for("follow-up interrupted", || async {
        rig.delegation_settled(root, child).await.then_some(())
    })
    .await;
    rig.inner().deliver_now(root).await.unwrap();
    let page = rig
        .kernel
        .broker
        .list(root, PageRequest::default())
        .await
        .unwrap();
    let rec = page.items.iter().find(|d| d.child == child).unwrap();
    assert_eq!(rec.status, DelegationStatus::Stopped);
    assert_eq!(rec.reason.as_deref(), Some("interrupted"));
    assert_eq!(rec.generation, 1);
    assert_eq!(rec.results.len(), 1);
    assert_eq!(rig.kernel.broker.tree_stats(root).active, 0);
    assert!(rig.inner().deliver_now(root).await.is_none());
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_snapshot_survives_clear_and_followup_before_broker_handles_end() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = rig
        .delegate(
            root,
            "fake:chunks=1,steer=1",
            "!wait\n!background shell build",
        )
        .await;
    let (at_first, release_first) = rig.inner().gates.turn.arm(child);
    rig.kernel
        .sessions
        .steer(child, TurnInput::text("finish initial turn"))
        .await
        .unwrap();
    tokio::time::timeout(WAIT, at_first).await.unwrap().unwrap();
    clear_background(&rig, child).await;
    let turn = native_start(&rig, child).await;
    native_end(&rig, child, turn).await;
    let (at_followup, release_followup) = rig.inner().gates.turn.arm(child);
    release_first.send(()).unwrap();
    tokio::time::timeout(WAIT, at_followup)
        .await
        .unwrap()
        .unwrap();
    assert!(
        rig.inner().deliver_now(root).await.is_none(),
        "initial turn's background snapshot must survive a later clear"
    );
    assert!(!rig.delegation_settled(root, child).await);
    assert!(
        rig.inner().state.lock().runs[&child]
            .background_wait
            .is_none(),
        "queued TurnStarted must cancel the initial wait"
    );
    release_followup.send(()).unwrap();
    wait_for("delayed follow-up settled", || async {
        rig.delegation_settled(root, child).await.then_some(())
    })
    .await;
    let page = rig
        .kernel
        .broker
        .list(root, PageRequest::default())
        .await
        .unwrap();
    let rec = page.items.iter().find(|d| d.child == child).unwrap();
    assert_eq!(rec.generation, 1);
    assert_eq!(rec.results.len(), 1);
    assert_eq!(rec.status, DelegationStatus::Completed);
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_parent_stop_is_silent_and_cancels_timeout() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = start_background(&rig, root).await;
    let epoch = rig.inner().state.lock().runs[&child]
        .background_wait
        .as_ref()
        .unwrap()
        .epoch;
    rig.tool(root, "fleet_delegate_stop", json!({"delegate":child}))
        .await;
    wait_for("background stopped by parent", || async {
        rig.delegation_settled(root, child).await.then_some(())
    })
    .await;
    rig.inner().background_expired(child, 1, epoch);
    assert!(rig.inner().deliver_now(root).await.is_none());
    let page = rig
        .kernel
        .broker
        .list(root, PageRequest::default())
        .await
        .unwrap();
    let rec = page.items.iter().find(|d| d.child == child).unwrap();
    assert_eq!(rec.reason.as_deref(), Some("stopped_by_parent"));
    assert_eq!(rec.status, DelegationStatus::Stopped);
    assert_eq!(rec.results.len(), 1);
    assert_eq!(rig.kernel.broker.tree_stats(root).active, 0);
    rig.kernel.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_clear_cannot_park_delegate_before_broker_handles_turn_end() {
    let rig = Rig::new().await;
    let root = rig.root().await;
    let child = rig
        .delegate(
            root,
            "fake:chunks=1,steer=1",
            "!wait\n!background shell build",
        )
        .await;
    let (at_end, release_end) = rig.inner().gates.turn.arm(child);
    rig.kernel
        .sessions
        .steer(child, TurnInput::text("finish initial turn"))
        .await
        .unwrap();
    tokio::time::timeout(WAIT, at_end).await.unwrap().unwrap();
    // The actor must protect the follow-up before the broker even knows
    // this turn ended. The displayed task set must still become empty.
    clear_background(&rig, child).await;
    let parked = rig.kernel.sessions.park(child).await;
    assert!(
        parked.is_err(),
        "parking must be refused while a native background follow-up is pending, even before the broker handles TurnEnd: {parked:?}"
    );
    assert_eq!(
        parked.unwrap_err().code,
        fleet_protocol::error::ErrorCode::Conflict
    );
    assert_eq!(rig.state(child).await, SessionState::Idle);
    assert_eq!(
        rig.kernel.sessions.get(child).await.unwrap().background,
        Vec::<fleet_core::background::BackgroundTask>::new()
    );
    release_end.send(()).unwrap();
    background_idle(&rig, root, child).await;
    assert!(
        rig.kernel.sessions.park(child).await.is_err(),
        "the guard also survives broker settlement processing"
    );
    let turn = native_start(&rig, child).await;
    native_end(&rig, child, turn).await;
    wait_for("follow-up settled", || async {
        rig.delegation_settled(root, child).await.then_some(())
    })
    .await;
    let rec = record(&rig, root, child).await;
    assert_eq!(rec.status, DelegationStatus::Completed);
    assert_eq!(rec.generation, 1);
    assert_eq!(rec.results.len(), 1);
    rig.kernel
        .sessions
        .park(child)
        .await
        .expect("the follow-up releases the parking guard");
    rig.kernel.shutdown().await;
}
