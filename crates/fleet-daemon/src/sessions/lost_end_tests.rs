//! What is left of an ACP session whose end the daemon did not read in time.
//! The reader is held by the event gate and the store by a second connection,
//! both by hand: no case depends on the speed of the machine.

use crate::test_tempdir as tempfile;

use std::num::NonZeroU32;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_core::SessionId;
use fleet_core::event::TurnInput;
use fleet_core::model::{HarnessKind, HarnessRef, PermissionMode, SessionState};
use fleet_harness_acp::{AcpAgentConfig, AcpDriver, AcpDriverConfig, KnownAgentCaps};
use fleet_proc::Supervisor;
use fleet_protocol::request::CreateSession;
use fleet_store::acp_lifecycle::{OperationState, list_operations};
use tempfile::TempDir;

use crate::ctx::RequestCtx;
use crate::{DaemonConfig, DriverRegistry, Kernel, Paths};

const WAIT: Duration = Duration::from_secs(30);

/// `flood` waits for `go`, then sends as many tool calls as the file says.
const AGENT: &str = r#"
    while IFS= read -r line; do
        id=$(printf "%s\n" "$line" | /usr/bin/sed -En "s/.*\"id\":[ ]*([0-9]+|\"[^\"]+\").*/\1/p")
        reply() { printf "{\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":%s}\n" "$id" "$1"; }
        case "$line" in
            *\"initialize\"*) reply "{\"protocolVersion\":1,\"agentCapabilities\":{\"sessionCapabilities\":{\"resume\":{},\"close\":{}}}}" ;;
            *\"session/new\"*) reply "{\"sessionId\":\"late\"}" ;;
            *\"session/resume\"*|*\"session/close\"*) reply "{}" ;;
            *\"session/prompt\"*flood*)
                while [ ! -f "$1/go" ]; do /bin/sleep 0.01; done
                /usr/bin/awk -v n="$(cat "$1/go")" "BEGIN { for (i = 0; i < n; i++) printf \"{\\\"jsonrpc\\\":\\\"2.0\\\",\\\"method\\\":\\\"session/update\\\",\\\"params\\\":{\\\"sessionId\\\":\\\"late\\\",\\\"update\\\":{\\\"sessionUpdate\\\":\\\"tool_call\\\",\\\"toolCallId\\\":\\\"f%d\\\",\\\"title\\\":\\\"flood\\\",\\\"kind\\\":\\\"other\\\",\\\"status\\\":\\\"completed\\\"}}}\\n\", i }"
                [ ! -f "$1/crash" ] || exit 1 ;;
            *\"session/prompt\"*) : > "$1/answered"; reply "{\"stopReason\":\"end_turn\"}" ;;
        esac
    done
"#;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Lost {
    /// The reader stalls; the store takes the detach record.
    Stall,
    /// The reader stalls; the store gives no answer until the adapter gave up.
    StallAndStoreHeld,
    /// The agent process ends while the line is full.
    AgentExit,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[allow(dead_code)]
enum Then {
    /// Only the reader comes back.
    Reads,
    Stop,
    Restart,
    Crash,
}

async fn open(dir: &TempDir, stall: Duration) -> (Arc<Kernel>, Supervisor) {
    let supervisor = Supervisor::new();
    let mut known = KnownAgentCaps::default();
    known.resume = true;
    let agent = AcpAgentConfig::new("late", "/bin/sh")
        .args(["-c", AGENT, "late", dir.path().to_str().unwrap()])
        .permission_modes(vec![PermissionMode::Ask])
        .max_sessions_per_process(1)
        .known(known);
    let mut config = AcpDriverConfig::new().agent(agent).stall_timeout(stall);
    config.supervisor = Some(supervisor.clone());
    let kernel = crate::test_support::open(
        Paths::new(dir.path().join("home")),
        DaemonConfig::default(),
        DriverRegistry::new().with(Arc::new(AcpDriver::new(config))),
        supervisor.clone(),
    )
    .await
    .expect("kernel");
    (kernel, supervisor)
}

async fn wait_for(what: &str, mut check: impl AsyncFnMut() -> bool) {
    let start = Instant::now();
    while !check().await {
        assert!(start.elapsed() < WAIT, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn stored(db: &Path, id: SessionId) -> String {
    rusqlite::Connection::open(db)
        .unwrap()
        .query_row(
            "SELECT state FROM sessions WHERE id = ?1",
            [&id.as_bytes()[..]],
            |row| row.get(0),
        )
        .unwrap()
}

/// `(state in the store after "then", state that the next message finds,
/// whether that message opened the conversation)`.
async fn left(lost: Lost, then: Then) -> (String, String, bool) {
    let dir = TempDir::new().unwrap();
    // The crash must not become a stall: there the reader is only slow.
    let stall = Duration::from_millis(if lost == Lost::AgentExit { 10_000 } else { 300 });
    let (kernel, supervisor) = open(&dir, stall).await;
    let db = kernel.deps.paths.db.clone();
    let ctx = RequestCtx::internal();
    let id = kernel
        .sessions
        .create(
            &ctx,
            CreateSession {
                labels: fleet_core::session_labels::SessionLabels::default(),
                select: None,
                harness: HarnessRef {
                    kind: HarnessKind::Acp,
                    agent: Some("late".into()),
                },
                worktree: None,
                cwd: Some(dir.path().to_owned()),
                model: None,
                reasoning_effort: None,
                permission_mode: Some(PermissionMode::Ask),
                endpoint: None,
                title: None,
                no_endpoint: true,
                plugins: None,
                disabled_skills: Vec::new(),
                initial_prompt: None,
                speed: None,
                mcp_servers: None,
            },
        )
        .await
        .expect("create")
        .id;
    wait_for("idle", async || {
        matches!(kernel.sessions.get(id).await, Ok(row) if row.state == SessionState::Idle)
    })
    .await;

    let (held, release) = kernel.sessions.local_end_batch_gate().arm(id);
    let send = tokio::spawn({
        let (kernel, ctx) = (Arc::clone(&kernel), ctx.clone());
        async move {
            kernel
                .sessions
                .send_turn(&ctx, id, TurnInput::text("flood"))
                .await
        }
    });
    tokio::time::timeout(WAIT, held).await.unwrap().unwrap();
    let writer = rusqlite::Connection::open(&db).unwrap();
    if lost == Lost::StallAndStoreHeld {
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    }
    let count = if lost == Lost::AgentExit {
        std::fs::write(dir.path().join("crash"), []).unwrap();
        1100
    } else {
        1600
    };
    std::fs::write(dir.path().join("go.new"), count.to_string()).unwrap();
    std::fs::rename(dir.path().join("go.new"), dir.path().join("go")).unwrap();
    if lost == Lost::AgentExit {
        // The process is gone at once: the journal tells when the adapter is.
        wait_for("the end of the adapter", async || {
            let page = kernel
                .deps
                .store
                .read(|conn| list_operations(conn, None, NonZeroU32::MIN))
                .await
                .unwrap();
            page.iter()
                .any(|(_, record)| matches!(record.operation.state, OperationState::Failed { .. }))
        })
        .await;
    } else {
        // The adapter gives the process back as its last step.
        wait_for("the end of the adapter", async || {
            supervisor.live_count() == 0
        })
        .await;
    }
    if lost == Lost::StallAndStoreHeld {
        writer.execute_batch("COMMIT").unwrap();
    }
    drop(writer);

    let next = match then {
        Then::Crash => {
            // The reader never comes back.
            kernel.sessions.halt_actors().await;
            kernel.broker.shutdown().await;
            kernel.deps.store.clone().close().await.unwrap();
            std::mem::forget(kernel);
            None
        }
        Then::Reads | Then::Stop | Then::Restart => {
            release.send(()).unwrap();
            let _ = send.await.unwrap();
            match then {
                Then::Reads => {
                    let start = Instant::now();
                    while stored(&db, id) == "running" && start.elapsed() < Duration::from_secs(5) {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Some(kernel)
                }
                Then::Stop => {
                    eprintln!("stop: {:?}", kernel.sessions.stop(id).await);
                    Some(kernel)
                }
                _ => {
                    kernel.shutdown().await;
                    None
                }
            }
        }
    };
    let after = stored(&db, id);
    let kernel = match next {
        Some(kernel) => kernel,
        None => open(&dir, stall).await.0,
    };
    let found = stored(&db, id);
    let sent = kernel
        .sessions
        .send_turn(&ctx, id, TurnInput::text("hello"))
        .await;
    eprintln!("{lost:?} {then:?}: message: {sent:?}");
    let opened = sent.is_ok();
    if opened {
        wait_for("the answer", async || dir.path().join("answered").exists()).await;
    }
    kernel.shutdown().await;
    (after, found, opened)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_lost_end_leaves() {
    use Then::{Crash, Reads};
    let mut wrong = Vec::new();
    // Case A is `Stall`, case B is `StallAndStoreHeld` (cause-3.md).
    for (lost, then, expected) in [
        (Lost::Stall, Reads, ("parked", "parked", true)),
        (Lost::StallAndStoreHeld, Reads, ("parked", "parked", true)),
        (Lost::AgentExit, Reads, ("parked", "parked", true)),
        // Nobody read the end before the crash of fleetd.
        (Lost::Stall, Crash, ("running", "parked", true)),
        (Lost::StallAndStoreHeld, Crash, ("running", "parked", true)),
    ] {
        let (after, found, opened) = left(lost, then).await;
        let seen = (after.as_str(), found.as_str(), opened);
        eprintln!("{lost:?} {then:?}: {seen:?}, expected {expected:?}");
        if seen != expected {
            wrong.push((lost, then));
        }
    }
    assert_eq!(wrong.len(), 0, "{wrong:?}");
}
