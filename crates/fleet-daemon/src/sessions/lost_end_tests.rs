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
use fleet_proc::{OrphanRegistry, Supervisor, SupervisorConfig};
use fleet_protocol::request::{CreateSession, StopScope};
use fleet_store::acp_lifecycle::{OperationState, list_operations};
use tempfile::TempDir;

use crate::ctx::{Caller, RequestCtx};
use crate::server::InstanceLock;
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
    /// `fleet daemon restart`.
    Restart,
    /// fleetd ends without a close.
    Crash,
}

struct Daemon {
    kernel: Arc<Kernel>,
    supervisor: Supervisor,
    orphans: OrphanRegistry,
    lock: InstanceLock,
}

/// As fleetd starts: the lock, the sweep of the recorded processes, then the
/// kernel with that report.
async fn open(dir: &TempDir, stall: Duration) -> Daemon {
    let paths = Paths::new(dir.path().join("home"));
    paths.create_private_dirs().unwrap();
    let lock = InstanceLock::acquire(&paths).await.unwrap();
    let orphans = OrphanRegistry::in_run_dir(&paths.run_dir).unwrap();
    let report = orphans.sweep();
    eprintln!(
        "sweep: gone {:?}, may be alive {}",
        report.gone,
        report.may_be_alive()
    );
    let supervisor = Supervisor::with_config(SupervisorConfig {
        orphans: Some(orphans.clone()),
        ..SupervisorConfig::default()
    });
    let mut known = KnownAgentCaps::default();
    known.resume = true;
    // One session on each process, as in a release.
    let agent = AcpAgentConfig::new("late", "/bin/sh")
        .args(["-c", AGENT, "late", dir.path().to_str().unwrap()])
        .permission_modes(vec![PermissionMode::Ask])
        .max_sessions_per_process(1)
        .known(known);
    let mut config = AcpDriverConfig::new().agent(agent).stall_timeout(stall);
    config.supervisor = Some(supervisor.clone());
    let kernel = Kernel::open_after_sweep(
        paths,
        DaemonConfig {
            vault_keys: crate::secrets::sealed::VaultKeys::Ephemeral,
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::new(AcpDriver::new(config))),
        supervisor.clone(),
        crate::endpoints::RoutingConfig::default(),
        &report,
        &lock,
    )
    .await
    .expect("kernel");
    Daemon {
        kernel,
        supervisor,
        orphans,
        lock,
    }
}

/// The number of the message that opens the conversation, 0 for none. The
/// person presses Stop after each refused message.
async fn opens_at(kernel: &Kernel, ctx: &RequestCtx, id: SessionId, dir: &Path) -> usize {
    for message in 1..=3 {
        let sent = kernel
            .sessions
            .send_turn(ctx, id, TurnInput::text("hello"))
            .await;
        eprintln!(
            "message {message}: {:?}",
            sent.as_ref().map_err(|e| (&e.message, e.unsent_cause))
        );
        if sent.is_ok() {
            wait_for("the answer", async || dir.join("answered").exists()).await;
            return message;
        }
        let stopped = kernel
            .broker
            .stop_session_request(ctx, id, StopScope::Session, None)
            .await;
        eprintln!("stop {message}: {:?}", stopped.map_err(|e| e.message));
        wait_for("the end of the actor", async || {
            !kernel.sessions.is_live(id)
        })
        .await;
    }
    0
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
/// the number of the message that opens the conversation)`.
async fn left(lost: Lost, then: Then) -> (String, String, usize) {
    let dir = TempDir::new().unwrap();
    // The crash must not become a stall: there the reader is only slow.
    let stall = Duration::from_millis(if lost == Lost::AgentExit { 10_000 } else { 300 });
    let Daemon {
        kernel,
        supervisor,
        orphans,
        lock,
    } = open(&dir, stall).await;
    let db = kernel.deps.paths.db.clone();
    let mut ctx = RequestCtx::internal();
    ctx.caller = Caller::Person;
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

    let mut after = None;
    let (kernel, _next) = match then {
        Then::Reads => {
            release.send(()).unwrap();
            let _ = send.await.unwrap();
            // The hang has no event of its own: this is the time that it gets.
            let start = Instant::now();
            while !matches!(stored(&db, id).as_str(), "parked" | "failed" | "stopped")
                && start.elapsed() < Duration::from_secs(15)
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            (kernel, None)
        }
        Then::Restart | Then::Crash => {
            if then == Then::Restart {
                release.send(()).unwrap();
                let _ = send.await.unwrap();
                kernel.shutdown().await;
            } else {
                // The reader never comes back.
                kernel.sessions.halt_actors().await;
                kernel.broker.shutdown().await;
                kernel.deps.store.clone().close().await.unwrap();
                std::mem::forget(kernel);
            }
            assert!(orphans.flush().await, "the process list is written");
            drop(lock);
            after = Some(stored(&db, id));
            let next = open(&dir, stall).await;
            (Arc::clone(&next.kernel), Some(next))
        }
    };
    let found = stored(&db, id);
    let opened = opens_at(&kernel, &ctx, id, dir.path()).await;
    kernel.shutdown().await;
    (after.unwrap_or_else(|| found.clone()), found, opened)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_lost_end_leaves() {
    use Then::{Crash, Reads};
    let mut wrong = Vec::new();
    for (lost, then, expected) in [
        (Lost::Stall, Reads, ("parked", "parked", 1)),
        (Lost::StallAndStoreHeld, Reads, ("parked", "parked", 1)),
        (Lost::AgentExit, Reads, ("parked", "parked", 1)),
        // fleetd ends before the reader took the end: no proof, as on main. With
        // the store held, an open detach record also refuses each resume.
        (Lost::Stall, Crash, ("idle", "parked", 2)),
        (Lost::StallAndStoreHeld, Crash, ("idle", "parked", 0)),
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
