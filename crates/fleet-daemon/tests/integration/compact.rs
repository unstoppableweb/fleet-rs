//! `compact_session`: a compaction runs as a turn of the
//! session, through the turn's own start path; it waits for a running turn,
//! and it is refused with the reason where it cannot run. The agent-reach
//! case is in `reach::request_contracts`.
#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "contract tests panic when setup or a checked result fails"
)]

use crate::test_tempdir as tempfile;

use std::sync::Arc;
use std::time::Duration;

use fleet_core::event::{
    CompactTrigger, Compaction, EventKind, Item, ItemBody, Provenance, TurnInput, TurnOutcome,
};
use fleet_core::model::{HarnessKind, HarnessRef, PermissionMode, Session, SessionState};
use fleet_core::{ItemId, SessionId, Timestamp, TurnId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths, ServiceError};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::request::{CreateSession, RequestBody, SendOptions};
use fleet_protocol::response::ResponseBody;
use fleet_store::broker_delivery::{OwnerPhase, owner_snapshot};

#[cfg(unix)]
use crate::steer_agent;

const WAIT: Duration = Duration::from_secs(20);
/// A turn that runs for about two seconds.
const BUSY: &str = "fake:chunks=8,interval_ms=250";

#[cfg(unix)]
pub(super) async fn codex_kernel(root: &std::path::Path) -> Arc<Kernel> {
    let binary = root.join("codex");
    steer_agent::install_steering_fixture(&binary);
    let supervisor = Supervisor::new();
    let driver = fleet_harness_codex::CodexDriver::with_supervisor(
        fleet_harness_codex::CodexConfig {
            binary,
            ..Default::default()
        },
        supervisor.clone(),
    );
    let config = DaemonConfig {
        limits: fleet_daemon::config::Limits {
            item_flush_interval: Duration::from_secs(60),
            ..Default::default()
        }
        .into(),
        ..Default::default()
    };
    fleet_daemon::test_support::open(
        Paths::new(root.join("home")),
        config,
        DriverRegistry::new()
            .with(Arc::new(driver))
            .with(Arc::new(FakeDriver::new(FakeConfig::default()))),
        supervisor,
    )
    .await
    .expect("kernel")
}

#[cfg(unix)]
pub(super) async fn codex_fixture_session(kernel: &Kernel, root: &std::path::Path) -> Session {
    kernel
        .sessions
        .create(
            &RequestCtx::internal(),
            CreateSession {
                labels: fleet_core::session_labels::SessionLabels::default(),
                select: None,
                harness: HarnessRef {
                    kind: HarnessKind::Codex,
                    agent: None,
                },
                cwd: Some(root.to_owned()),
                no_endpoint: true,
                worktree: None,
                model: None,
                reasoning_effort: None,
                permission_mode: None,
                endpoint: None,
                title: None,
                plugins: None,
                disabled_skills: Vec::new(),
                initial_prompt: None,
                speed: None,
                mcp_servers: None,
            },
        )
        .await
        .expect("session")
}

#[cfg(unix)]
async fn codex_compact(
    kernel: &Kernel,
    ctx: &RequestCtx,
    id: SessionId,
) -> Result<ResponseBody, ServiceError> {
    tokio::time::timeout(
        WAIT,
        kernel.handle(
            ctx,
            RequestBody::CompactSession {
                id,
                instructions: None,
                confirm: false,
                observe: false,
            },
        ),
    )
    .await
    .expect("compaction answers")
}

#[cfg(unix)]
async fn codex_complete_prompt(kernel: &Kernel, caller: &RequestCtx, source: SessionId) -> TurnId {
    let mut events = kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .expect("subscribe");
    let turn = kernel
        .sessions
        .send_turn(caller, source, TurnInput::text("complete immediately"))
        .await
        .expect("send");
    tokio::time::timeout(WAIT, async {
        while let Some(Delivery::Event(event)) = events.next().await {
            if let EventBody::SessionUpserted(row) = &*event.body
                && row.id == source
                && row.state == SessionState::Idle
                && row.last_turn.as_ref().is_some_and(|last| last.turn == turn)
            {
                return;
            }
        }
        panic!("session stream ended");
    })
    .await
    .expect("prompt ended and source is idle");
    turn
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_fork_holds_exclude_rewrites_and_preserve_both_histories() {
    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;

    std::fs::write(root.path().join("omit-idle-evidence"), []).expect("disable idle evidence");
    assert!(codex_compact(&kernel, &caller, source).await.is_err());
    std::fs::remove_file(root.path().join("omit-idle-evidence")).expect("restore idle evidence");
    let turn = codex_complete_prompt(&kernel, &caller, source).await;
    let (reached, release) = kernel.sessions.fork_held_pause().arm(source);
    let shared = Arc::clone(&kernel);
    let fork =
        tokio::spawn(async move { shared.sessions.fork(&RequestCtx::internal(), source).await });
    tokio::time::timeout(WAIT, reached)
        .await
        .expect("fork acquired")
        .expect("pause reached");
    let refused = codex_compact(&kernel, &caller, source)
        .await
        .expect_err("cannot rewrite during fork");
    assert!(refused.message.contains("fork"), "{refused}");
    assert!(
        !std::fs::read_to_string(root.path().join("received.jsonl"))
            .expect("wire log")
            .contains("thread/compact/start")
    );
    release.send(()).expect("release fork");
    let before = tokio::time::timeout(WAIT, fork)
        .await
        .expect("fork answered")
        .expect("fork task")
        .expect("pre-rewrite fork");
    assert_eq!(
        std::fs::read_to_string(root.path().join("fork-history")).expect("native fork"),
        "pre-rewrite\n"
    );
    assert_eq!(before.last_turn.as_ref().map(|last| last.turn), Some(turn));

    let submitted = codex_compact(&kernel, &caller, source)
        .await
        .expect("rewrite submitted");
    assert!(matches!(submitted, ResponseBody::CompactThread(_)));
    std::fs::write(root.path().join("omit-idle-evidence"), []).expect("disable idle evidence");
    assert!(codex_compact(&kernel, &caller, source).await.is_err());
    std::fs::remove_file(root.path().join("omit-idle-evidence")).expect("restore idle evidence");
    let refused = kernel
        .sessions
        .fork(&caller, source)
        .await
        .expect_err("protect pending rewrite");
    assert!(refused.message.contains("unreconciled"), "{refused}");
    assert_eq!(
        std::fs::read_to_string(root.path().join("fork-history")).expect("native fork"),
        "pre-rewrite\n"
    );
    kernel.sessions.park(source).await.expect("release writer");
    let after = kernel
        .sessions
        .fork(&caller, source)
        .await
        .expect("post-rewrite fork");
    assert_eq!(
        std::fs::read_to_string(root.path().join("fork-history")).expect("native fork"),
        "pre-rewrite\npost-rewrite\n"
    );
    assert_eq!(after.last_turn.as_ref().map(|last| last.turn), Some(turn));
    for snapshot in [before.id, after.id] {
        let transcript = kernel
            .sessions
            .transcript(snapshot, fleet_protocol::page::PageRequest::first(100))
            .await
            .expect("stored history");
        assert!(
            serde_json::to_string(&transcript.items)
                .expect("transcript JSON")
                .contains("retained transcript")
        );
    }
    kernel.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_failed_reconciliation_keeps_forks_blocked_after_restart() {
    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    codex_complete_prompt(&kernel, &caller, source).await;
    std::fs::write(root.path().join("observe-without-ack"), []).expect("withhold acknowledgement");
    let result = tokio::time::timeout(
        WAIT,
        kernel.handle(
            &caller,
            RequestBody::CompactSession {
                id: source,
                instructions: None,
                confirm: false,
                observe: true,
            },
        ),
    )
    .await
    .expect("observation does not wait for acknowledgement")
    .expect("thread operation");
    let ResponseBody::CompactThread(result) = result else {
        panic!("expected a thread compaction result");
    };
    assert_eq!(
        result.status,
        fleet_protocol::response::CompactThreadStatus::Unknown
    );
    assert!(result.observed);

    std::fs::write(root.path().join("omit-idle-evidence"), []).expect("disable idle evidence");
    codex_compact(&kernel, &caller, source)
        .await
        .expect_err("refuse second compaction before enqueue");
    let prefix = format!("codex-compaction:{source}:");
    {
        let db = rusqlite::Connection::open(Paths::new(root.path().join("home")).db)
            .expect("test database");
        let key: String = db
            .query_row(
                "SELECT CASE count(*) WHEN 1 THEN min(key) END FROM kv WHERE key LIKE ?1",
                [format!("{prefix}%")],
                |row| row.get(0),
            )
            .expect("only the original operation remains protected");
        assert_eq!(key, format!("{prefix}{}", result.operation));
        db.execute_batch("CREATE TRIGGER refuse_compaction_reconciliation BEFORE DELETE ON kv WHEN old.key LIKE 'codex-compaction:%' BEGIN SELECT RAISE(ABORT, 'test store failure'); END;").expect("gate marker deletion");
    }
    kernel.sessions.park(source).await.expect("release writer");
    let refused = kernel
        .sessions
        .fork(&caller, source)
        .await
        .expect_err("failed reconciliation keeps marker");
    assert!(refused.message.contains("unreconciled"), "{refused}");
    kernel.shutdown().await;
    drop(kernel);

    let reopened = codex_kernel(root.path()).await;
    let refused = reopened
        .sessions
        .fork(&caller, source)
        .await
        .expect_err("marker survives daemon restart");
    assert!(refused.message.contains("unreconciled"), "{refused}");
    reopened.shutdown().await;
    drop(reopened);

    let db =
        rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("test database");
    db.execute_batch("DROP TRIGGER refuse_compaction_reconciliation")
        .expect("restore marker deletion");
    drop(db);
    let recovered = codex_kernel(root.path()).await;
    recovered
        .sessions
        .fork(&caller, source)
        .await
        .expect("restart consumes durable release proof");
    recovered.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_recovers_no_submission_after_failed_deletion() {
    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    codex_complete_prompt(&kernel, &caller, source).await;
    let db =
        rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("test database");
    db.execute_batch("CREATE TRIGGER preserve_refused_compaction BEFORE DELETE ON kv WHEN old.key LIKE 'codex-compaction:%' BEGIN SELECT RAISE(ABORT, 'test store failure'); END;").expect("gate marker deletion before refusal");
    std::fs::write(root.path().join("omit-idle-evidence"), []).expect("disable idle evidence");
    let refused = codex_compact(&kernel, &caller, source)
        .await
        .expect_err("missing idle evidence refuses submission");
    let wire = std::fs::read_to_string(root.path().join("received.jsonl")).expect("wire log");
    assert!(wire.contains("thread/read"), "reached preflight: {refused}");
    assert!(!wire.contains("thread/compact/start"));
    let proof: Vec<u8> = db
        .query_row(
            "SELECT value FROM kv WHERE key LIKE ?1",
            [format!("codex-compaction:{source}:%")],
            |row| row.get(0),
        )
        .expect("deletion failed for the refused operation");
    assert!(
        !proof.is_empty(),
        "refusal proof must be durable before release"
    );
    let blocked = kernel
        .sessions
        .fork(&caller, source)
        .await
        .expect_err("the marker still blocks forks");
    assert!(blocked.message.contains("unreconciled"), "{blocked}");
    kernel.shutdown().await;
    drop(kernel);
    db.execute_batch("DROP TRIGGER preserve_refused_compaction")
        .expect("restore marker deletion");
    drop(db);

    let recovered = codex_kernel(root.path()).await;
    recovered
        .sessions
        .fork(&caller, source)
        .await
        .expect("startup reconciles the refused operation");
    recovered.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_quarantine_releases_marker_without_stopping_sibling() {
    let root = tempfile::tempdir().expect("scratch");
    std::fs::write(root.path().join("quarantine-archive"), []).expect("refuse first archive");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await;
    let sibling = codex_fixture_session(&kernel, root.path()).await;
    assert_eq!(sibling.native.id.as_deref(), Some("th-sibling"));
    codex_complete_prompt(&kernel, &caller, source.id).await;
    assert!(matches!(
        codex_compact(&kernel, &caller, source.id)
            .await
            .expect("submit compaction"),
        ResponseBody::CompactThread(_)
    ));
    kernel
        .sessions
        .park(source.id)
        .await
        .expect("quarantine source");
    let db =
        rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("test store");
    let marker = || {
        db.query_row(
            "SELECT count(*) FROM kv WHERE key LIKE ?1",
            [format!("codex-compaction:{}:%", source.id)],
            |row| row.get::<_, u32>(0),
        )
        .expect("count compaction markers")
    };
    assert_eq!(marker(), 1, "archive refusal is not release proof");
    let blocked = kernel
        .sessions
        .fork(&caller, source.id)
        .await
        .expect_err("marker holds fork");
    assert!(blocked.message.contains("unreconciled"), "{blocked}");
    std::fs::write(root.path().join("allow-quarantine-close"), []).expect("allow close proof");
    tokio::time::timeout(WAIT, async {
        while marker() != 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("late lease closure releases the durable marker");
    codex_complete_prompt(&kernel, &caller, sibling.id).await;
    let wire = std::fs::read_to_string(root.path().join("received.jsonl")).expect("wire log");
    assert_eq!(
        wire.matches("\"initialize\"").count(),
        1,
        "sibling kept the original process"
    );
    kernel
        .sessions
        .fork(&caller, source.id)
        .await
        .expect("fork after proof");
    kernel.shutdown().await;
}

#[cfg(unix)]
fn marker_count(db: &rusqlite::Connection, session: SessionId) -> u32 {
    db.query_row(
        "SELECT count(*) FROM kv WHERE key LIKE ?1",
        [format!("codex-compaction:{session}:%")],
        |row| row.get(0),
    )
    .expect("count compaction markers")
}

#[cfg(unix)]
async fn wait_to_release_marker(db: &rusqlite::Connection, session: SessionId) {
    tokio::time::timeout(WAIT, async {
        while marker_count(db, session) != 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("retry released the marker without another close");
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_keeps_marker_until_quarantined_tail_is_durable() {
    let root = tempfile::tempdir().expect("scratch");
    for flag in ["quarantine-archive", "late-compaction-item"] {
        std::fs::write(root.path().join(flag), []).expect("set fixture flag");
    }
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    let sibling = codex_fixture_session(&kernel, root.path()).await.id;
    codex_complete_prompt(&kernel, &caller, source).await;
    codex_compact(&kernel, &caller, source)
        .await
        .expect("submit compaction");
    kernel
        .sessions
        .park(source)
        .await
        .expect("park before close");
    let mut transcript_events = kernel
        .bus()
        .subscribe(
            SubscriptionFilter {
                sessions: vec![source],
                ..Default::default()
            },
            None,
        )
        .expect("follow parked transcript");
    let db = rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("store");
    db.execute_batch(&format!(
        "CREATE TRIGGER refuse_late_history BEFORE INSERT ON items \
         WHEN new.turn_id IS NULL AND new.session_id = X'{}' \
         BEGIN SELECT RAISE(ABORT, 'test late history failure'); END;",
        source.as_uuid().simple(),
    ))
    .expect("reject the late item");
    std::fs::write(root.path().join("allow-quarantine-close"), [])
        .expect("send late item and close");
    codex_complete_prompt(&kernel, &caller, sibling).await;
    assert_eq!(marker_count(&db, source), 1, "the late item is not durable");
    db.execute_batch("DROP TRIGGER refuse_late_history")
        .expect("restore item writes");
    wait_to_release_marker(&db, source).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(Delivery::Event(event)) = transcript_events.next().await {
            if matches!(
                &*event.body,
                EventBody::SnapshotRequired {
                    reason: fleet_protocol::SnapshotReason::HistoryReconciled
                }
            ) {
                return;
            }
        }
        panic!("transcript stream ended before reconciliation");
    })
    .await
    .expect("late committed history invalidates the open transcript");
    let transcript = kernel
        .sessions
        .transcript(source, fleet_protocol::page::PageRequest::first(100))
        .await
        .expect("history");
    assert!(transcript.items.iter().any(|item| matches!(&item.body, fleet_core::event::ItemBody::Notice(notice) if notice.code == "compaction_observed")), "marker release must preserve the quarantined item");
    kernel.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_retries_a_failed_release_receipt() {
    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    codex_complete_prompt(&kernel, &caller, source).await;
    codex_compact(&kernel, &caller, source)
        .await
        .expect("submit compaction");
    let db = rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("store");
    db.execute_batch("CREATE TRIGGER refuse_release_receipt BEFORE UPDATE ON kv WHEN new.key LIKE 'codex-compaction:%' BEGIN SELECT RAISE(ABORT, 'test release receipt failure'); END;").expect("reject proof write");
    kernel
        .sessions
        .park(source)
        .await
        .expect("receive close while writes fail");
    assert_eq!(marker_count(&db, source), 1);
    db.execute_batch("DROP TRIGGER refuse_release_receipt")
        .expect("restore writes");
    wait_to_release_marker(&db, source).await;
    kernel.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_shutdown_stages_confirmed_release_for_startup() {
    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    codex_complete_prompt(&kernel, &caller, source).await;
    codex_compact(&kernel, &caller, source)
        .await
        .expect("submit compaction");
    let db = rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("store");
    db.execute_batch("CREATE TRIGGER refuse_shutdown_release BEFORE UPDATE ON kv WHEN new.key LIKE 'codex-compaction:%' BEGIN SELECT RAISE(ABORT, 'test release receipt failure'); END;").expect("reject proof but allow staging");
    kernel.sessions.park(source).await.expect("confirm close");
    kernel.shutdown().await;
    assert_eq!(marker_count(&db, source), 1);
    let staged: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM kv WHERE key LIKE 'codex-compaction-release:%'",
            [],
            |row| row.get(0),
        )
        .expect("count staged work");
    assert_eq!(staged, 1, "the confirmed release must survive shutdown");
    db.execute_batch("DROP TRIGGER refuse_shutdown_release")
        .expect("restore proof writes");
    let restarted = codex_kernel(root.path()).await;
    wait_to_release_marker(&db, source).await;
    restarted.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_close_does_not_release_before_terminal_state_commits() {
    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    codex_complete_prompt(&kernel, &caller, source).await;
    codex_compact(&kernel, &caller, source)
        .await
        .expect("submit compaction");
    let db = rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("store");
    db.execute_batch(&format!("CREATE TRIGGER refuse_terminal_state BEFORE INSERT ON sessions WHEN new.state = 'parked' AND new.id = X'{}' BEGIN SELECT RAISE(ABORT, 'test terminal state failure'); END;", source.as_uuid().simple())).expect("reject the terminal state-and-item batch");
    kernel
        .sessions
        .park(source)
        .await
        .expect("retire the closed lease");
    let stored_state: String = db
        .query_row(
            "SELECT state FROM sessions WHERE id = ?1",
            [source.as_bytes().as_slice()],
            |row| row.get(0),
        )
        .expect("read failed terminal write");
    assert_eq!(stored_state, "idle");
    assert_eq!(
        marker_count(&db, source),
        1,
        "close alone must not release the marker"
    );
    kernel.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_releases_on_close_after_ack_and_park() {
    let root = tempfile::tempdir().expect("scratch");
    std::fs::write(root.path().join("late-close-after-ack"), []).expect("ack before close");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    let sibling = codex_fixture_session(&kernel, root.path()).await;
    assert_eq!(sibling.native.id.as_deref(), Some("th-sibling"));
    codex_complete_prompt(&kernel, &caller, source).await;
    codex_compact(&kernel, &caller, source)
        .await
        .expect("submit compaction");
    kernel
        .sessions
        .park(source)
        .await
        .expect("park after archive ack");
    let db = rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("store");
    assert_eq!(marker_count(&db, source), 1);
    std::fs::write(root.path().join("send-late-plan"), []).expect("send the detached plan");
    tokio::time::timeout(Duration::from_secs(3), async {
        while !fleet_store::kv::transcript_gap(&db, source).unwrap() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("record the detached omission without waiting for close");
    assert_eq!(marker_count(&db, source), 1, "a gap is not a release proof");
    assert!(!fleet_store::kv::transcript_gap(&db, sibling.id).unwrap());
    std::fs::write(root.path().join("allow-quarantine-close"), []).expect("send close after park");
    wait_to_release_marker(&db, source).await;
    codex_complete_prompt(&kernel, &caller, sibling.id).await;
    let wire = std::fs::read_to_string(root.path().join("received.jsonl")).expect("wire log");
    assert_eq!(wire.matches("\"initialize\"").count(), 1);
    kernel.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_refuses_legacy_client_before_marking_or_submitting() {
    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    codex_complete_prompt(&kernel, &caller, source).await;
    let server = fleet_daemon::server::Server::bind(
        Arc::clone(&kernel),
        fleet_daemon::server::ServerOptions::default(),
    )
    .await
    .expect("socket");
    let stop = server.stop_token();
    let task = tokio::spawn(server.run());
    let client = fleet_client::Client::connect_with(
        &fleet_client::Paths::new(root.path().join("home")),
        &fleet_client::ConnectOptions::new(fleet_protocol::ClientKind::Cli, "legacy")
            .features(Vec::new()),
    )
    .await
    .expect("legacy handshake");
    let refused = client
        .compact_session(source, None, false, false)
        .await
        .expect_err("old client cannot receive compaction receipt");
    assert_eq!(refused.code(), Some(ErrorCode::Unsupported));
    let db = rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("store");
    assert_eq!(marker_count(&db, source), 0);
    let wire = std::fs::read_to_string(root.path().join("received.jsonl")).expect("wire log");
    assert!(!wire.contains("thread/compact/start"));
    stop.cancel();
    task.await.expect("daemon task").expect("daemon stops");
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_observers_do_not_take_request_slots_and_end_on_disconnect() {
    let root = tempfile::tempdir().expect("scratch");
    std::fs::write(root.path().join("hold-observation"), []).expect("withhold observations");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    codex_complete_prompt(&kernel, &caller, source).await;
    let server = fleet_daemon::server::Server::bind(
        Arc::clone(&kernel),
        fleet_daemon::server::ServerOptions {
            max_requests: 1,
            max_in_flight: 1,
            ..Default::default()
        },
    )
    .await
    .expect("socket");
    let stop = server.stop_token();
    let task = tokio::spawn(server.run());
    let paths = fleet_client::Paths::new(root.path().join("home"));
    let observer = fleet_client::Client::connect(&paths)
        .await
        .expect("observer handshake");
    let waiting = tokio::spawn({
        let observer = observer.clone();
        async move { observer.compact_session(source, None, false, true).await }
    });
    let wire = root.path().join("received.jsonl");
    tokio::time::timeout(WAIT, async {
        while !std::fs::read_to_string(&wire)
            .expect("wire log")
            .contains("thread/compact/start")
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("observation started");
    assert!(!waiting.is_finished());
    let client = fleet_client::Client::connect(&paths)
        .await
        .expect("other handshake");
    client
        .get_session(source)
        .await
        .expect("shared request capacity stays available");
    let full = client
        .compact_session(source, None, false, true)
        .await
        .expect_err("observer budget is full");
    assert_eq!(full.code(), Some(ErrorCode::ResourceExhausted));
    observer.close();
    assert!(waiting.await.expect("observer task").is_err());
    let replacement = tokio::spawn({
        let client = client.clone();
        async move {
            loop {
                match client.compact_session(source, None, false, true).await {
                    Err(error) if error.code() == Some(ErrorCode::ResourceExhausted) => {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    result => break result,
                }
            }
        }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while std::fs::read_to_string(&wire)
            .expect("wire log")
            .matches("thread/compact/start")
            .count()
            != 2
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("disconnect released the observer slot");
    client.close();
    assert!(replacement.await.expect("replacement task").is_err());
    stop.cancel();
    task.await.expect("daemon task").expect("daemon stops");
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_flush_retry_preserves_history_and_releases_marker_on_close() {
    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    codex_complete_prompt(&kernel, &caller, source).await;
    let db =
        rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("test database");
    db.execute_batch("CREATE TRIGGER fail_history_flush BEFORE INSERT ON items WHEN new.turn_id IS NULL BEGIN SELECT RAISE(ABORT, 'test history write failure'); END;").expect("reject history write");
    std::fs::write(root.path().join("observe-without-ack"), []).expect("withhold acknowledgement");
    let mut events = kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .expect("subscribe");
    let compact = Box::pin(kernel.handle(
        &caller,
        RequestBody::CompactSession {
            id: source,
            instructions: None,
            confirm: false,
            observe: true,
        },
    ));
    let observe = async {
        while let Some(Delivery::Event(event)) = events.next().await {
            if matches!(&*event.body, EventBody::Session { event, .. } if event.session == source && matches!(&event.kind, EventKind::ItemUpserted { item } if matches!(&item.body, fleet_core::event::ItemBody::Notice(notice) if notice.code == "compaction_observed")))
            {
                return;
            }
        }
        panic!("observation stream ended");
    };
    let (result, ()) = tokio::time::timeout(WAIT, async { tokio::join!(compact, observe) })
        .await
        .expect("compaction observation");
    result.expect("operation receipt");
    kernel
        .sessions
        .open_snapshot(source, 100, false)
        .await
        .expect_err("history write failed");
    db.execute_batch("DROP TRIGGER fail_history_flush")
        .expect("restore history writes");
    let snapshot = kernel
        .sessions
        .open_snapshot(source, 100, false)
        .await
        .expect("retry transcript flush");
    assert!(snapshot.items.iter().any(|item| matches!(&item.body, fleet_core::event::ItemBody::Notice(notice) if notice.code == "compaction_observed")));
    kernel.sessions.park(source).await.expect("release writer");
    wait_to_release_marker(&db, source).await;
    kernel.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_retries_transcript_loss_before_marker_installation() {
    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    let db = rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("store");
    db.execute_batch("CREATE TRIGGER refuse_pre_marker_item BEFORE INSERT ON items WHEN instr(new.data, CAST('retained transcript' AS BLOB)) > 0 BEGIN SELECT RAISE(ABORT, 'synthetic refusal'); END;").expect("refuse the pre-marker completed item");
    codex_complete_prompt(&kernel, &caller, source).await;
    assert_eq!(marker_count(&db, source), 0);
    db.execute_batch("DROP TRIGGER refuse_pre_marker_item")
        .expect("recover writer");
    codex_compact(&kernel, &caller, source)
        .await
        .expect("submit");
    kernel.sessions.park(source).await.expect("close");
    wait_to_release_marker(&db, source).await;
    let snapshot = kernel
        .sessions
        .open_snapshot(source, 100, false)
        .await
        .expect("transcript");
    assert!(
        serde_json::to_string(&snapshot.items)
            .unwrap()
            .contains("retained transcript")
    );
    kernel.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_shutdown_durably_refuses_a_paused_preflight() {
    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    let (reached, paused) = kernel.sessions.compaction_preflight_pause().arm(source);
    let shared = Arc::clone(&kernel);
    let compact =
        tokio::spawn(async move { codex_compact(&shared, &RequestCtx::internal(), source).await });
    reached.await.expect("marker installed");
    let db = rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("store");
    assert_eq!(marker_count(&db, source), 1);
    tokio::time::timeout(WAIT, kernel.shutdown())
        .await
        .expect("shutdown");
    drop(paused);
    compact
        .await
        .expect("request task")
        .expect_err("no submit during shutdown");
    let restarted = codex_kernel(root.path()).await;
    wait_to_release_marker(&db, source).await;
    assert!(
        !std::fs::read_to_string(root.path().join("received.jsonl"))
            .unwrap()
            .contains("thread/compact/start")
    );
    restarted.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_marker_tracking_is_armed_before_installation() {
    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    let (reached, install) = kernel.sessions.compaction_marker_write_pause().arm(source);
    let shared = Arc::clone(&kernel);
    let compact =
        tokio::spawn(async move { codex_compact(&shared, &RequestCtx::internal(), source).await });
    tokio::time::timeout(WAIT, reached)
        .await
        .expect("marker installation reached")
        .expect("pause armed");
    let db = rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("store");
    assert_eq!(marker_count(&db, source), 0);
    codex_send_gap_frame(&kernel, &caller, source, root.path(), &db).await;
    assert_eq!(marker_count(&db, source), 0, "gap precedes marker commit");
    std::fs::write(root.path().join("omit-idle-evidence"), []).expect("refuse submission");
    install.send(()).expect("resume marker installation");
    compact
        .await
        .expect("compaction task")
        .expect_err("no submit");
    wait_to_release_marker(&db, source).await;
    kernel.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_marker_tracking_waits_for_the_no_submit_receipt() {
    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    let db = rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("store");
    db.execute_batch("CREATE TRIGGER refuse_no_submit_receipt BEFORE UPDATE ON kv WHEN new.key LIKE 'codex-compaction:%' AND new.value = CAST('not-submitted' AS BLOB) BEGIN SELECT RAISE(ABORT, 'synthetic receipt failure'); END;")
        .expect("reject no-submit receipts without blocking gaps");
    std::fs::write(root.path().join("omit-idle-evidence"), []).expect("refuse submission");
    codex_compact(&kernel, &caller, source)
        .await
        .expect_err("refused before enqueue");
    assert_eq!(
        marker_count(&db, source),
        1,
        "the marker still has no receipt"
    );
    codex_send_gap_frame(&kernel, &caller, source, root.path(), &db).await;
    assert_eq!(marker_count(&db, source), 1, "gap precedes the receipt");
    db.execute_batch("DROP TRIGGER refuse_no_submit_receipt")
        .expect("allow receipt retry");
    wait_to_release_marker(&db, source).await;
    assert!(fleet_store::kv::transcript_gap(&db, source).expect("read durable gap"));
    assert!(
        !std::fs::read_to_string(root.path().join("received.jsonl"))
            .expect("wire log")
            .contains("thread/compact/start")
    );
    kernel.shutdown().await;
}

#[cfg(unix)]
async fn codex_send_gap_frame(
    kernel: &Kernel,
    caller: &RequestCtx,
    source: SessionId,
    root: &std::path::Path,
    db: &rusqlite::Connection,
) {
    assert!(!fleet_store::kv::transcript_gap(db, source).expect("read initial gap state"));
    std::fs::write(
        root.join("approval.json"),
        r#"{"frames":[{"method":"synthetic/unrepresented","params":{"threadId":"th-0001"}}]}"#,
    )
    .expect("script a frame with no durable representation");
    codex_complete_prompt(kernel, caller, source).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while !fleet_store::kv::transcript_gap(db, source).expect("read durable gap") {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the marked session records the frame as a durable gap");
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_records_an_unscoped_gap_without_blocking_park_or_fork() {
    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    codex_complete_prompt(&kernel, &caller, source).await;
    std::fs::write(root.path().join("send-unscoped-completion"), []).unwrap();
    codex_compact(&kernel, &caller, source)
        .await
        .expect("submit");
    let db = rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("store");
    tokio::time::timeout(WAIT, async {
        while !fleet_store::kv::transcript_gap(&db, source).unwrap() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("record the gap while the session is idle");
    kernel
        .sessions
        .park(source)
        .await
        .expect("park despite the gap");
    wait_to_release_marker(&db, source).await;
    kernel
        .sessions
        .fork(&caller, source)
        .await
        .expect("fork despite the gap");
    assert!(fleet_store::kv::transcript_gap(&db, source).unwrap());
    kernel.shutdown().await;
    let restarted = codex_kernel(root.path()).await;
    assert!(fleet_store::kv::transcript_gap(&db, source).unwrap());
    assert_eq!(marker_count(&db, source), 0);
    let transcript = restarted
        .sessions
        .transcript(source, fleet_protocol::page::PageRequest::first(100))
        .await
        .unwrap();
    assert_eq!(
        transcript
            .items
            .iter()
            .filter(|item| matches!(&item.body,
        fleet_core::event::ItemBody::Notice(notice) if notice.code == "codex_transcript_gap"))
            .count(),
        1,
        "the advisory notice is durable and duplicate-free",
    );
    restarted.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn closing_a_codex_session_with_unwritten_items_records_a_gap_without_a_marker() {
    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    let db = rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("store");
    db.execute_batch("CREATE TRIGGER refuse_unwritten_item BEFORE INSERT ON items WHEN instr(new.data, CAST('retained transcript' AS BLOB)) > 0 BEGIN SELECT RAISE(ABORT, 'synthetic refusal'); END;").unwrap();
    codex_complete_prompt(&kernel, &caller, source).await;
    assert_eq!(marker_count(&db, source), 0);
    kernel
        .sessions
        .park(source)
        .await
        .expect("park with an unwritten item");
    kernel.shutdown().await;
    assert!(fleet_store::kv::transcript_gap(&db, source).unwrap());
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_refresh_fills_missing_rows_without_overwriting_or_clearing_the_flag() {
    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    codex_complete_prompt(&kernel, &caller, source).await;
    kernel.sessions.park(source).await.expect("park");
    let db = rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("store");
    db.execute(
        "INSERT INTO kv VALUES (?1, X'01')",
        [fleet_store::kv::transcript_gap_key(source)],
    )
    .expect("gap flag");
    // The refresh reads past more than 16 pages that one text each fills.
    let large = (0..18).map(|_| fleet_store::WriteCmd::UpsertItem {
        session: source,
        item: Item {
            id: ItemId::new(),
            order: None,
            body: ItemBody::Reasoning {
                text: "x".repeat(2_200_000),
            },
            ..Item::session_created(source, Timestamp(1))
        },
    });
    let write = fleet_store::WriteCmd::Batch(large.collect());
    kernel.deps.store.write(write).await.expect("large texts");
    std::fs::write(root.path().join("refresh-paginated-history"), []).unwrap();
    kernel
        .sessions
        .resume(&caller, source, fleet_protocol::request::StopScope::Session)
        .await
        .expect("resume");
    let newest = kernel
        .sessions
        .open_snapshot(source, 100, false)
        .await
        .expect("transcript")
        .items;
    let oldest = kernel
        .sessions
        .transcript(source, fleet_protocol::page::PageRequest::first(100))
        .await
        .expect("oldest page")
        .items;
    let durable = serde_json::to_string(&(oldest, newest)).unwrap();
    assert!(durable.contains("recovered missing reply"));
    assert!(durable.contains("retained transcript"));
    assert!(!durable.contains("must not replace"));
    assert!(fleet_store::kv::transcript_gap(&db, source).unwrap());
    kernel.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn review5_codex_refresh_never_backfills_above_a_saved_handoff_cutoff() {
    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    codex_complete_prompt(&kernel, &caller, source).await;
    kernel.sessions.park(source).await.expect("park");
    let before = kernel
        .sessions
        .open_snapshot(source, 100, false)
        .await
        .unwrap();
    let cutoff = before.items.last().expect("saved cutoff").id;
    let db = rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("store");
    let mut row = fleet_store::sessions::get(&db, source).unwrap().unwrap();
    row.handoff = Some(Box::new(fleet_core::handoff::Handoff {
        earlier: vec![fleet_core::handoff::EarlierConversation {
            harness: HarnessRef::new(HarnessKind::Claude),
            native: fleet_core::model::NativeRef {
                id: Some("synthetic-earlier".into()),
                ..Default::default()
            },
            endpoint: None,
            left_at: cutoff,
        }],
        ..Default::default()
    }));
    db.execute(
        "UPDATE sessions SET data = ?1 WHERE id = ?2",
        rusqlite::params![
            serde_json::to_string(&row).unwrap(),
            source.as_bytes().as_slice()
        ],
    )
    .unwrap();
    db.execute(
        "INSERT INTO kv VALUES (?1, X'01')",
        [fleet_store::kv::transcript_gap_key(source)],
    )
    .unwrap();
    std::fs::write(root.path().join("refresh-paginated-history"), []).unwrap();
    kernel
        .sessions
        .resume(&caller, source, fleet_protocol::request::StopScope::Session)
        .await
        .unwrap();
    let after = kernel
        .sessions
        .open_snapshot(source, 100, false)
        .await
        .unwrap();
    assert!(
        !serde_json::to_string(&after.items)
            .unwrap()
            .contains("recovered missing reply")
    );
    assert!(fleet_store::kv::transcript_gap(&db, source).unwrap());
    kernel.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_repair_is_person_only_audited_and_exactly_once() {
    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let internal = RequestCtx::internal();
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    kernel.sessions.park(source).await.expect("park");
    let db = rusqlite::Connection::open(Paths::new(root.path().join("home")).db).expect("store");
    db.execute(
        "INSERT INTO kv VALUES (?1, X'')",
        [format!("codex-compaction:{source}:synthetic-marker")],
    )
    .expect("stranded marker");
    let request = |session, apply| RequestBody::RepairCompactionMarker { session, apply };
    assert_eq!(
        kernel
            .handle(&internal, request(SessionId::new(), None))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unauthorized
    );
    let mut person = RequestCtx::internal();
    person.caller = fleet_daemon::ctx::Caller::Person;
    let set_state = |state: SessionState| {
        db.execute(
            "UPDATE sessions SET state = ?1, data = json_set(data, '$.state', json(?2)) WHERE id = ?3",
            rusqlite::params![state.label(), serde_json::to_string(&state).unwrap(), source.as_bytes()],
        ).unwrap();
    };
    for state in [
        SessionState::Stopped,
        SessionState::Failed {
            reason: "synthetic failure".into(),
        },
    ] {
        set_state(state);
        assert_eq!(
            kernel
                .handle(&person, request(source, None))
                .await
                .unwrap_err()
                .code,
            ErrorCode::Conflict
        );
    }
    set_state(SessionState::Parked);
    let ResponseBody::CompactionMarkerRepair {
        session,
        confirmation,
    } = kernel
        .handle(&person, request(source, None))
        .await
        .expect("dry run")
    else {
        panic!("dry run receipt")
    };
    assert_eq!(session, source);
    set_state(SessionState::Stopped);
    assert_eq!(
        kernel
            .handle(&person, request(source, Some(confirmation.clone())))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    set_state(SessionState::Parked);
    assert_eq!(marker_count(&db, source), 1);
    assert!(!fleet_store::kv::transcript_gap(&db, source).unwrap());
    assert_eq!(
        kernel
            .handle(&internal, request(source, Some(confirmation.clone())))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unauthorized
    );
    assert!(
        kernel
            .handle(
                &person,
                request(SessionId::new(), Some(confirmation.clone()))
            )
            .await
            .is_err()
    );
    assert!(matches!(
        kernel
            .handle(&person, request(source, Some(confirmation.clone())))
            .await
            .unwrap(),
        ResponseBody::Ok
    ));
    assert!(
        kernel
            .handle(&person, request(source, Some(confirmation.clone())))
            .await
            .is_err()
    );
    assert_eq!(marker_count(&db, source), 0);
    assert!(fleet_store::kv::transcript_gap(&db, source).unwrap());
    let audit = fleet_store::kv::get(&db, &format!("codex-compaction-repair:{confirmation}"))
        .unwrap()
        .unwrap();
    let audit: serde_json::Value = serde_json::from_slice(&audit).unwrap();
    assert_eq!(audit["principal"]["kind"], "person");
    assert_eq!(audit["session"], source.to_string());
    kernel.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_refuses_a_send_queued_during_preflight() {
    use fleet_core::event::Provenance;
    use std::sync::Mutex;

    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let source = codex_fixture_session(&kernel, root.path()).await.id;
    let (preflight, check) = kernel.sessions.compaction_preflight_pause().arm(source);
    let shared = Arc::clone(&kernel);
    let compact =
        tokio::spawn(async move { codex_compact(&shared, &RequestCtx::internal(), source).await });
    tokio::time::timeout(WAIT, preflight)
        .await
        .expect("preflight reaches gate")
        .expect("gate reached");
    let (queued, queue_reached) = tokio::sync::oneshot::channel();
    let (allow, allow_send) = tokio::sync::oneshot::channel();
    let gate = Mutex::new(Some((queued, allow_send)));
    let shared = Arc::clone(&kernel);
    let send = tokio::spawn(async move {
        shared
            .sessions
            .send_turn_as_guarded(
                &RequestCtx::internal(),
                source,
                TurnInput::text("hold"),
                Provenance::Human,
                Some(Arc::new(move || {
                    let armed = gate.lock().expect("gate").take();
                    Box::pin(async move {
                        if let Some((queued, allow)) = armed {
                            queued.send(()).expect("queued");
                            tokio::time::timeout(WAIT, allow)
                                .await
                                .expect("send gate released")
                                .expect("send allowed");
                        }
                        Ok(())
                    })
                })),
            )
            .await
    });
    tokio::time::timeout(WAIT, queue_reached)
        .await
        .expect("send registered")
        .expect("queue reached");
    check.send(()).expect("enter preflight");
    tokio::time::timeout(WAIT, compact)
        .await
        .expect("compaction answers")
        .expect("compaction task")
        .expect_err("pending Fleet input refuses enqueue");
    allow.send(()).expect("send can proceed");
    tokio::time::timeout(WAIT, send)
        .await
        .expect("send answers")
        .expect("send task")
        .expect("send started");
    assert!(
        !std::fs::read_to_string(root.path().join("received.jsonl"))
            .expect("wire log")
            .contains("thread/compact/start")
    );
    kernel.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_refuses_a_busy_own_session_without_queuing() {
    use fleet_daemon::ctx::{Caller, Evidence, SessionCaller};

    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let mut caller = RequestCtx::internal();
    let session = codex_fixture_session(&kernel, root.path()).await.id;
    kernel
        .sessions
        .send_turn(&caller, session, TurnInput::text("hold"))
        .await
        .expect("send");
    caller.caller = Caller::Session(SessionCaller {
        session: Some(session),
        harness: Some(
            *kernel
                .sessions
                .harness_identities(session)
                .identities
                .first()
                .expect("scripted daemon child"),
        ),
        evidence: Evidence::Both,
    });
    let refused = codex_compact(&kernel, &caller, session)
        .await
        .expect_err("busy own session is not queued");
    assert_eq!(refused.code, ErrorCode::Conflict);
    assert!(refused.message.contains("idle session"), "{refused}");
    kernel
        .sessions
        .steer(session, TurnInput::text("finish"))
        .await
        .expect("steer remains usable");
    kernel.shutdown().await;
    assert!(
        !std::fs::read_to_string(root.path().join("received.jsonl"))
            .expect("wire log")
            .contains("thread/compact/start")
    );
}

#[cfg(unix)]
#[tokio::test]
async fn codex_compaction_system_turn_leaves_the_delegate_slot_unchanged() {
    use fleet_daemon::broker::TreeStats;

    let root = tempfile::tempdir().expect("scratch");
    let kernel = codex_kernel(root.path()).await;
    let caller = RequestCtx::internal();
    let session = codex_fixture_session(&kernel, root.path()).await.id;
    let host = kernel.broker.tool_host(session);
    let child = tokio::time::timeout(WAIT, host.call(fleet_harness::ToolCallCtx::default(), "fleet_delegate", serde_json::json!({
        "harness": "fake", "worktree": "none", "prompt": "!ask [{\"id\":\"synthetic-gate\",\"prompt\":\"Continue?\",\"input\":{\"kind\":\"text\"}}]"
    }))).await.expect("delegate reply");
    assert!(!child.is_error, "{}", child.text);
    let result: serde_json::Value = serde_json::from_str(&child.text).expect("delegate JSON");
    let child: SessionId = result["delegate"]
        .as_str()
        .expect("delegate id")
        .parse()
        .expect("Fleet id");
    let holds_one = TreeStats {
        running: 1,
        queued: 0,
        active: 1,
        created: 1,
    };
    assert_eq!(kernel.broker.tree_stats(session), holds_one);
    let refusal = codex_compact(&kernel, &caller, child)
        .await
        .expect_err("top-level only");
    assert!(refusal.message.contains("top-level"), "{refusal}");
    assert!(matches!(
        codex_compact(&kernel, &caller, session)
            .await
            .expect("thread compaction"),
        ResponseBody::CompactThread(_)
    ));

    let mut events = kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .expect("subscribe");
    let prompt = kernel
        .sessions
        .send_turn(&caller, session, TurnInput::text("hold with native events"))
        .await
        .expect("accept real prompt");
    kernel
        .sessions
        .steer(session, TurnInput::text("finish"))
        .await
        .expect("complete only the real prompt");
    tokio::time::timeout(WAIT, async {
        let mut real_prompt_ended = false;
        while let Some(Delivery::Event(event)) = events.next().await {
            if let EventBody::Session { event, .. } = &*event.body
                && event.session == session
            {
                match &event.kind {
                    EventKind::TurnEnded { turn, outcome, .. } => {
                        assert_eq!((*turn, outcome), (prompt, &TurnOutcome::Completed));
                        real_prompt_ended = true;
                    }
                    EventKind::TurnStarted {
                        turn,
                        provenance: fleet_core::event::Provenance::System,
                    } => {
                        assert!(real_prompt_ended);
                        assert_ne!(*turn, prompt);
                        return;
                    }
                    _ => {}
                }
            }
        }
        panic!("event stream ended");
    })
    .await
    .expect("fresh System turn after exact prompt settlement");
    assert!(
        kernel
            .sessions
            .get(session)
            .await
            .expect("source")
            .state
            .is_busy()
    );
    assert_eq!(kernel.broker.tree_stats(session), holds_one);
    kernel.shutdown().await;
}

struct Rig {
    kernel: Arc<Kernel>,
    home: tempfile::TempDir,
    /// The fake driver, to read what each open resumed.
    driver: Arc<FakeDriver>,
}

impl Rig {
    async fn new() -> Self {
        let home = tempfile::tempdir().expect("home");
        let driver = Arc::new(FakeDriver::new(FakeConfig::default()).recording());
        let kernel = fleet_daemon::test_support::open(
            Paths::new(home.path()),
            DaemonConfig::default(),
            DriverRegistry::new().with(Arc::clone(&driver) as _),
            Supervisor::new(),
        )
        .await
        .expect("kernel");
        Self {
            kernel,
            home,
            driver,
        }
    }

    fn request(&self, agent: Option<&str>) -> CreateSession {
        CreateSession {
            labels: fleet_core::session_labels::SessionLabels::default(),
            select: None,
            harness: HarnessRef {
                kind: HarnessKind::Fake,
                agent: agent.map(Into::into),
            },
            worktree: None,
            cwd: Some(self.home.path().to_owned()),
            model: None,
            reasoning_effort: None,
            permission_mode: Some(PermissionMode::Ask),
            endpoint: None,
            title: None,
            no_endpoint: false,
            plugins: None,
            disabled_skills: Vec::new(),
            initial_prompt: None,
            speed: None,
            mcp_servers: None,
        }
    }

    async fn session(&self, agent: Option<&str>) -> Session {
        self.kernel
            .sessions
            .create(&RequestCtx::internal(), self.request(agent))
            .await
            .expect("session")
    }

    async fn compact(
        &self,
        id: SessionId,
        instructions: Option<&str>,
        confirm: bool,
    ) -> Result<(TurnId, bool), ServiceError> {
        let answer = tokio::time::timeout(
            WAIT,
            self.kernel.handle(
                &RequestCtx::internal(),
                RequestBody::CompactSession {
                    id,
                    instructions: instructions.map(Into::into),
                    confirm,
                    observe: false,
                },
            ),
        )
        .await
        .expect("compact_session answers")?;
        match answer {
            ResponseBody::CompactStarted {
                turn,
                queued,
                own_session,
            } => {
                assert!(!own_session, "the person is no session's agent");
                Ok((turn, queued))
            }
            other => panic!("unexpected answer {other:?}"),
        }
    }

    async fn send(&self, id: SessionId, text: &str) -> TurnId {
        self.kernel
            .sessions
            .send_turn(&RequestCtx::internal(), id, TurnInput::text(text))
            .await
            .expect("turn accepted")
    }

    /// Waits until `turn` is the session's last ended turn and it is idle.
    async fn ended(&self, id: SessionId, turn: TurnId) -> Session {
        tokio::time::timeout(WAIT, async {
            loop {
                let row = self.kernel.sessions.get(id).await.expect("session");
                if row.state == SessionState::Idle
                    && row.last_turn.as_ref().is_some_and(|last| last.turn == turn)
                {
                    return row;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the turn ends")
    }

    async fn abandoned(&self, id: SessionId) -> (TurnId, Session) {
        let (idle, release) = self.kernel.sessions.turn_idle_pause().arm(id);
        let turn = self.send(id, "hello !abandon").await;
        tokio::time::timeout(WAIT, idle)
            .await
            .expect("the local end reaches idle")
            .expect("the pause is armed");
        let row = self.kernel.sessions.get(id).await.expect("session");
        assert_eq!(row.state, SessionState::Idle);
        assert_eq!(row.last_turn.as_ref().map(|last| last.turn), Some(turn));
        let record = self
            .kernel
            .deps
            .store
            .read(move |conn| fleet_store::turns::get(conn, id, turn))
            .await
            .expect("read the turn")
            .expect("the local end is durable");
        assert_eq!(record.native_end, Some(fleet_store::NativeTurnEnd::Local));
        release.send(()).expect("release the actor");
        (turn, row)
    }

    fn subscribe(&self) -> Subscription {
        self.kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .expect("subscribe")
    }
}

/// What a session's events showed up to the end of the compaction `turn`.
#[derive(Debug, Default)]
struct Observed {
    /// The compaction notice of `turn` (an info notice is an event only, not
    /// a transcript item).
    compaction: Option<Compaction>,
    /// The turns that ended before `turn` started, in order.
    ended_before: Vec<TurnId>,
    /// How `turn` ended.
    outcome: Option<TurnOutcome>,
    /// A `compact_skipped` notice was sent.
    skipped: bool,
}

/// Reads `sub` until `turn` of `session` ends.
async fn observe(sub: &mut Subscription, session: SessionId, turn: TurnId) -> Observed {
    let mut seen = Observed::default();
    let mut started = false;
    tokio::time::timeout(WAIT, async {
        loop {
            let Some(Delivery::Event(event)) = sub.next().await else {
                continue;
            };
            let EventBody::Session { event, .. } = &*event.body else {
                continue;
            };
            if event.session != session {
                continue;
            }
            match &event.kind {
                EventKind::TurnStarted { turn: t, .. } if *t == turn => started = true,
                EventKind::TurnEnded {
                    turn: t, outcome, ..
                } if *t == turn => {
                    seen.outcome = Some(outcome.clone());
                    return;
                }
                EventKind::Notice { notice } if notice.code == "compact_skipped" => {
                    seen.skipped = true;
                }
                EventKind::TurnEnded { turn: t, .. } if !started => seen.ended_before.push(*t),
                EventKind::Notice { notice } if started && notice.compaction.is_some() => {
                    seen.compaction = notice.compaction;
                }
                _ => {}
            }
        }
    })
    .await
    .expect("the compaction turn ends");
    seen
}

#[tokio::test]
async fn an_idle_session_compacts_as_a_turn_with_the_harness_counts() {
    let rig = Rig::new().await;
    let session = rig.session(None).await;
    let first = rig.send(session.id, "hello").await;
    rig.ended(session.id, first).await;

    let mut sub = rig.subscribe();
    let (turn, queued) = rig
        .compact(session.id, None, false)
        .await
        .expect("compacts");
    assert!(!queued);
    let seen = observe(&mut sub, session.id, turn).await;
    let row = rig.ended(session.id, turn).await;
    assert_eq!(row.id, session.id, "the same session");
    assert_eq!(row.native.id, session.native.id, "the same native session");
    // The compaction ran in the process that was open: no reopen (the
    // fake would give a reopen the same id, so the id alone proves
    // nothing).
    assert_eq!(
        rig.driver.resume_refs(session.id),
        vec![None],
        "one open, the create"
    );
    assert_eq!(
        seen.compaction,
        Some(Compaction {
            trigger: CompactTrigger::Manual,
            tokens_before: Some(12_000),
            tokens_after: Some(1_500),
        })
    );

    // Instructions reach the harness (the fake adds their length).
    let mut sub = rig.subscribe();
    let (turn, _) = rig
        .compact(session.id, Some("keep the plan"), false)
        .await
        .expect("compacts with instructions");
    let seen = observe(&mut sub, session.id, turn).await;
    assert_eq!(seen.compaction.and_then(|c| c.tokens_after), Some(1_513));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_compaction_waits_for_the_running_turn_and_runs_next() {
    let rig = Rig::new().await;
    let session = rig.session(Some(BUSY)).await;
    let mut sub = rig.subscribe();
    let running = rig.send(session.id, "a long turn").await;

    let (turn, queued) = rig.compact(session.id, None, false).await.expect("queued");
    assert!(queued, "a compaction asked for mid-turn waits");
    let again = rig
        .compact(session.id, None, false)
        .await
        .expect_err("one compaction at a time");
    assert_eq!(again.code, ErrorCode::Conflict, "{again}");
    assert!(again.message.contains("already queued"), "{again}");

    let seen = observe(&mut sub, session.id, turn).await;
    // The running turn ended first, then the compaction ran.
    assert_eq!(seen.ended_before, vec![running], "{seen:?}");
    assert!(seen.compaction.is_some(), "{seen:?}");
    let row = rig.ended(session.id, turn).await;
    assert_eq!(row.last_turn.map(|last| last.turn), Some(turn));
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_compaction_is_refused_with_the_reason_where_it_cannot_run() {
    let rig = Rig::new().await;

    // A harness that cannot compact.
    let plain = rig.session(Some("fake:compact=0")).await;
    let error = rig
        .compact(plain.id, None, false)
        .await
        .expect_err("refused");
    assert_eq!(error.code, ErrorCode::Unsupported, "{error}");
    assert!(error.message.contains("cannot compact"), "{error}");

    // A delegate: its parent's delegation would take the compaction's end.
    let parent = rig.session(None).await;
    let child = rig
        .kernel
        .sessions
        .create_child(&RequestCtx::internal(), parent.id, rig.request(None))
        .await
        .expect("delegate");
    let error = rig
        .compact(child.id, None, false)
        .await
        .expect_err("refused");
    assert_eq!(error.code, ErrorCode::Conflict, "{error}");
    assert!(error.message.contains("delegate"), "{error}");

    // Instructions over the limit.
    let long = "x".repeat(2_001);
    let error = rig
        .compact(parent.id, Some(&long), false)
        .await
        .expect_err("refused");
    assert_eq!(error.code, ErrorCode::InvalidRequest, "{error}");

    // A parked session has no live harness to compact.
    let first = rig.send(parent.id, "hello").await;
    rig.ended(parent.id, first).await;
    rig.kernel.sessions.park(parent.id).await.expect("park");
    let error = rig
        .compact(parent.id, None, false)
        .await
        .expect_err("refused");
    assert_eq!(error.code, ErrorCode::Conflict, "{error}");
    assert!(error.message.contains("parked"), "{error}");

    // A closed tab, stopped: the reason names the tab, not `resume`, which
    // refuses a closed tab (test plan C6).
    rig.kernel
        .sessions
        .update(parent.id, None, Some(true), None)
        .await
        .expect("close the tab");
    let error = rig
        .compact(parent.id, None, false)
        .await
        .expect_err("refused");
    assert_eq!(error.code, ErrorCode::Conflict, "{error}");
    assert!(error.message.contains("closed (hidden)"), "{error}");

    // An unknown session.
    let error = rig
        .compact(SessionId::new(), None, false)
        .await
        .expect_err("refused");
    assert_eq!(error.code, ErrorCode::NotFound, "{error}");
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn a_pending_plan_needs_confirm_and_stays_pending() {
    let rig = Rig::new().await;
    let session = rig.session(Some("fake:plan=1")).await;
    let plan = rig
        .send(session.id, "plan it\n!plan \"# Compact contract\"")
        .await;
    rig.ended(session.id, plan).await;
    tokio::time::timeout(WAIT, async {
        while rig
            .kernel
            .sessions
            .detail(session.id)
            .await
            .expect("detail")
            .pending_approvals
            .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the plan is pending");

    let error = rig
        .compact(session.id, None, false)
        .await
        .expect_err("refused without confirm");
    assert_eq!(error.code, ErrorCode::Conflict, "{error}");
    assert!(error.message.contains("--confirm"), "{error}");

    let (turn, _) = rig
        .compact(session.id, None, true)
        .await
        .expect("compacts with confirm");
    rig.ended(session.id, turn).await;
    let detail = rig
        .kernel
        .sessions
        .detail(session.id)
        .await
        .expect("detail");
    assert_eq!(detail.pending_approvals.len(), 1, "the plan stays pending");
    rig.kernel.shutdown().await;
}

/// A queued compaction that never starts still ends its turn, `Failed` with
/// the reason, after a `compact_skipped` notice,
/// so whoever follows the turn (`--wait`, `fleet_session_wait`) is released.
#[tokio::test]
async fn a_queued_compaction_that_cannot_start_ends_its_turn_failed() {
    let rig = Rig::new().await;

    // The session stops before the running turn ends.
    let session = rig.session(Some(BUSY)).await;
    let mut sub = rig.subscribe();
    rig.send(session.id, "a long turn").await;
    let (turn, queued) = rig.compact(session.id, None, false).await.expect("queued");
    assert!(queued);
    rig.kernel.sessions.stop(session.id).await.expect("stop");
    let seen = observe(&mut sub, session.id, turn).await;
    assert!(seen.skipped, "{seen:?}");
    assert!(
        matches!(&seen.outcome, Some(TurnOutcome::Failed { message, .. }) if message.contains("stopped")),
        "{seen:?}"
    );

    // The running turn ends with a proposed plan, and the compaction was
    // asked for without `confirm`.
    let session = rig
        .session(Some("fake:plan=1,chunks=8,interval_ms=250"))
        .await;
    let mut sub = rig.subscribe();
    rig.send(session.id, "plan it\n!plan \"# Skip contract\"")
        .await;
    let (turn, queued) = rig.compact(session.id, None, false).await.expect("queued");
    assert!(queued);
    let seen = observe(&mut sub, session.id, turn).await;
    assert!(seen.skipped, "{seen:?}");
    assert!(
        matches!(&seen.outcome, Some(TurnOutcome::Failed { message, .. }) if message.contains("--confirm")),
        "{seen:?}"
    );
    rig.kernel.shutdown().await;
}

/// A pending model change that needs a restart does not refuse a compaction
/// (no `Reopen` from a compaction); the change stays
/// pending and applies at the next real turn.
#[tokio::test]
async fn a_pending_restart_change_does_not_block_a_compaction() {
    let rig = Rig::new().await;
    let session = rig.session(Some("fake:restart_settings=1")).await;
    let first = rig.send(session.id, "hello").await;
    rig.ended(session.id, first).await;
    rig.kernel
        .sessions
        .update_settings(
            session.id,
            fleet_core::Change::Set("fake-deep".into()),
            fleet_core::Change::Keep,
            None,
            None,
        )
        .await
        .expect("a model change is accepted while idle");

    let mut sub = rig.subscribe();
    let (turn, queued) = rig
        .compact(session.id, None, false)
        .await
        .expect("compacts with a restart-needing change pending");
    assert!(!queued);
    let seen = observe(&mut sub, session.id, turn).await;
    assert_eq!(seen.outcome, Some(TurnOutcome::Completed), "{seen:?}");

    // The change still applies, at the next real turn.
    let next = rig.send(session.id, "after").await;
    let row = rig.ended(session.id, next).await;
    assert_eq!(row.model.as_deref(), Some("fake-deep"));
    rig.kernel.shutdown().await;
}

/// The model guard (PR #173): a harness that confirms its model and effort
/// before every prompt gets the session's current choice before a
/// compaction, which then confirms it; a choice that needs a restart refuses
/// the compaction (a compaction makes no restart). Other harnesses keep the
/// rule above.
#[tokio::test]
async fn a_guarded_compaction_applies_the_current_choice_or_is_refused() {
    let rig = Rig::new().await;
    let deep = |id| {
        rig.kernel.sessions.update_settings(
            id,
            fleet_core::Change::Set("fake-deep".into()),
            fleet_core::Change::Keep,
            None,
            None,
        )
    };
    let guarded = rig.session(Some("fake:confirms_settings=1")).await;
    let first = rig.send(guarded.id, "hello").await;
    rig.ended(guarded.id, first).await;
    deep(guarded.id)
        .await
        .expect("a model change is accepted while idle");
    let mut sub = rig.subscribe();
    let (turn, _) = rig
        .compact(guarded.id, None, false)
        .await
        .expect("an in-place switch is applied first");
    observe(&mut sub, guarded.id, turn).await;
    assert_eq!(
        rig.driver
            .settings_of(guarded.id)
            .and_then(|(model, _)| model)
            .as_deref(),
        Some("fake-deep"),
        "the compaction ran on the current choice"
    );
    // A reset to the agent's default needs a restart: refused.
    rig.kernel
        .sessions
        .update_settings(
            guarded.id,
            fleet_core::Change::Reset,
            fleet_core::Change::Keep,
            None,
            None,
        )
        .await
        .expect("a reset is accepted while idle");
    let refused = rig
        .compact(guarded.id, None, false)
        .await
        .expect_err("a reset cannot be confirmed by a compaction");
    assert_eq!(refused.code, ErrorCode::Conflict, "{refused}");

    // A harness that cannot switch in place: refused too.
    let restart = rig
        .session(Some("fake:confirms_settings=1,restart_settings=1"))
        .await;
    let first = rig.send(restart.id, "hello").await;
    rig.ended(restart.id, first).await;
    deep(restart.id)
        .await
        .expect("a model change is accepted while idle");
    let refused = rig
        .compact(restart.id, None, false)
        .await
        .expect_err("a restart-needing choice cannot be confirmed by a compaction");
    assert_eq!(refused.code, ErrorCode::Conflict, "{refused}");
    assert!(refused.message.contains("needs a restart"), "{refused}");
    rig.kernel.shutdown().await;
}

/// The model-reset path of a guarded harness (PR #173): the restart after a
/// reset of the model resumes with no model (never the catalog default), so
/// the harness refuses every prompt until the person names one. Another
/// harness gets the catalog default, as before.
#[tokio::test]
async fn a_guarded_model_reset_resumes_with_no_model() {
    let rig = Rig::new().await;
    let set = |id, change| {
        rig.kernel
            .sessions
            .update_settings(id, change, fleet_core::Change::Keep, None, None)
    };
    let mut resumed = Vec::new();
    for agent in [
        "fake:keeps_settings=1,confirms_settings=1",
        "fake:keeps_settings=1",
    ] {
        let session = rig.session(Some(agent)).await;
        set(session.id, fleet_core::Change::Set("fake-deep".into()))
            .await
            .expect("set");
        let first = rig.send(session.id, "hello").await;
        rig.ended(session.id, first).await;
        set(session.id, fleet_core::Change::Reset)
            .await
            .expect("reset");
        // The reset needs a restart: the send resumes the session.
        let next = rig.send(session.id, "after").await;
        rig.ended(session.id, next).await;
        assert_eq!(rig.driver.resume_refs(session.id).len(), 2, "{agent}");
        resumed.push(
            rig.driver
                .settings_of(session.id)
                .and_then(|(model, _)| model),
        );
    }
    assert_eq!(
        resumed,
        [None, Some("fake-fast".into())],
        "guarded: no model; other: the catalog default"
    );
    rig.kernel.shutdown().await;
}

/// When the restart a guarded harness needs is blocked, the send is refused
/// with the reason (nothing runs on a model the row no longer names).
#[tokio::test]
async fn a_blocked_restart_refuses_the_send_of_a_guarded_session() {
    let rig = Rig::new().await;
    let session = rig.session(Some("fake:confirms_settings=1,resume=0")).await;
    let set = |change| {
        rig.kernel.sessions.update_settings(
            session.id,
            change,
            fleet_core::Change::Keep,
            None,
            None,
        )
    };
    set(fleet_core::Change::Set("fake-deep".into()))
        .await
        .expect("set");
    let first = rig.send(session.id, "hello").await;
    rig.ended(session.id, first).await;
    set(fleet_core::Change::Reset).await.expect("reset");
    let refused = rig
        .kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("after"),
        )
        .await
        .expect_err("the restart is blocked: refused, not run on the old model");
    assert_eq!(refused.code, ErrorCode::Conflict, "{refused}");
    assert!(
        refused.message.contains("cannot be resumed"),
        "the reason is named: {refused}"
    );
    rig.kernel.shutdown().await;
}

/// Waits until `session` has a pending approval.
async fn approval_pending(rig: &Rig, session: SessionId) {
    tokio::time::timeout(WAIT, async {
        while rig
            .kernel
            .sessions
            .detail(session)
            .await
            .expect("detail")
            .pending_approvals
            .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("an approval is pending");
}

/// Review finding (should fix): a compaction asked for while a blocking
/// approval is already pending is refused at once without `confirm`, not
/// queued and skipped later.
#[tokio::test]
async fn a_pending_approval_refuses_a_compaction_before_it_is_queued() {
    let rig = Rig::new().await;
    let session = rig.session(Some("fake:tools=1,approval=1")).await;
    rig.send(session.id, "use a tool").await;
    approval_pending(&rig, session.id).await;
    let error = rig
        .compact(session.id, None, false)
        .await
        .expect_err("refused before it is queued");
    assert_eq!(error.code, ErrorCode::Conflict, "{error}");
    assert!(error.message.contains("--confirm"), "{error}");
    let (_, queued) = rig
        .compact(session.id, None, true)
        .await
        .expect("queued with confirm");
    assert!(queued);
    rig.kernel.shutdown().await;
}

/// Review finding (Opus F1): a steer into a running compaction is refused
/// with the reason; the compaction itself goes on and completes.
#[tokio::test]
async fn a_steer_into_a_running_compaction_is_refused() {
    let rig = Rig::new().await;
    let session = rig
        .session(Some("fake:steer=1,compact_ms=1500,preflight_compact=1"))
        .await;
    let first = rig.send(session.id, "hello").await;
    rig.ended(session.id, first).await;
    let mut sub = rig.subscribe();
    let (turn, queued) = rig
        .compact(session.id, None, false)
        .await
        .expect("compacts");
    assert!(!queued);
    let error = rig
        .kernel
        .sessions
        .steer(session.id, TurnInput::text("more"))
        .await
        .expect_err("a steer into the compaction is refused");
    assert_eq!(error.code, ErrorCode::Conflict, "{error}");
    assert!(error.message.contains("compacting"), "{error}");
    let error = rig
        .kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("/compact"),
            SendOptions {
                if_state: None,
                steer: true,
            },
            None,
        )
        .await
        .expect_err("a compacting conflict takes precedence over compact preflight");
    assert_eq!(error.code, ErrorCode::Conflict, "{error}");
    assert!(error.message.contains("compacting"), "{error}");
    let seen = observe(&mut sub, session.id, turn).await;
    assert_eq!(seen.outcome, Some(TurnOutcome::Completed), "{seen:?}");
    // Once it ended, the session takes messages again.
    let next = rig.send(session.id, "after").await;
    rig.ended(session.id, next).await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn an_internal_broker_notice_steer_keeps_its_path_during_compaction() {
    let rig = Rig::new().await;
    let session = rig.session(Some("fake:compact_ms=1500")).await;
    let reporter = rig.session(None).await;
    let first = rig.send(session.id, "hello").await;
    rig.ended(session.id, first).await;

    let mut sub = rig.subscribe();
    let (compact_turn, queued) = rig
        .compact(session.id, None, false)
        .await
        .expect("compacts");
    assert!(!queued);

    // broker::notice::steer_notice calls this same internal entry point with
    // DelegateNotice provenance. The non-steering fake catches an accidental
    // explicit preflight, which would replace this compacting Conflict with
    // `steer_mid_turn`.
    let error = rig
        .kernel
        .sessions
        .steer_as(
            session.id,
            TurnInput::text("internal broker notice"),
            Provenance::DelegateNotice { child: reporter.id },
            Some(compact_turn),
        )
        .await
        .expect_err("an internal notice waits until compaction ends");
    assert_eq!(error.code, ErrorCode::Conflict, "{error}");
    assert!(error.message.contains("compacting"), "{error}");

    let seen = observe(&mut sub, session.id, compact_turn).await;
    assert_eq!(seen.outcome, Some(TurnOutcome::Completed), "{seen:?}");
    rig.ended(session.id, compact_turn).await;
    rig.kernel.shutdown().await;
}

#[tokio::test]
async fn send_steer_during_compaction_keeps_steer_mid_turn_on_a_nonsteering_harness() {
    let rig = Rig::new().await;
    let session = rig.session(Some("fake:compact_ms=1500")).await;
    let first = rig.send(session.id, "hello").await;
    rig.ended(session.id, first).await;

    let mut sub = rig.subscribe();
    let (compact_turn, queued) = rig
        .compact(session.id, None, false)
        .await
        .expect("compacts");
    assert!(!queued);

    let error = rig
        .kernel
        .sessions
        .send_turn_with_options(
            &RequestCtx::internal(),
            session.id,
            TurnInput::text("more"),
            SendOptions {
                if_state: None,
                steer: true,
            },
            None,
        )
        .await
        .expect_err("a nonsteering harness refuses the steer");
    assert_eq!(error.code, ErrorCode::Unsupported, "{error}");
    assert_eq!(error.unsupported_feature.as_deref(), Some("steer_mid_turn"));

    let seen = observe(&mut sub, session.id, compact_turn).await;
    assert_eq!(seen.outcome, Some(TurnOutcome::Completed), "{seen:?}");
    rig.ended(session.id, compact_turn).await;
    rig.kernel.shutdown().await;
}

/// Forks `source` in a task of its own.
fn spawn_fork(
    rig: &Rig,
    source: SessionId,
) -> tokio::task::JoinHandle<Result<Session, ServiceError>> {
    let kernel = Arc::clone(&rig.kernel);
    tokio::spawn(async move { kernel.sessions.fork(&RequestCtx::internal(), source).await })
}

/// Review finding must-fix 2, compaction first: a fork that reaches its
/// source while a compaction of it is dispatched is refused, so it never
/// copies a conversation being rewritten. After the compaction it forks.
#[tokio::test]
async fn a_fork_is_refused_while_its_source_compacts() {
    let rig = Rig::new().await;
    let session = rig.session(None).await;
    let first = rig.send(session.id, "hello").await;
    rig.ended(session.id, first).await;
    let mut events = rig.subscribe();

    // The compaction holds its session and stops right before the harness
    // is asked; the row still reads `Idle`.
    let (reached, release) = rig.kernel.sessions.dispatch_pause().arm(session.id);
    let compacting = {
        let kernel = Arc::clone(&rig.kernel);
        let id = session.id;
        tokio::spawn(async move {
            kernel
                .handle(
                    &RequestCtx::internal(),
                    RequestBody::CompactSession {
                        id,
                        instructions: None,
                        confirm: false,
                        observe: false,
                    },
                )
                .await
        })
    };
    tokio::time::timeout(WAIT, reached)
        .await
        .expect("the compaction reaches its dispatch")
        .expect("pause armed");
    let error = tokio::time::timeout(WAIT, spawn_fork(&rig, session.id))
        .await
        .expect("the fork answers")
        .expect("fork task")
        .expect_err("a fork during the compaction is refused");
    assert_eq!(error.code, ErrorCode::Conflict, "{error}");
    assert!(error.message.contains("compacting"), "{error}");

    let _ = release.send(());
    let answer = tokio::time::timeout(WAIT, compacting)
        .await
        .expect("compact answers")
        .expect("compact task")
        .expect("compacts");
    let ResponseBody::CompactStarted { turn, .. } = answer else {
        panic!("unexpected answer {answer:?}");
    };
    let ended = observe(&mut events, session.id, turn).await;
    assert_eq!(ended.outcome, Some(TurnOutcome::Completed));
    let fork = tokio::time::timeout(WAIT, spawn_fork(&rig, session.id))
        .await
        .expect("the fork answers")
        .expect("fork task")
        .expect("forks once the compaction ended");
    assert_eq!(fork.last_turn.map(|last| last.turn), Some(turn));
    rig.kernel.shutdown().await;
}

/// Review finding must-fix 2, fork first: a compaction asked for while a
/// fork holds its source (before the native fork) is refused; once the fork
/// is open the session compacts.
#[tokio::test]
async fn a_compaction_is_refused_while_a_fork_of_the_session_starts() {
    let rig = Rig::new().await;
    let session = rig.session(None).await;
    let mut events = rig.subscribe();
    let first = rig.send(session.id, "hello").await;
    observe(&mut events, session.id, first).await;

    let (reached, release) = rig.kernel.sessions.fork_held_pause().arm(session.id);
    let forking = spawn_fork(&rig, session.id);
    tokio::time::timeout(WAIT, reached)
        .await
        .expect("the fork holds its source")
        .expect("pause armed");
    let error = rig
        .compact(session.id, None, false)
        .await
        .expect_err("a compaction during the fork is refused");
    assert_eq!(error.code, ErrorCode::Conflict, "{error}");
    assert!(error.message.contains("fork"), "{error}");

    let _ = release.send(());
    let fork = tokio::time::timeout(WAIT, forking)
        .await
        .expect("the fork answers")
        .expect("fork task")
        .expect("forks");
    assert_eq!(fork.last_turn.map(|last| last.turn), Some(first));
    let (turn, _) = rig
        .compact(session.id, None, false)
        .await
        .expect("compacts once the fork is open");
    rig.ended(session.id, turn).await;
    rig.kernel.shutdown().await;
}

/// Review finding must-fix 2, the row refresh: a compaction that runs and
/// ends while a fork waits after admission is the fork's last turn, because
/// the fork reads the source row again under its hold (it copies the
/// compacted transcript, so the old last turn would not match it).
#[tokio::test]
async fn a_fork_reads_its_source_again_after_a_compaction_ended_meanwhile() {
    let rig = Rig::new().await;
    let session = rig.session(None).await;
    let mut events = rig.subscribe();
    let first = rig.send(session.id, "hello").await;
    observe(&mut events, session.id, first).await;

    let (reached, release) = rig.kernel.sessions.fork_admitted_pause().arm(session.id);
    let forking = spawn_fork(&rig, session.id);
    tokio::time::timeout(WAIT, reached)
        .await
        .expect("the fork is admitted")
        .expect("pause armed");
    let (turn, _) = rig
        .compact(session.id, None, false)
        .await
        .expect("compacts before the fork holds the source");
    observe(&mut events, session.id, turn).await;

    let _ = release.send(());
    let fork = tokio::time::timeout(WAIT, forking)
        .await
        .expect("the fork answers")
        .expect("fork task")
        .expect("forks");
    assert_eq!(fork.last_turn.map(|last| last.turn), Some(turn));
    rig.kernel.shutdown().await;
}

/// Review finding (re-check, must fix 2): the adapter ended a compaction's
/// turn itself (a deadline, a start that timed out) while the harness may
/// still run it. The session reads idle, and the compaction's hold is gone,
/// but a fork is refused until the harness resolves the compaction; once the
/// session closed (parked) the fork goes ahead.
#[tokio::test]
async fn a_fork_waits_until_an_unresolved_compaction_is_over() {
    let rig = Rig::new().await;
    let session = rig.session(Some("fake:compact_unresolved=1")).await;
    let first = rig.send(session.id, "hello").await;
    rig.ended(session.id, first).await;

    let mut sub = rig.subscribe();
    let (turn, _) = rig
        .compact(session.id, None, false)
        .await
        .expect("compacts");
    let seen = observe(&mut sub, session.id, turn).await;
    assert!(
        matches!(seen.outcome, Some(TurnOutcome::Failed { .. })),
        "{seen:?}"
    );
    rig.ended(session.id, turn).await;

    let error = tokio::time::timeout(WAIT, spawn_fork(&rig, session.id))
        .await
        .expect("the fork answers")
        .expect("fork task")
        .expect_err("a fork while the compaction may still run is refused");
    assert_eq!(error.code, ErrorCode::Conflict, "{error}");
    assert!(error.message.contains("may still run"), "{error}");

    rig.kernel.sessions.park(session.id).await.expect("park");
    let fork = tokio::time::timeout(WAIT, spawn_fork(&rig, session.id))
        .await
        .expect("the fork answers")
        .expect("fork task")
        .expect("forks once the session closed");
    assert_eq!(fork.last_turn.map(|last| last.turn), Some(turn));
    rig.kernel.shutdown().await;
}

/// Review finding (re-check, F4): pins the order of `6579e359`. The
/// compaction's hold is released before the session reads idle, so a fork
/// that starts the moment the session reads idle (the actor is held right
/// there) is not refused as "compacting".
#[tokio::test]
async fn a_fork_the_moment_a_compaction_reads_idle_is_not_refused() {
    let rig = Rig::new().await;
    let session = rig.session(None).await;
    let first = rig.send(session.id, "hello").await;
    rig.ended(session.id, first).await;

    // The compaction stops at its dispatch first: the actor is past the
    // first turn's end, so the idle pause armed next is the compaction's.
    let (dispatched, go) = rig.kernel.sessions.dispatch_pause().arm(session.id);
    // In a task: the actor may reach the pauses before it answers.
    let compacting = {
        let kernel = Arc::clone(&rig.kernel);
        let id = session.id;
        tokio::spawn(async move {
            kernel
                .handle(
                    &RequestCtx::internal(),
                    RequestBody::CompactSession {
                        id,
                        instructions: None,
                        confirm: false,
                        observe: false,
                    },
                )
                .await
        })
    };
    tokio::time::timeout(WAIT, dispatched)
        .await
        .expect("the compaction reaches its dispatch")
        .expect("pause armed");
    let id = session.id;
    let owner = rig
        .kernel
        .deps
        .store
        .read(move |conn| owner_snapshot(conn, id))
        .await
        .expect("owner read")
        .expect("compaction owner");
    assert_eq!(owner.phase, OwnerPhase::InputCommitted);
    assert!(!owner.slot_held);
    assert!(owner.key.reservation.is_none());
    let stamped = owner.turn.expect("compaction stamp");
    let journaled = rig
        .kernel
        .deps
        .store
        .read(move |conn| {
            Ok(conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM broker_delivery_owner_operations
                 WHERE session_id = ?1 AND session_incarnation = ?2
                   AND kind = 'compact_input' AND outcome = 'input_committed')",
                rusqlite::params![id.as_uuid(), owner.key.incarnation],
                |row| row.get::<_, bool>(0),
            )?)
        })
        .await
        .expect("compaction journal read");
    assert!(journaled);
    let (idle, release) = rig.kernel.sessions.turn_idle_pause().arm(session.id);
    let _ = go.send(());
    tokio::time::timeout(WAIT, idle)
        .await
        .expect("the compaction's end reads idle")
        .expect("pause armed");
    let fork = tokio::time::timeout(WAIT, spawn_fork(&rig, session.id))
        .await
        .expect("the fork answers")
        .expect("fork task")
        .expect("a fork the moment the session reads idle");
    let _ = release.send(());
    let answer = tokio::time::timeout(WAIT, compacting)
        .await
        .expect("compact answers")
        .expect("compact task")
        .expect("compacts");
    let ResponseBody::CompactStarted { turn, .. } = answer else {
        panic!("unexpected answer {answer:?}");
    };
    assert_eq!(stamped.turn, turn);
    assert_eq!(fork.last_turn.map(|last| last.turn), Some(turn));
    rig.ended(session.id, turn).await;
    rig.kernel.shutdown().await;
}

/// Every end of `turn` on `session` from `sub`, up to the end of a later
/// turn that the caller then starts: a second end of `turn` would come
/// before it (re-check 6: count every end, not only the first).
async fn ends_of(rig: &Rig, sub: &mut Subscription, session: SessionId, turn: TurnId) -> u32 {
    let marker = rig.send(session, "marker").await;
    let mut ends = 0;
    tokio::time::timeout(WAIT, async {
        loop {
            let Some(Delivery::Event(event)) = sub.next().await else {
                continue;
            };
            let EventBody::Session { event, .. } = &*event.body else {
                continue;
            };
            if event.session != session {
                continue;
            }
            match &event.kind {
                EventKind::TurnEnded { turn: t, .. } if *t == turn => ends += 1,
                EventKind::TurnEnded { turn: t, .. } if *t == marker => return,
                _ => {}
            }
        }
    })
    .await
    .expect("the marker turn ends");
    ends
}

/// Review finding (re-check 6): after the adapter ended a turn itself
/// (`!abandon` in the fake), its process may still write output for it, so
/// a compaction is refused. It works after reopening the stored conversation.
#[tokio::test]
async fn a_compaction_after_an_abandoned_turn_needs_a_restart() {
    let rig = Rig::new().await;
    let session = rig.session(None).await;
    let (_, before) = rig.abandoned(session.id).await;
    let error = rig
        .compact(session.id, None, false)
        .await
        .expect_err("refused");
    assert_eq!(error.code, ErrorCode::Conflict, "{error}");
    assert!(error.message.contains("needs a restart"), "{error}");
    assert!(error.message.contains("stop and resume"), "{error}");

    rig.kernel.sessions.stop(session.id).await.expect("stop");
    rig.kernel
        .sessions
        .resume(
            &RequestCtx::internal(),
            session.id,
            fleet_protocol::request::StopScope::Session,
        )
        .await
        .expect("resume");
    let mut sub = rig.subscribe();
    let (turn, queued) = rig
        .compact(session.id, None, false)
        .await
        .expect("compacts on the fresh process");
    assert!(!queued);
    let seen = observe(&mut sub, session.id, turn).await;
    assert_eq!(seen.outcome, Some(TurnOutcome::Completed), "{seen:?}");
    rig.ended(session.id, turn).await;
    assert_eq!(
        rig.driver.resume_refs(session.id).last(),
        Some(&Some(before.native.clone())),
        "the resume opened the stored conversation"
    );
    assert_eq!(
        ends_of(&rig, &mut sub, session.id, turn).await,
        0,
        "no second end"
    );
    rig.kernel.shutdown().await;
}

/// What a session's events said about compaction `turn` (see `settled`).
#[derive(Debug, Default)]
struct Settled {
    /// `compact_skipped` notices for it.
    skipped: u32,
    /// Its `Failed` ends, and all its ends.
    failed: u32,
    ends: u32,
    /// Any of those that came before the held turn ended.
    before_held: u32,
    message: Option<String>,
}

/// Counts compaction events through an actor acknowledgement after the
/// held turn ends. The queued compaction has priority over that command.
async fn settled(
    rig: &Rig,
    sub: &mut Subscription,
    session: SessionId,
    held: TurnId,
    turn: TurnId,
) -> Settled {
    let mut seen = Settled::default();
    let named = turn.to_string();
    let mut through = None;
    tokio::time::timeout(WAIT, async {
        loop {
            let Some(Delivery::Event(event)) = sub.next().await else {
                continue;
            };
            let EventBody::Session { event, .. } = &*event.body else {
                continue;
            };
            if event.session != session {
                continue;
            }
            let about_it = match &event.kind {
                EventKind::Notice { notice }
                    if notice.code == "compact_skipped" && notice.message.contains(&named) =>
                {
                    seen.skipped += 1;
                    true
                }
                EventKind::TurnEnded {
                    turn: t, outcome, ..
                } if *t == turn => {
                    seen.ends += 1;
                    if let TurnOutcome::Failed { message, .. } = outcome {
                        seen.failed += 1;
                        seen.message = Some(message.clone());
                    }
                    if seen.ends == 1 {
                        assert_eq!(rig.driver.needs_fresh(session), Some(true));
                        rig.kernel.sessions.stop(session).await.expect("stop");
                    }
                    true
                }
                EventKind::TurnEnded { turn: t, .. } if *t == held => {
                    let snapshot = rig
                        .kernel
                        .sessions
                        .open_snapshot(session, 0, false)
                        .await
                        .expect("actor acknowledges the end");
                    assert_eq!(snapshot.session.state, SessionState::Idle);
                    assert!(
                        snapshot.event_seq > event.seq,
                        "the actor processed the queued compaction"
                    );
                    through = Some(snapshot.event_seq);
                    false
                }
                _ => false,
            };
            // Before the held turn ended, nothing about the compaction may
            // come: it waits for that turn.
            if about_it && through.is_none() {
                seen.before_held += 1;
            }
            if through.is_some_and(|seq| event.seq >= seq) {
                return;
            }
        }
    })
    .await
    .expect("the event stream reaches the actor's acknowledgement");
    seen
}

/// Review finding (re-checks 7 and 8): a compaction queued behind a clean
/// turn (held in a wait until it is steered) finds, when that turn ends, a
/// process the turn left in need of a fresh one; it is skipped with the
/// reason: exactly one `compact_skipped` notice and one `Failed` end, after
/// the held turn's end.
#[tokio::test]
async fn a_queued_compaction_after_an_abandoned_turn_is_skipped_once() {
    let rig = Rig::new().await;
    let session = rig.session(Some("fake:steer=1")).await;
    let mut sub = rig.subscribe();
    let held = rig.send(session.id, "hold\n!wait\n!abandon").await;
    let (turn, queued) = rig.compact(session.id, None, false).await.expect("queued");
    assert!(queued, "queued behind the held turn");
    assert_eq!(
        rig.driver.needs_fresh(session.id),
        Some(false),
        "the process is clean while the compaction is queued"
    );
    rig.kernel
        .sessions
        .steer(session.id, TurnInput::text("go on"))
        .await
        .expect("the held turn takes the steer and ends");
    let seen = settled(&rig, &mut sub, session.id, held, turn).await;
    assert_eq!(
        (seen.skipped, seen.failed, seen.ends, seen.before_held),
        (1, 1, 1, 0),
        "{seen:?}"
    );
    assert!(
        seen.message
            .as_deref()
            .is_some_and(|m| m.contains("needs a restart")),
        "{seen:?}"
    );
    rig.kernel.shutdown().await;
}

/// A fork of such a session is refused while its history is unsettled.
#[tokio::test]
async fn a_fork_after_an_abandoned_turn_refuses_unsettled_history() {
    let rig = Rig::new().await;
    let session = rig.session(None).await;
    let (_, before) = rig.abandoned(session.id).await;
    let error = tokio::time::timeout(WAIT, spawn_fork(&rig, session.id))
        .await
        .expect("the fork answers")
        .expect("fork task")
        .expect_err("refused");
    assert_eq!(error.code, ErrorCode::Conflict, "{error}");
    assert!(error.message.contains("unsettled history"), "{error}");
    let source = rig.kernel.sessions.get(session.id).await.expect("source");
    assert_eq!(source.state, SessionState::Idle, "{:?}", source.state);
    assert_eq!(source.last_turn, before.last_turn);
    rig.kernel.shutdown().await;
}
