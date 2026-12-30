#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]

use crate::common::{db_path, open, session};
use fleet_core::event::TurnInput;
use fleet_core::model::{
    Interruption, InterruptionCause, SendOptions, UsageLimitKind, UsageLimitStop,
};
use fleet_core::scheduled::{ScheduledBy, ScheduledSend, ScheduledState};
use fleet_core::{ScheduledSendId, SessionId, Timestamp};
use fleet_store::scheduled::{self, ScheduledFilter};
use fleet_store::{Page, Store, StoreConfig, WriteCmd};

fn send(session: SessionId, due: i64, state: ScheduledState, updated: i64) -> ScheduledSend {
    ScheduledSend {
        id: ScheduledSendId::new(),
        session,
        project: None,
        input: TurnInput::text("later"),
        options: SendOptions::default(),
        due_at: Timestamp(due),
        every_s: None,
        last_occurrence: None,
        created_by: ScheduledBy::Client {
            client: "fleet".into(),
        },
        state,
        turn: None,
        error: None,
        created_at: Timestamp(0),
        updated_at: Timestamp(updated),
        revision: 1,
        by_person: false,
        client: None,
        creator: None,
    }
}

async fn put(store: &Store, send: &ScheduledSend) {
    store
        .write(WriteCmd::PutScheduledSend(Box::new(send.clone())))
        .await
        .unwrap();
}

async fn ids(store: &Store, filter: ScheduledFilter) -> Vec<ScheduledSendId> {
    store
        .read(move |conn| scheduled::list(conn, &filter, &Page::default(), usize::MAX))
        .await
        .unwrap()
        .rows
        .into_iter()
        .map(|s| s.id)
        .collect()
}

#[test]
fn migration_0014_applies_to_a_v13_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        for migration in [
            include_str!("../../src/migrations/0001_init.sql"),
            include_str!("../../src/migrations/0002_tabs.sql"),
            include_str!("../../src/migrations/0003_delegations.sql"),
            include_str!("../../src/migrations/0004_attach.sql"),
            include_str!("../../src/migrations/0005_plugins.sql"),
            include_str!("../../src/migrations/0006_tab_order_index.sql"),
            include_str!("../../src/migrations/0007_session_event_seq.sql"),
            include_str!("../../src/migrations/0008_item_blobs.sql"),
            include_str!("../../src/migrations/0009_attach_git.sql"),
            include_str!("../../src/migrations/0010_worktree_label.sql"),
            include_str!("../../src/migrations/0011_order.sql"),
            include_str!("../../src/migrations/0012_mcp_servers.sql"),
            include_str!("../../src/migrations/0013_session_interrupted.sql"),
        ] {
            conn.execute_batch(migration).unwrap();
        }
        conn.pragma_update(None, "user_version", 13).unwrap();
    }
    let store = Store::open(&path, StoreConfig::default()).unwrap();
    let (version, tables) = store
        .read_blocking(|conn| {
            Ok((
                conn.pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))?,
                conn.query_row(
                    "SELECT count(*) FROM sqlite_master WHERE name = 'scheduled_sends'",
                    [],
                    |row| row.get::<_, u32>(0),
                )?,
            ))
        })
        .unwrap();
    assert_eq!(version, fleet_store::SCHEMA_VERSION);
    assert_eq!(tables, 1);
}

#[tokio::test]
async fn migration_keeps_recurring_receipts_open_and_unpruned() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let session = session();
    let pending = send(session.id, 10, ScheduledState::Pending, 1);
    let accepted = send(session.id, 20, ScheduledState::Sending, 1);
    let recurring = send(session.id, 30, ScheduledState::Sending, 1);
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        let mut migrations: Vec<_> =
            std::fs::read_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/src/migrations"))
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| path.extension().is_some_and(|ext| ext == "sql"))
                .collect();
        migrations.sort_unstable();
        for migration in &migrations[..33] {
            conn.execute_batch(&std::fs::read_to_string(migration).unwrap())
                .unwrap();
        }
        conn.pragma_update(None, "user_version", 33).unwrap();
        let session_id = session.id.as_bytes();
        let session_data = serde_json::to_string(&session).unwrap();
        conn.execute(
            "INSERT INTO sessions (id, root_id, harness, state, data, created_at, last_active_at) \
             VALUES (?1, ?1, 'fake', 'idle', ?2, 0, 0)",
            (session_id, session_data),
        )
        .unwrap();
        for record in [&pending, &accepted, &recurring] {
            let mut data = serde_json::to_value(record).unwrap();
            if record.state == ScheduledState::Sending {
                data["turn"] = serde_json::json!(fleet_core::TurnId::new());
                data["error"] =
                    serde_json::json!({"code": "accepted_turn_pending", "message": "accepted"});
            }
            if record.id == recurring.id {
                data["every_s"] = 60.into();
            }
            conn.execute(
                "INSERT INTO scheduled_sends (id, session_id, state, due_at, updated_at, data) \
                 VALUES (?1, ?2, json_extract(?3, '$.state'), json_extract(?3, '$.due_at'), 1, ?3)",
                (record.id.as_bytes(), session_id, data.to_string()),
            )
            .unwrap();
        }
    }
    let store = open(&dir);
    let conn = Store::open_read_only(&path).unwrap().unwrap();
    let version_query = "SELECT user_version FROM pragma_user_version";
    let version: u32 = conn.query_row(version_query, [], |row| row.get(0)).unwrap();
    assert!(version >= 34, "migration 34 did not run (schema {version})");
    let prune = include_str!("../../src/queries/prune_scheduled_sends.sql");
    let mut explain = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {prune}"))
        .unwrap();
    let plan = explain
        .query_map([2], |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert!(
        plan.iter()
            .any(|step| step.contains("scheduled_sends_final")),
        "pruning did not use the final index: {plan:?}"
    );
    let before_prune = ids(&store, ScheduledFilter::default()).await;
    assert!(before_prune.contains(&accepted.id));
    let startup = store.read(scheduled::open).await.unwrap();
    let startup_ids = startup.0.iter().map(|record| record.id).collect::<Vec<_>>();
    store
        .write(WriteCmd::PruneScheduledSends {
            before: Timestamp(2),
        })
        .await
        .unwrap();
    let retained_ids = ids(&store, ScheduledFilter::default()).await;
    let expected = vec![pending.id, recurring.id];
    assert_eq!(
        (startup_ids, retained_ids),
        (expected.clone(), expected),
        "startup and post-prune ids must both retain the recurring receipt",
    );
}

#[tokio::test]
async fn records_round_trip_page_by_due_time_and_go_with_their_session() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let (a, b) = (session(), session());
    for s in [&a, &b] {
        store
            .write(WriteCmd::UpsertSession(s.clone()))
            .await
            .unwrap();
    }
    let late = send(a.id, 300, ScheduledState::Pending, 0);
    let early = send(b.id, 100, ScheduledState::Sending, 0);
    let mid = send(a.id, 200, ScheduledState::Sent, 0);
    for s in [&late, &early, &mid] {
        put(&store, s).await;
    }

    // An upsert replaces the row and its mirrored columns.
    let mut moved = late.clone();
    moved.due_at = Timestamp(50);
    moved.revision = 2;
    put(&store, &moved).await;
    let got = store
        .read(move |conn| scheduled::get(conn, moved.id))
        .await
        .unwrap();
    assert_eq!(
        got.map(|s| (s.due_at, s.revision)),
        Some((Timestamp(50), 2))
    );

    let open = store.read(scheduled::open).await.unwrap();
    assert_eq!(
        open.0.iter().map(|s| s.id).collect::<Vec<_>>(),
        [late.id, early.id]
    );
    assert_eq!(
        ids(&store, ScheduledFilter::default()).await,
        [late.id, early.id, mid.id]
    );
    assert_eq!(
        ids(
            &store,
            ScheduledFilter {
                session: Some(a.id),
                states: vec![ScheduledState::Sent],
                stand_ins: false,
            }
        )
        .await,
        [mid.id]
    );

    // Paging resumes after the last row by (due_at, id).
    let first = store
        .read(|conn| {
            scheduled::list(
                conn,
                &ScheduledFilter::default(),
                &Page::first(2),
                usize::MAX,
            )
        })
        .await
        .unwrap();
    assert_eq!(first.rows.len(), 2);
    let next = first.next.expect("a second page");
    let second = store
        .read(move |conn| {
            scheduled::list(
                conn,
                &ScheduledFilter::default(),
                &Page::after(next, 2),
                usize::MAX,
            )
        })
        .await
        .unwrap();
    assert_eq!(
        second.rows.iter().map(|s| s.id).collect::<Vec<_>>(),
        [mid.id]
    );
    assert!(second.next.is_none());

    // A page also stops at its byte budget (one record at least), and
    // resumes after the last record it returned.
    let tight = store
        .read(|conn| scheduled::list(conn, &ScheduledFilter::default(), &Page::default(), 1))
        .await
        .unwrap();
    assert_eq!(
        tight.rows.iter().map(|s| s.id).collect::<Vec<_>>(),
        [late.id]
    );
    let after = tight.next.expect("a budget-cut page continues");
    let rest = store
        .read(move |conn| {
            scheduled::list(
                conn,
                &ScheduledFilter::default(),
                &Page::after(after, 100),
                usize::MAX,
            )
        })
        .await
        .unwrap();
    assert_eq!(
        rest.rows.iter().map(|s| s.id).collect::<Vec<_>>(),
        [early.id, mid.id]
    );

    store.write(WriteCmd::DeleteSession(a.id)).await.unwrap();
    assert_eq!(ids(&store, ScheduledFilter::default()).await, [early.id]);
}

#[test]
fn pruning_uses_its_partial_index() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let plans = store
        .read_blocking(|conn| {
            let plan = |sql: &str| -> rusqlite::Result<String> {
                let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                let rows = stmt.query_map([], |row| row.get::<_, String>(3))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
                    .map(|r| r.join("; "))
            };
            Ok(plan(
                "DELETE FROM scheduled_sends \
                 WHERE state IN ('sent', 'failed', 'outcome_unknown', 'cancelled') AND updated_at < 5 \
                   AND NOT EXISTS ( \
                     SELECT 1 FROM sessions \
                     WHERE sessions.id = scheduled_sends.session_id \
                       AND sessions.interrupted_at IS NOT NULL \
                   )",
            )?)
        })
        .unwrap();
    // The list query's own plan is checked in `fleet_store::scheduled`.
    assert!(plans.contains("scheduled_sends_final"), "{plans}");
}

#[tokio::test]
async fn pruning_removes_only_old_final_records() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let s = session();
    store
        .write(WriteCmd::UpsertSession(s.clone()))
        .await
        .unwrap();
    let old_sent = send(s.id, 1, ScheduledState::Sent, 10);
    let old_pending = send(s.id, 2, ScheduledState::Pending, 10);
    let new_failed = send(s.id, 3, ScheduledState::Failed, 1_000);
    let old_unknown = send(s.id, 4, ScheduledState::OutcomeUnknown, 10);
    for r in [&old_sent, &old_pending, &new_failed, &old_unknown] {
        put(&store, r).await;
    }
    store
        .write(WriteCmd::PruneScheduledSends {
            before: Timestamp(500),
        })
        .await
        .unwrap();
    assert_eq!(
        ids(&store, ScheduledFilter::default()).await,
        [old_pending.id, new_failed.id]
    );
}

#[tokio::test]
async fn review4_accepted_receipts_are_history_and_do_not_load_at_startup() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let session = session();
    let session_id = session.id;
    store.write(WriteCmd::UpsertSession(session)).await.unwrap();
    let receipt = |due, updated| {
        let mut record = send(session_id, due, ScheduledState::Sending, updated);
        record.turn = Some(fleet_core::TurnId::new());
        record.error = Some(fleet_core::scheduled::ScheduledError {
            code: "accepted_turn_pending".into(),
            message: "synthetic acceptance".into(),
        });
        record.created_by = ScheduledBy::UsageLimit {
            stop_at: Some(Timestamp(7)),
            attempt: 1,
            resets_at: None,
            limit_kind: UsageLimitKind::default(),
        };
        record
    };
    let old = receipt(10, 50);
    let recent = receipt(20, 1000);
    let sending = send(session_id, 30, ScheduledState::Sending, 50);
    for record in [&old, &recent, &sending] {
        put(&store, record).await;
    }
    let open = store.read(scheduled::open).await.unwrap();
    assert_eq!(
        open.0.iter().map(|send| send.id).collect::<Vec<_>>(),
        [sending.id]
    );
    assert!(
        store
            .read(move |conn| scheduled::accepted_usage_sibling(
                conn,
                session_id,
                Some(Timestamp(7)),
                None
            ))
            .await
            .unwrap()
    );
    assert!(
        !store
            .read(move |conn| scheduled::accepted_usage_sibling(
                conn,
                session_id,
                Some(Timestamp(8)),
                None
            ))
            .await
            .unwrap()
    );
    store
        .write(WriteCmd::PruneScheduledSends {
            before: Timestamp(500),
        })
        .await
        .unwrap();
    assert_eq!(
        ids(&store, ScheduledFilter::default()).await,
        [recent.id, sending.id]
    );
}

#[tokio::test]
async fn pruning_keeps_usage_retries_and_other_sends_while_interrupted() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut interrupted = session();
    let current_usage = session();
    let stop_at = Timestamp(1);
    interrupted.interrupted = Some(Box::new(Interruption {
        at: stop_at,
        cause: InterruptionCause::UsageLimit,
        mid_turn: true,
        cancelled_approvals: 0,
        continued: false,
        resume_error: None,
        limit: Some(UsageLimitStop {
            resets_at: None,
            kind: UsageLimitKind::Unknown,
            endpoint: None,
            short_retry: false,
        }),
    }));
    store
        .write(WriteCmd::UpsertSession(interrupted.clone()))
        .await
        .unwrap();
    store
        .write(WriteCmd::UpsertSession(current_usage.clone()))
        .await
        .unwrap();

    let mut retained = send(interrupted.id, 1, ScheduledState::Cancelled, 10);
    retained.created_by = ScheduledBy::UsageLimit {
        attempt: 1,
        resets_at: None,
        limit_kind: UsageLimitKind::Unknown,
        stop_at: Some(stop_at),
    };
    let mut pruned = send(current_usage.id, 2, ScheduledState::Cancelled, 10);
    pruned.created_by = ScheduledBy::UsageLimit {
        attempt: 1,
        resets_at: None,
        limit_kind: UsageLimitKind::Unknown,
        stop_at: Some(stop_at),
    };
    let old_client = send(interrupted.id, 3, ScheduledState::Cancelled, 10);
    for record in [&retained, &pruned, &old_client] {
        put(&store, record).await;
    }

    store
        .write(WriteCmd::PruneScheduledSends {
            before: Timestamp(500),
        })
        .await
        .unwrap();
    assert_eq!(
        ids(&store, ScheduledFilter::default()).await,
        [retained.id, old_client.id]
    );
}

#[tokio::test]
async fn pruning_keeps_every_record_for_any_interrupted_session() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut interrupted = session();
    interrupted.interrupted = Some(Box::new(Interruption {
        at: Timestamp(1),
        cause: InterruptionCause::Crash,
        mid_turn: false,
        cancelled_approvals: 0,
        continued: false,
        resume_error: None,
        limit: None,
    }));
    let ordinary = session();
    for row in [&interrupted, &ordinary] {
        store
            .write(WriteCmd::UpsertSession(row.clone()))
            .await
            .unwrap();
    }

    let interrupted_client = send(interrupted.id, 1, ScheduledState::Cancelled, 10);
    let ordinary_client = send(ordinary.id, 2, ScheduledState::Cancelled, 10);
    for record in [&interrupted_client, &ordinary_client] {
        put(&store, record).await;
    }

    store
        .write(WriteCmd::PruneScheduledSends {
            before: Timestamp(500),
        })
        .await
        .unwrap();

    assert_eq!(
        ids(&store, ScheduledFilter::default()).await,
        [interrupted_client.id]
    );
}

/// Who scheduled a send is recorded at creation, additively: a record with
/// `by_person` and `client` round-trips, a record from before them (no such
/// keys) reads with neither, and an older reader skips them.
#[tokio::test]
async fn the_person_and_client_that_scheduled_a_send_round_trip() {
    use fleet_core::scheduled::ScheduledClient;
    /// An older reader: a few of the fields, none of the new ones.
    #[derive(serde::Deserialize)]
    struct Older {
        id: ScheduledSendId,
        revision: u64,
    }

    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let s = session();
    store
        .write(WriteCmd::UpsertSession(s.clone()))
        .await
        .unwrap();
    let mut by_gui = send(s.id, 100, ScheduledState::Pending, 0);
    by_gui.by_person = true;
    by_gui.client = Some(ScheduledClient::Gui);
    let old = send(s.id, 200, ScheduledState::Pending, 0);
    let old_json = serde_json::to_value(&old).unwrap();
    assert!(old_json.get("by_person").is_none() && old_json.get("client").is_none());
    for s in [&by_gui, &old] {
        put(&store, s).await;
    }
    let (a, b) = (by_gui.id, old.id);
    let got = store
        .read(move |c| Ok((scheduled::get(c, a)?, scheduled::get(c, b)?)))
        .await
        .unwrap();
    assert_eq!(got, (Some(by_gui.clone()), Some(old)));

    let older: Older = serde_json::from_value(serde_json::to_value(&by_gui).unwrap()).unwrap();
    assert_eq!((older.id, older.revision), (by_gui.id, 1));
    assert_eq!(
        serde_json::to_value(&by_gui).unwrap()["client"],
        serde_json::json!("gui")
    );
}
