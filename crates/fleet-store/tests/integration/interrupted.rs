#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]

#[allow(
    dead_code,
    reason = "each test binary uses a different subset of the shared fixtures"
)]
use crate::common;

use common::{db_path, open, session};
use fleet_core::model::{Interruption, InterruptionCause};
use fleet_core::{SessionId, Timestamp};
use fleet_store::{Page, SessionFilter, Store, StoreConfig, WriteCmd, sessions};

fn interruption(at: i64) -> Interruption {
    Interruption {
        at: Timestamp(at),
        cause: InterruptionCause::Crash,
        mid_turn: true,
        cancelled_approvals: 0,
        continued: false,
        resume_error: None,
        limit: None,
    }
}

#[tokio::test]
async fn model_choice_survives_a_stale_whole_row_write() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut stale = session();
    stale.model_hold = Some(Box::new(fleet_core::model::ModelHold::new(
        "choose", None, None,
    )));
    stale.model_hold.as_mut().unwrap().chosen = true;
    store
        .write(WriteCmd::UpsertSession(stale.clone()))
        .await
        .unwrap();
    let sqlite = rusqlite::Connection::open(db_path(&dir)).unwrap();
    let version = fleet_core::RequestId::new();
    let journal = serde_json::json!({"version": version, "attempt": {"phase": "consuming", "intent": {"revision": version, "model": "picked", "reasoning_effort": null}}});
    sqlite.execute("UPDATE sessions SET data = json_set(data, '$.model_choice', json(?1), '$.model_hold.chosen', json('false'))", [journal.to_string()]).unwrap();
    stale.title = "New title".into();
    store
        .write(WriteCmd::UpsertSession(stale.clone()))
        .await
        .unwrap();
    let (title, saved, chosen): (String, Option<String>, bool) = sqlite.query_row("SELECT json_extract(data, '$.title'), json_extract(data, '$.model_choice'), json_extract(data, '$.model_hold.chosen') FROM sessions", [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).unwrap();
    assert_eq!(title, "New title");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&saved.unwrap()).unwrap(),
        journal
    );
    assert!(!chosen);

    let settled = serde_json::json!({"version": fleet_core::RequestId::new()});
    sqlite.execute("UPDATE sessions SET data = json_set(data, '$.model_choice', json(?1), '$.model_hold', NULL, '$.model', 'picked')", [settled.to_string()]).unwrap();
    store.write(WriteCmd::UpsertSession(stale)).await.unwrap();
    let (saved, hold, model): (String, Option<String>, String) = sqlite.query_row("SELECT json_extract(data, '$.model_choice'), json_extract(data, '$.model_hold'), json_extract(data, '$.model') FROM sessions", [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&saved).unwrap(),
        settled
    );
    assert_eq!(hold, None);
    assert_eq!(model, "picked");
}

#[test]
fn migration_0013_backfills_interrupted_at_and_adds_partial_index() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let mut old = session();
    old.interrupted = Some(Box::new(interruption(1_700_000_123_456)));

    {
        // Build a v12 database with a row written before interrupted_at was
        // denormalized. The row JSON already carried the interruption.
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.pragma_update(None, "foreign_keys", "OFF").unwrap();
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
        ] {
            conn.execute_batch(migration).unwrap();
        }
        conn.pragma_update(None, "user_version", 12).unwrap();
        conn.execute(
            "INSERT INTO sessions (id, parent_id, root_id, project_id, worktree_id, harness, state, \
             data, created_at, last_active_at, tab_order, hidden, event_seq) \
             VALUES (?1, NULL, ?1, NULL, NULL, 'fake', 'idle', ?2, ?3, ?3, ?3, 0, 0)",
            rusqlite::params![
                old.id.as_bytes().as_slice(),
                serde_json::to_string(&old).unwrap(),
                old.created_at.as_millis(),
            ],
        )
        .unwrap();
    }

    let store = Store::open(&path, StoreConfig::default()).unwrap();
    let (timestamp, version, index_sql) = store
        .read_blocking(|conn| {
            Ok((
                conn.query_row(
                    "SELECT interrupted_at FROM sessions WHERE id = ?1",
                    [old.id.as_bytes().as_slice()],
                    |row| row.get::<_, Option<i64>>(0),
                )?,
                conn.pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))?,
                conn.query_row(
                    "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'sessions_interrupted'",
                    [],
                    |row| row.get::<_, String>(0),
                )?,
            ))
        })
        .unwrap();

    assert_eq!(timestamp, Some(1_700_000_123_456));
    assert_eq!(version, fleet_store::SCHEMA_VERSION);
    assert!(index_sql.contains("WHERE interrupted_at IS NOT NULL"));
}

#[tokio::test]
async fn interrupted_filter_uses_and_tracks_the_indexed_timestamp() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut tracked = session();
    tracked.interrupted = Some(Box::new(interruption(123_456)));
    let ordinary = session();
    let id = tracked.id;
    store
        .write(WriteCmd::UpsertSession(tracked.clone()))
        .await
        .unwrap();
    store
        .write(WriteCmd::UpsertSession(ordinary.clone()))
        .await
        .unwrap();

    let timestamp = interrupted_at(&store, id).await;
    assert_eq!(timestamp, Some(123_456));
    assert_eq!(interrupted_ids(&store).await, [id]);
    let plan = store.read(|conn| {
        let mut query = conn.prepare("EXPLAIN QUERY PLAN SELECT data FROM sessions WHERE id > ?1 AND hidden = 0 AND interrupted_at IS NOT NULL ORDER BY id LIMIT ?2")?;
        query.query_map(rusqlite::params![[0_u8; 16].as_slice(), 100], |row| row.get::<_, String>(3))?
            .collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }).await.unwrap();
    assert!(
        plan.iter()
            .any(|step| step.contains("sessions_interrupted")),
        "{plan:?}"
    );

    let rooted = store
        .read(move |conn| {
            sessions::list(
                conn,
                &SessionFilter {
                    root: Some(id),
                    interrupted: true,
                    ..SessionFilter::default()
                },
                &Page::default(),
            )
        })
        .await
        .unwrap();
    assert_eq!(
        rooted
            .rows
            .into_iter()
            .map(|row| row.id)
            .collect::<Vec<_>>(),
        [id]
    );
    tracked.interrupted = None;
    store
        .write(WriteCmd::UpsertSession(tracked.clone()))
        .await
        .unwrap();
    assert_eq!(interrupted_at(&store, id).await, None);
    assert_eq!(interrupted_ids(&store).await, []);

    tracked.interrupted = Some(Box::new(interruption(654_321)));
    store.write(WriteCmd::UpsertSession(tracked)).await.unwrap();
    assert_eq!(interrupted_at(&store, id).await, Some(654_321));
    assert_eq!(interrupted_ids(&store).await, [id]);
}

async fn interrupted_at(store: &Store, id: SessionId) -> Option<i64> {
    store
        .read(move |conn| {
            Ok(conn.query_row(
                "SELECT interrupted_at FROM sessions WHERE id = ?1",
                [id.as_bytes().as_slice()],
                |row| row.get(0),
            )?)
        })
        .await
        .unwrap()
}

async fn interrupted_ids(store: &Store) -> Vec<SessionId> {
    store
        .read(|conn| {
            Ok(sessions::list(
                conn,
                &SessionFilter {
                    interrupted: true,
                    ..SessionFilter::default()
                },
                &Page::default(),
            )?
            .rows
            .into_iter()
            .map(|session| session.id)
            .collect())
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn active_restart_turns_are_persisted_cleared_and_removed_with_the_session() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let row = session();
    let id = row.id;
    let turn = fleet_core::TurnId::new();
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(row),
            WriteCmd::SetRestartTurn {
                session: id,
                turn: Some(turn),
            },
        ]))
        .await
        .unwrap();
    assert_eq!(
        store
            .read(move |conn| sessions::restart_turn(conn, id))
            .await
            .unwrap(),
        Some(turn)
    );
    store
        .write(WriteCmd::SetRestartTurn {
            session: id,
            turn: None,
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .read(move |conn| sessions::restart_turn(conn, id))
            .await
            .unwrap(),
        None
    );
    store
        .write(WriteCmd::SetRestartTurn {
            session: id,
            turn: Some(turn),
        })
        .await
        .unwrap();
    store.write(WriteCmd::DeleteSession(id)).await.unwrap();
    assert_eq!(
        store
            .read(move |conn| sessions::restart_turn(conn, id))
            .await
            .unwrap(),
        None
    );
}
