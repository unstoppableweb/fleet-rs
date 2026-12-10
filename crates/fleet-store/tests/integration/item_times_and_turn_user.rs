#![allow(clippy::unwrap_used, reason = "store contract fixtures")]
//! Migration 0031: item creation times and each turn's user message.
//!
//! A store from before it, with items, upgrades; its old items keep no
//! creation time, and items written after the upgrade get the time of their
//! first insert, which an update never changes.
//!
//! A turn's user message lives in the store only (`turns.user_item`): the
//! turn's prompt names it in the same transaction as its own write, first
//! wins. A failed prompt write names nothing. A turn end, an exit or a
//! dispatch recovery keeps the name because the row carries no copy to
//! rebuild. A later user item (a steer) never names a turn. A fork copies
//! the names of its turns.
//!
//! The old store is built from the migration files up to 0028: a store from
//! before this migration (the steps after 0028, this one included, run on
//! upgrade), so the test pins neither this migration's number nor the latest
//! version.

use fleet_core::event::TurnOutcome;
use fleet_core::{SessionId, Timestamp, TurnId};
use fleet_store::{Store, StoreConfig, TurnRecord, WriteCmd, codec, items, turns};
use rusqlite::{Connection, params};

use crate::common::{db_path, message_item, open, session};

/// The version of a store built by [`create_v28`].
const BEFORE: u32 = 28;

fn create_v28(path: &std::path::Path) -> Connection {
    let conn = Connection::open(path).unwrap();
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
        include_str!("../../src/migrations/0014_scheduled_sends.sql"),
        include_str!("../../src/migrations/0015_scheduled_sends_prune.sql"),
        include_str!("../../src/migrations/0016_canopy_outbox.sql"),
        include_str!("../../src/migrations/0017_worktree_groups.sql"),
        include_str!("../../src/migrations/0018_turn_token_usage.sql"),
        include_str!("../../src/migrations/0019_watches.sql"),
        include_str!("../../src/migrations/0020_acp_lifecycle.sql"),
        include_str!("../../src/migrations/0021_broker_delivery.sql"),
        include_str!("../../src/migrations/0022_turn_inputs.sql"),
        include_str!("../../src/migrations/0023_broker_reservation_ids.sql"),
        include_str!("../../src/migrations/0024_session_forks.sql"),
        include_str!("../../src/migrations/0025_dispatch_checkpoints.sql"),
        include_str!("../../src/migrations/0026_native_turn_end.sql"),
        include_str!("../../src/migrations/0027_fork_inputs.sql"),
        include_str!("../../src/migrations/0028_broker_cutover.sql"),
    ] {
        conn.execute_batch(migration).unwrap();
    }
    conn.pragma_update(None, "user_version", BEFORE).unwrap();
    conn
}

#[tokio::test]
async fn session_labels_upgrade_and_replay_in_order() {
    use serde_json::{json, to_value};

    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let old = session();
    {
        let conn = create_v28(&path);
        for migration in [
            include_str!("../../src/migrations/0029_dispatch_repair.sql"),
            include_str!("../../src/migrations/0030_acp_new_reservations.sql"),
            include_str!("../../src/migrations/0031_item_times_and_turn_user.sql"),
            include_str!("../../src/migrations/0032_pins.sql"),
        ] {
            conn.execute_batch(migration).unwrap();
        }
        conn.pragma_update(None, "user_version", 32).unwrap();
        let mut data = to_value(&old).unwrap();
        data.as_object_mut().unwrap().remove("labels");
        conn.execute(
            "INSERT INTO sessions (id, root_id, harness, state, data, created_at, last_active_at, hidden) \
             VALUES (?1, ?1, 'fake', 'idle', ?2, ?3, ?3, 0)",
            params![old.id.as_bytes(), data.to_string(), old.created_at.as_millis()],
        ).unwrap();
    }

    let store = Store::open(&path, StoreConfig::default()).unwrap();
    let old_id = old.id;
    store
        .read_blocking(move |conn| {
            let version =
                conn.pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))?;
            assert!(version > 32);
            let data: String = conn.query_row(
                "SELECT data FROM sessions WHERE id = ?1",
                [old_id.as_bytes()],
                |row| row.get(0),
            )?;
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&data).unwrap()["labels"],
                json!({})
            );
            let row = fleet_store::sessions::get(conn, old_id)?.unwrap();
            assert_eq!(to_value(row).unwrap()["labels"], json!({}));
            Ok(())
        })
        .unwrap();

    let labels = json!({"task": "repo#4", "group": "build"});
    let mut new = session();
    new.id = SessionId::new();
    new.root = new.id;
    let id = new.id;
    let at = new.created_at;
    let mut row = to_value(new).unwrap();
    row["labels"] = labels.clone();
    let row = serde_json::from_value(row).unwrap();
    let created = fleet_core::event::Item::session_created(id, at);
    store.write(WriteCmd::create_session(row)).await.unwrap();
    drop(store);

    let store = Store::open(&path, StoreConfig::default()).unwrap();
    store
        .read_blocking(move |conn| {
            let row = fleet_store::sessions::get(conn, id)?.unwrap();
            assert_eq!(row.labels.get("task"), Some("repo#4"));
            assert_eq!(to_value(row).unwrap()["labels"], labels);
            let first = items::page(conn, id, &fleet_store::Page::first(1))?;
            assert_eq!(first.rows[0].item.id, created.id);
            let second = items::page(
                conn,
                id,
                &fleet_store::Page {
                    limit: 1,
                    after: first.next,
                },
            )?;
            let item = &second.rows[0].item;
            assert!(second.next.is_none());
            assert_eq!(item.order, Some(2));
            assert!(item.created_at.is_some());
            assert_eq!(
                to_value(&item.body).unwrap(),
                json!({"type": "session_labels", "at": at, "labels": labels})
            );
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn an_older_store_upgrades_and_only_new_items_get_a_creation_time() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let s = session();
    let old = message_item("written before the migration");
    {
        let conn = create_v28(&path);
        conn.execute(
            "INSERT INTO sessions (id, root_id, harness, state, data, created_at, last_active_at, hidden) \
             VALUES (?1, ?1, 'fake', 'idle', ?2, ?3, ?3, 0)",
            params![s.id.as_bytes(), serde_json::to_string(&s).unwrap(), s.created_at.as_millis()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO items (session_id, item_id, seq, data, updated_at) VALUES (?1, ?2, 1, ?3, 7)",
            params![s.id.as_bytes(), old.id.as_bytes(), codec::encode_item(&old).unwrap()],
        )
        .unwrap();
    }

    let store = Store::open(&path, StoreConfig::default()).unwrap();
    let (old_id, sid) = (old.id, s.id);
    let row = store
        .read_blocking(move |conn| {
            // Upgraded past the old store (not pinned to the latest version).
            assert!(
                conn.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))? > BEFORE
            );
            items::get(conn, sid, old_id)
        })
        .unwrap()
        .unwrap();
    assert_eq!(
        row.item.created_at, None,
        "an old item gets no made-up time"
    );

    let new = message_item("written after the migration");
    store
        .write(WriteCmd::UpsertItem {
            session: s.id,
            item: new.clone(),
        })
        .await
        .unwrap();
    let new_id = new.id;
    let first = store
        .read_blocking(move |conn| items::get(conn, sid, new_id))
        .unwrap()
        .unwrap();
    let created = first
        .item
        .created_at
        .expect("a new item records its creation time");
    assert_eq!(created, first.updated_at);

    // Updates change neither: the old item stays timeless, the new one keeps
    // the time of its first insert.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    for item in [old.clone(), new.clone()] {
        store
            .write(WriteCmd::UpsertItem {
                session: s.id,
                item,
            })
            .await
            .unwrap();
    }
    let (old_row, new_row) = store
        .read_blocking(move |conn| {
            Ok((
                items::get(conn, sid, old_id)?.unwrap(),
                items::get(conn, sid, new_id)?.unwrap(),
            ))
        })
        .unwrap();
    assert_eq!(old_row.item.created_at, None);
    assert_eq!(new_row.item.created_at, Some(created));
}

/// A session with a started turn, and a user item of that turn.
async fn turn_with_prompt(store: &Store) -> (SessionId, TurnId, fleet_core::event::Item) {
    let s = session();
    store
        .write(WriteCmd::UpsertSession(s.clone()))
        .await
        .unwrap();
    let turn = TurnId::new();
    store
        .write(WriteCmd::UpsertTurn(started(s.id, turn)))
        .await
        .unwrap();
    let mut prompt = message_item("the prompt");
    prompt.turn = Some(turn);
    (s.id, turn, prompt)
}

fn started(session: SessionId, turn: TurnId) -> TurnRecord {
    TurnRecord {
        session,
        turn,
        started_at: Timestamp(1),
        ended_at: None,
        outcome: None,
        token_usage: None,
        native_end: None,
    }
}

fn named(store: &Store, session: SessionId, turn: TurnId) -> Option<fleet_core::ItemId> {
    store
        .read_blocking(move |conn| turns::user_item(conn, session, turn))
        .unwrap()
}

#[tokio::test]
async fn the_prompt_names_its_turn_and_the_first_name_wins() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let (sid, turn, prompt) = turn_with_prompt(&store).await;
    assert_eq!(named(&store, sid, turn), None);
    store
        .write(WriteCmd::UpsertTurnPrompt {
            session: sid,
            item: prompt.clone(),
        })
        .await
        .unwrap();
    assert_eq!(named(&store, sid, turn), Some(prompt.id));
    // Another prompt write (a later version of the item, or another item)
    // does not rename the turn.
    let mut other = message_item("not the prompt");
    other.turn = Some(turn);
    store
        .write(WriteCmd::UpsertTurnPrompt {
            session: sid,
            item: other,
        })
        .await
        .unwrap();
    assert_eq!(named(&store, sid, turn), Some(prompt.id));
}

/// The naming is part of the prompt's own transaction, so a failed
/// write names nothing; the same write retried names the turn.
#[tokio::test]
async fn a_failed_prompt_write_names_nothing_and_its_retry_names_the_turn() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let (sid, turn, prompt) = turn_with_prompt(&store).await;
    let db = Connection::open(db_path(&dir)).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_items BEFORE INSERT ON items \
         BEGIN SELECT RAISE(FAIL, 'reject item'); END;",
    )
    .unwrap();
    let failed = store
        .write(WriteCmd::UpsertTurnPrompt {
            session: sid,
            item: prompt.clone(),
        })
        .await;
    assert!(failed.is_err());
    assert_eq!(
        named(&store, sid, turn),
        None,
        "a failed write named the turn"
    );
    db.execute_batch("DROP TRIGGER reject_items;").unwrap();
    store
        .write(WriteCmd::UpsertTurnPrompt {
            session: sid,
            item: prompt.clone(),
        })
        .await
        .unwrap();
    assert_eq!(named(&store, sid, turn), Some(prompt.id));
}

/// The steer candidate: a later user item of the turn is written as a plain
/// item and never names it, also when the prompt's write failed.
#[tokio::test]
async fn a_later_user_item_never_names_the_turn() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let (sid, turn, _prompt) = turn_with_prompt(&store).await;
    let mut steer = message_item("a steering message");
    steer.turn = Some(turn);
    store
        .write(WriteCmd::UpsertItem {
            session: sid,
            item: steer,
        })
        .await
        .unwrap();
    assert_eq!(named(&store, sid, turn), None);
}

/// A turn end (live, at an exit, or written by a dispatch
/// recovery) rewrites the turn's record but keeps its name; the session row
/// holds no copy that such a rebuild could lose.
#[tokio::test]
async fn ending_the_turn_keeps_its_name() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let (sid, turn, prompt) = turn_with_prompt(&store).await;
    store
        .write(WriteCmd::UpsertTurnPrompt {
            session: sid,
            item: prompt.clone(),
        })
        .await
        .unwrap();
    for outcome in [
        TurnOutcome::Interrupted,
        TurnOutcome::Failed {
            message: "harness exited during the turn".into(),
            retryable: true,
        },
    ] {
        store
            .write(WriteCmd::UpsertTurn(TurnRecord {
                ended_at: Some(Timestamp(2)),
                outcome: Some(outcome),
                native_end: Some(fleet_store::NativeTurnEnd::Local),
                ..started(sid, turn)
            }))
            .await
            .unwrap();
        assert_eq!(named(&store, sid, turn), Some(prompt.id));
    }
}

/// The fork candidate: a fork copies its ended turns with their names.
#[tokio::test]
async fn a_fork_copies_the_names_of_its_turns() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let (sid, turn, prompt) = turn_with_prompt(&store).await;
    store
        .write(WriteCmd::UpsertTurnPrompt {
            session: sid,
            item: prompt.clone(),
        })
        .await
        .unwrap();
    store
        .write(WriteCmd::UpsertTurn(TurnRecord {
            ended_at: Some(Timestamp(2)),
            outcome: Some(TurnOutcome::Completed),
            ..started(sid, turn)
        }))
        .await
        .unwrap();
    let child = session();
    store
        .write(WriteCmd::UpsertSession(child.clone()))
        .await
        .unwrap();
    store
        .write(WriteCmd::CopyTranscript {
            from: sid,
            to: child.id,
            through: None,
        })
        .await
        .unwrap();
    assert_eq!(named(&store, child.id, turn), Some(prompt.id));
}

/// The prompt's write and its turn's naming are one unit: when the naming
/// fails, the item is not stored either (a savepoint per naming write; review
/// run 4 of #165, a security track note).
#[tokio::test]
async fn a_failed_naming_leaves_the_prompt_unwritten() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let (sid, turn, prompt) = turn_with_prompt(&store).await;
    let db = Connection::open(db_path(&dir)).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_name BEFORE UPDATE OF user_item ON turns \
         BEGIN SELECT RAISE(FAIL, 'reject name'); END;",
    )
    .unwrap();
    let failed = store
        .write(WriteCmd::UpsertTurnPrompt {
            session: sid,
            item: prompt.clone(),
        })
        .await;
    assert!(failed.is_err());
    let id = prompt.id;
    let stored = store
        .read_blocking(move |conn| items::get(conn, sid, id))
        .unwrap();
    assert!(stored.is_none(), "the prompt was stored without its name");
    assert_eq!(named(&store, sid, turn), None);
}

/// Gate item 2: the proof that an item is the prompt can come after the item
/// was stored (a harness that names its user item itself), even after the
/// turn ended. The naming-only command then names the turn, and only with an
/// item that is stored for that session and turn.
#[tokio::test]
async fn a_late_proof_names_the_stored_prompt_after_the_turn_ended() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let (sid, turn, prompt) = turn_with_prompt(&store).await;
    // Stored as a plain item: the proof had not come yet.
    store
        .write(WriteCmd::UpsertItem {
            session: sid,
            item: prompt.clone(),
        })
        .await
        .unwrap();
    store
        .write(WriteCmd::UpsertTurn(TurnRecord {
            ended_at: Some(Timestamp(2)),
            outcome: Some(TurnOutcome::Completed),
            ..started(sid, turn)
        }))
        .await
        .unwrap();
    // Never an item that is not stored, nor one of another turn.
    let other_turn = TurnId::new();
    store
        .write(WriteCmd::UpsertTurn(started(sid, other_turn)))
        .await
        .unwrap();
    for (turn, item) in [(turn, fleet_core::ItemId::new()), (other_turn, prompt.id)] {
        store
            .write(WriteCmd::NameTurn {
                session: sid,
                turn,
                item,
            })
            .await
            .unwrap();
        assert_eq!(named(&store, sid, turn), None);
    }
    store
        .write(WriteCmd::NameTurn {
            session: sid,
            turn,
            item: prompt.id,
        })
        .await
        .unwrap();
    assert_eq!(named(&store, sid, turn), Some(prompt.id));
}

/// Gate item 3: a turn row that only its end wrote (the start write failed)
/// has no recorded start, and neither naming write names it.
#[tokio::test]
async fn a_turn_without_a_recorded_start_is_never_named() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let s = session();
    store
        .write(WriteCmd::UpsertSession(s.clone()))
        .await
        .unwrap();
    let turn = TurnId::new();
    store
        .write(WriteCmd::UpsertTurn(TurnRecord {
            ended_at: Some(Timestamp(2)),
            outcome: Some(TurnOutcome::Interrupted),
            ..started(s.id, turn)
        }))
        .await
        .unwrap();
    let mut prompt = message_item("the prompt");
    prompt.turn = Some(turn);
    store
        .write(WriteCmd::UpsertTurnPrompt {
            session: s.id,
            item: prompt.clone(),
        })
        .await
        .unwrap();
    store
        .write(WriteCmd::NameTurn {
            session: s.id,
            turn,
            item: prompt.id,
        })
        .await
        .unwrap();
    assert_eq!(named(&store, s.id, turn), None);
}

/// Gate item 4, the store side: clearing the count removes it and keeps the
/// rest of the stored row.
#[tokio::test]
async fn clearing_open_questions_keeps_the_rest_of_the_row() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut s = session();
    s.open_questions = 3;
    store
        .write(WriteCmd::UpsertSession(s.clone()))
        .await
        .unwrap();
    store
        .write(WriteCmd::ClearOpenQuestions(s.id))
        .await
        .unwrap();
    let id = s.id;
    let row = store
        .read_blocking(move |conn| fleet_store::sessions::get(conn, id))
        .unwrap()
        .unwrap();
    assert_eq!(row.open_questions, 0);
    assert_eq!(row.title, s.title);
    assert_eq!(row.state, s.state);
}
