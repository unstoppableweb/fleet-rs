#![allow(clippy::unwrap_used, reason = "store contract fixtures")]
use crate::common::{db_path, open, session};
use fleet_core::event::TurnOutcome;
use fleet_core::usage::TokenUsage;
use fleet_core::{Timestamp, TurnId};
use fleet_store::{Page, Store, StoreConfig, TurnRecord, WriteCmd, turns};

#[tokio::test]
async fn migration_keeps_old_turns_unknown_and_creates_a_backup() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch(include_str!("../../src/migrations/0001_init.sql"))
        .unwrap();
    conn.execute_batch(include_str!("../../src/migrations/0002_tabs.sql"))
        .unwrap();
    conn.execute_batch(include_str!("../../src/migrations/0003_delegations.sql"))
        .unwrap();
    conn.execute_batch(include_str!("../../src/migrations/0004_attach.sql"))
        .unwrap();
    conn.execute_batch(include_str!("../../src/migrations/0005_plugins.sql"))
        .unwrap();
    conn.execute_batch(include_str!(
        "../../src/migrations/0006_tab_order_index.sql"
    ))
    .unwrap();
    conn.execute_batch(include_str!(
        "../../src/migrations/0007_session_event_seq.sql"
    ))
    .unwrap();
    conn.execute_batch(include_str!("../../src/migrations/0008_item_blobs.sql"))
        .unwrap();
    conn.execute_batch(include_str!("../../src/migrations/0009_attach_git.sql"))
        .unwrap();
    conn.execute_batch(include_str!("../../src/migrations/0010_worktree_label.sql"))
        .unwrap();
    conn.execute_batch(include_str!("../../src/migrations/0011_order.sql"))
        .unwrap();
    conn.execute_batch(include_str!("../../src/migrations/0012_mcp_servers.sql"))
        .unwrap();
    conn.execute_batch(include_str!(
        "../../src/migrations/0013_session_interrupted.sql"
    ))
    .unwrap();
    conn.execute_batch(include_str!(
        "../../src/migrations/0014_scheduled_sends.sql"
    ))
    .unwrap();
    conn.execute_batch(include_str!(
        "../../src/migrations/0015_scheduled_sends_prune.sql"
    ))
    .unwrap();
    conn.execute_batch(include_str!("../../src/migrations/0016_canopy_outbox.sql"))
        .unwrap();
    conn.execute_batch(include_str!(
        "../../src/migrations/0017_worktree_groups.sql"
    ))
    .unwrap();

    let session = fleet_core::SessionId::new();
    let turn = TurnId::new();
    conn.execute("INSERT INTO turns (session_id, turn_id, started_at, ended_at, outcome) VALUES (?1, ?2, 11, 12, ?3)",
        rusqlite::params![session.as_bytes().as_slice(), turn.as_bytes().as_slice(), serde_json::to_string(&TurnOutcome::Completed).unwrap()]).unwrap();
    conn.pragma_update(None, "user_version", 17).unwrap();
    drop(conn);
    let store = Store::open(&path, StoreConfig::default()).unwrap();
    let latest = TurnId::new();
    let child = fleet_core::SessionId::new();
    store
        .write(WriteCmd::UpsertTurn(TurnRecord {
            session,
            turn: latest,
            started_at: Timestamp(1),
            ended_at: Some(Timestamp(2)),
            outcome: Some(TurnOutcome::Completed),
            token_usage: None,
            native_end: Some(fleet_store::NativeTurnEnd::Native {
                conversation: None,
                fork_point: Some("synthetic-point".into()),
            }),
        }))
        .await
        .unwrap();
    assert!(
        !store
            .read(move |conn| turns::is_latest_ended(conn, session, latest))
            .await
            .unwrap()
    );
    assert!(
        matches!(store.prepare_transcript_copy(session, child, Some(latest), None).await,
        Err(fleet_store::StoreError::Refused(reason)) if reason.contains("legacy turn"))
    );
    assert!(
        !store
            .read(move |conn| turns::any(conn, child))
            .await
            .unwrap()
    );
    let copy = store
        .prepare_transcript_copy(session, child, None, None)
        .await
        .unwrap();
    store.write(copy).await.unwrap();
    assert!(
        store
            .read(move |conn| turns::get(conn, child, turn))
            .await
            .unwrap()
            .is_some()
    );
    store
        .read_blocking(move |conn| {
            let count: u32 = conn.query_row(
                "SELECT count(*) FROM pragma_table_info('turns') WHERE name = 'token_usage'",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(count, 1);
            let row = turns::get(conn, session, turn)?.unwrap();
            assert_eq!(
                (row.started_at, row.ended_at),
                (Timestamp(11), Some(Timestamp(12)))
            );
            assert!(row.token_usage.is_none());
            let (total, recorded, reported) = turns::usage_total(conn, session)?;
            assert_eq!((total.input_tokens, recorded, reported), (None, 2, 0));
            assert_eq!(
                conn.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))?,
                fleet_store::SCHEMA_VERSION
            );
            Ok(())
        })
        .unwrap();
    let backup = path
        .with_file_name("fleet.db.fleet-backup-state")
        .join(".bak-v17");
    let saved =
        rusqlite::Connection::open_with_flags(backup, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    assert_eq!(
        saved
            .pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))
            .unwrap(),
        17
    );
    assert_eq!(
        saved
            .query_row(
                "SELECT count(*) FROM turns WHERE started_at = 11 AND ended_at = 12",
                [],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
        1
    );
    assert_eq!(
        saved
            .query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "ok"
    );
}

#[tokio::test]
async fn replacement_restart_fork_paging_and_unknown_totals() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let parent = session();
    let mut child = session();
    child.parent = Some(parent.id);
    for s in [&parent, &child] {
        store
            .write(WriteCmd::UpsertSession(s.clone()))
            .await
            .unwrap();
    }
    let mut row = TurnRecord {
        native_end: None,
        session: parent.id,
        turn: TurnId::from_uuid(uuid::Uuid::from_u128(1)),
        started_at: Timestamp(1),
        ended_at: Some(Timestamp(2)),
        outcome: Some(TurnOutcome::Completed),
        token_usage: Some(Box::new(TokenUsage {
            input_tokens: Some(10),
            output_tokens: Some(4),
            cache_read_tokens: Some(8),
            cache_write_tokens: Some(0),
            reasoning_tokens: None,
            input_includes_cache: Some(false),
            output_includes_reasoning: Some(true),
            model: Some("model-a".into()),
            effort: Some("high".into()),
            context_tokens: Some(22),
            context_window: Some(100),
            models: vec![TokenUsage::default(); 2],
        })),
    };
    store
        .write(WriteCmd::UpsertTurn(row.clone()))
        .await
        .unwrap();
    row.token_usage.as_mut().unwrap().input_tokens = Some(12);
    store
        .write(WriteCmd::UpsertTurn(row.clone()))
        .await
        .unwrap();
    let id = parent.id;
    let (total, recorded, reported) = store
        .read(move |c| turns::usage_total(c, id))
        .await
        .unwrap();
    assert_eq!(
        (
            total.input_tokens,
            total.reasoning_tokens,
            recorded,
            reported
        ),
        (Some(12), None, 1, 1)
    );
    assert_eq!(total.models.len(), 0, "a total has no list of models");
    let turns = store
        .read(move |c| turns::list_usage(c, id, &Page::default()))
        .await
        .unwrap();
    assert_eq!(turns.rows[0].token_usage, row.token_usage);
    let fork = child.id;
    let copy = store
        .prepare_transcript_copy(id, fork, Some(row.turn), None)
        .await
        .unwrap();
    store.write(copy).await.unwrap();
    let inherited = store
        .read(move |c| turns::list_usage(c, fork, &Page::default()))
        .await
        .unwrap();
    assert_eq!(inherited.rows.len(), 0, "{inherited:?}");
    let (_, recorded, reported) = store
        .read(move |c| turns::usage_total(c, fork))
        .await
        .unwrap();
    assert_eq!(
        (recorded, reported),
        (0, 0),
        "fork must not inherit parent cost"
    );
    let first = row.turn;
    row.turn = TurnId::from_uuid(uuid::Uuid::from_u128(u128::MAX));
    let tokens = row.token_usage.as_mut().unwrap();
    tokens.model = Some("model-b".into());
    tokens.effort = Some("low".into());
    tokens.context_tokens = Some(1);
    tokens.context_window = Some(200);
    store
        .write(WriteCmd::UpsertTurn(row.clone()))
        .await
        .unwrap();
    let (total, recorded, reported) = store
        .read(move |c| turns::usage_total(c, id))
        .await
        .unwrap();
    assert_eq!(
        (total.input_tokens, total.output_tokens, recorded, reported),
        (Some(24), Some(8), 2, 2)
    );
    assert_eq!((total.model, total.effort), (None, None));
    assert_eq!(
        (total.context_tokens, total.context_window),
        (Some(1), Some(200))
    );
    assert_eq!(
        (total.input_includes_cache, total.output_includes_reasoning),
        (Some(false), Some(true))
    );
    row.token_usage = None;
    store.write(WriteCmd::UpsertTurn(row)).await.unwrap();
    let (total, recorded, reported) = store
        .read(move |c| turns::usage_total(c, id))
        .await
        .unwrap();
    assert_eq!((total.input_tokens, recorded, reported), (None, 2, 1));
    let page = store
        .read(move |c| turns::list(c, id, &Page::first(1)))
        .await
        .unwrap();
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0].turn, first);
    assert!(page.next.is_some());
    let mut own = store
        .read(move |c| turns::get(c, id, first))
        .await
        .unwrap()
        .unwrap();
    own.session = fork;
    own.turn = TurnId::new();
    store.write(WriteCmd::UpsertTurn(own)).await.unwrap();
    let (total, recorded, reported) = store
        .read(move |c| turns::usage_total(c, fork))
        .await
        .unwrap();
    assert_eq!((total.input_tokens, recorded, reported), (Some(12), 1, 1));
    store.close().await.unwrap();
    let store = Store::open(db_path(&dir), StoreConfig::default()).unwrap();
    let row = store
        .read(move |c| turns::get(c, id, first))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.token_usage.unwrap().input_tokens, Some(12));
}
