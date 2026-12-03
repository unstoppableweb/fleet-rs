#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]

use crate::common::{db_path, open};
use fleet_core::Timestamp;
use fleet_store::canopy_outbox::{self, CanopyOutboxRow, MAX_ROWS_PER_ORIGIN};
use fleet_store::{Store, StoreConfig, WriteCmd};

fn row(id: [u8; 16], origin: &str, account: &str, not_before: i64) -> CanopyOutboxRow {
    CanopyOutboxRow {
        id,
        origin: origin.into(),
        account: account.into(),
        turns: 2,
        rejections: 0,
        not_before: Timestamp(not_before),
        created_at: Timestamp(10),
        body: r#"{"turns":[]}"#.into(),
    }
}

fn id(last: u8) -> [u8; 16] {
    let mut id = [0; 16];
    id[15] = last;
    id
}

async fn put(store: &Store, row: CanopyOutboxRow) {
    store
        .write(WriteCmd::PutCanopyOutbox(Box::new(row)))
        .await
        .unwrap();
}

#[test]
fn migration_0016_applies_to_a_v15_database() {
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
            include_str!("../../src/migrations/0014_scheduled_sends.sql"),
            include_str!("../../src/migrations/0015_scheduled_sends_prune.sql"),
        ] {
            conn.execute_batch(migration).unwrap();
        }
        conn.pragma_update(None, "user_version", 15).unwrap();
    }

    let store = Store::open(&path, StoreConfig::default()).unwrap();
    let (version, tables) = store
        .read_blocking(|conn| {
            Ok((
                conn.pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))?,
                conn.query_row(
                    "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'canopy_outbox'",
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
async fn put_due_order_delete_and_scope_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let rows = [
        row(id(4), "origin", "account", 1),
        row(id(2), "origin", "account", 2),
        row(id(1), "origin", "account", 2),
        row(id(0), "origin", "account", 100),
        row(id(5), "origin", "other-account", 0),
        row(id(6), "other-origin", "account", 0),
    ];
    for queued in &rows {
        put(&store, queued.clone()).await;
    }

    assert_eq!(
        store
            .read(|conn| canopy_outbox::next_due(conn, "origin", "account", Timestamp(2)))
            .await
            .unwrap(),
        Some(rows[0].clone())
    );
    assert_eq!(
        store
            .read(|conn| canopy_outbox::next_wake(conn, "origin", "account"))
            .await
            .unwrap(),
        Some(Timestamp(1))
    );

    store
        .write(WriteCmd::DeleteCanopyOutbox { id: rows[0].id })
        .await
        .unwrap();
    assert_eq!(
        store
            .read(|conn| canopy_outbox::next_due(conn, "origin", "account", Timestamp(2)))
            .await
            .unwrap()
            .map(|queued| queued.id),
        Some(rows[2].id)
    );
    store
        .write(WriteCmd::DeleteCanopyOutbox { id: rows[2].id })
        .await
        .unwrap();
    assert_eq!(
        store
            .read(|conn| canopy_outbox::next_due(conn, "origin", "account", Timestamp(2)))
            .await
            .unwrap()
            .map(|queued| queued.id),
        Some(rows[1].id)
    );
    store
        .write(WriteCmd::DeleteCanopyOutbox { id: rows[1].id })
        .await
        .unwrap();
    assert_eq!(
        store
            .read(|conn| canopy_outbox::next_due(conn, "origin", "account", Timestamp(2)))
            .await
            .unwrap(),
        None,
        "a future retry must not block the fresh queue"
    );
    assert_eq!(
        store
            .read(|conn| canopy_outbox::next_due(conn, "origin", "other-account", Timestamp(2)))
            .await
            .unwrap()
            .map(|queued| queued.id),
        Some(rows[4].id)
    );
    assert_eq!(
        store
            .read(|conn| canopy_outbox::next_due(conn, "other-origin", "account", Timestamp(2)))
            .await
            .unwrap()
            .map(|queued| queued.id),
        Some(rows[5].id)
    );
    assert_eq!(
        store
            .read(|conn| canopy_outbox::next_wake(conn, "missing", "account"))
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn retry_updates_rejections_and_next_due_time() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let queued = row(id(1), "origin", "account", 10);
    put(&store, queued.clone()).await;

    store
        .write(WriteCmd::RetryCanopyOutbox {
            id: queued.id,
            rejections: 3,
            not_before: Timestamp(500),
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .read(|conn| canopy_outbox::next_due(conn, "origin", "account", Timestamp(499)))
            .await
            .unwrap(),
        None
    );
    let retried = store
        .read(|conn| canopy_outbox::next_due(conn, "origin", "account", Timestamp(500)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retried.rejections, 3);
    assert_eq!(retried.not_before, Timestamp(500));
}

#[tokio::test]
async fn clear_keeps_only_the_requested_account_for_its_origin() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    for queued in [
        row(id(1), "origin", "keep", 0),
        row(id(2), "origin", "remove", 0),
        row(id(3), "other-origin", "remove", 0),
    ] {
        put(&store, queued).await;
    }

    store
        .write(WriteCmd::ClearCanopyOutbox {
            origin: "origin".into(),
            keep_account: Some("keep".into()),
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .read(|conn| canopy_outbox::count(conn, "origin"))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .read(|conn| canopy_outbox::next_due(conn, "origin", "keep", Timestamp(0)))
            .await
            .unwrap()
            .map(|queued| queued.id),
        Some(id(1))
    );
    store
        .write(WriteCmd::ClearCanopyOutbox {
            origin: "origin".into(),
            keep_account: None,
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .read(|conn| canopy_outbox::count(conn, "origin"))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .read(|conn| canopy_outbox::next_due(conn, "other-origin", "remove", Timestamp(0)))
            .await
            .unwrap()
            .map(|queued| queued.id),
        Some(id(3))
    );
}

#[tokio::test]
async fn origin_cap_trims_oldest_ids_and_leaves_other_origins() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut commands = (0..MAX_ROWS_PER_ORIGIN + 3)
        .map(|n| {
            let mut row_id = [0; 16];
            row_id[12..].copy_from_slice(&n.to_be_bytes());
            WriteCmd::PutCanopyOutbox(Box::new(row(row_id, "origin", "account", 0)))
        })
        .collect::<Vec<_>>();
    commands.push(WriteCmd::PutCanopyOutbox(Box::new(row(
        [255; 16],
        "other-origin",
        "account",
        0,
    ))));
    store.write(WriteCmd::Batch(commands)).await.unwrap();

    assert_eq!(
        store
            .read(|conn| canopy_outbox::count(conn, "origin"))
            .await
            .unwrap(),
        u64::from(MAX_ROWS_PER_ORIGIN)
    );
    assert_eq!(
        store
            .read(|conn| canopy_outbox::count(conn, "other-origin"))
            .await
            .unwrap(),
        1
    );
    let ids = store
        .read(|conn| {
            let mut stmt =
                conn.prepare("SELECT id FROM canopy_outbox WHERE origin = 'origin' ORDER BY id")?;
            let rows = stmt.query_map([], |row| row.get::<_, Vec<u8>>(0))?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
        .unwrap();
    assert_eq!(ids.len(), usize::try_from(MAX_ROWS_PER_ORIGIN).unwrap());
    assert!(
        ids.iter()
            .all(|value| { u32::from_be_bytes(value[12..16].try_into().unwrap()) >= 3 })
    );
}

#[tokio::test]
async fn body_must_be_valid_json() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut invalid = row(id(1), "origin", "account", 0);
    invalid.body = "not json".into();

    assert!(
        store
            .write(WriteCmd::PutCanopyOutbox(Box::new(invalid)))
            .await
            .is_err()
    );
}
