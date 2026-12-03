//! Migration 0010 (a worktree's display label): old rows, the write/read round
//! trip, and that setting a label never rewrites anything else of the row.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]

#[allow(
    dead_code,
    reason = "each test binary uses a different subset of the fixtures"
)]
use crate::common;

use common::*;
use fleet_core::model::{CreatedVia, CreationKind, Worktree, WorktreeCreation, WorktreeState};
use fleet_core::{OperationId, WorktreeId, WorktreeLabel};
use fleet_store::{Store, StoreConfig, WriteCmd, worktrees};

fn label(text: &str) -> WorktreeLabel {
    WorktreeLabel::parse(text).unwrap().unwrap()
}

/// The `label` column of a row, read straight from SQLite.
fn column(store: &Store, id: WorktreeId) -> Option<String> {
    store
        .read_blocking(move |c| {
            Ok(c.query_row(
                "SELECT label FROM worktrees WHERE id = ?1",
                [id.as_bytes().as_slice()],
                |row| row.get::<_, Option<String>>(0),
            )?)
        })
        .unwrap()
}

fn row(store: &Store, id: WorktreeId) -> Worktree {
    store
        .read_blocking(move |c| worktrees::get(c, id))
        .unwrap()
        .unwrap()
}

#[test]
fn migration_0010_leaves_old_rows_unlabelled_and_readable() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let p = project("p");
    let old = worktree(p.id);
    {
        // A database as schema v9 left it, with a worktree written by a build
        // that knew no labels (its JSON has no `label` key at all).
        let conn = rusqlite::Connection::open(&path).unwrap();
        for sql in [
            include_str!("../../src/migrations/0001_init.sql"),
            include_str!("../../src/migrations/0002_tabs.sql"),
            include_str!("../../src/migrations/0003_delegations.sql"),
            include_str!("../../src/migrations/0004_attach.sql"),
            include_str!("../../src/migrations/0005_plugins.sql"),
            include_str!("../../src/migrations/0006_tab_order_index.sql"),
            include_str!("../../src/migrations/0007_session_event_seq.sql"),
            include_str!("../../src/migrations/0008_item_blobs.sql"),
            include_str!("../../src/migrations/0009_attach_git.sql"),
        ] {
            conn.execute_batch(sql).unwrap();
        }
        conn.pragma_update(None, "user_version", 9).unwrap();
        conn.execute(
            "INSERT INTO projects (id, slug, name, data, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
            rusqlite::params![
                p.id.as_bytes().as_slice(),
                p.slug.as_str(),
                p.name.as_str(),
                serde_json::to_string(&p).unwrap(),
                p.created_at.as_millis()
            ],
        )
        .unwrap();
        let json = serde_json::to_string(&old).unwrap();
        assert!(!json.contains("label"), "an unlabelled row has no key");
        assert!(
            !json.contains("created_by"),
            "legacy rows have no attribution key"
        );
        conn.execute(
            "INSERT INTO worktrees (id, project_id, slug, state, origin, data, created_at) \
             VALUES (?1, ?2, ?3, 'ready', 'owned', ?4, ?5)",
            rusqlite::params![
                old.id.as_bytes().as_slice(),
                p.id.as_bytes().as_slice(),
                old.slug.as_str(),
                json,
                old.created_at.as_millis()
            ],
        )
        .unwrap();
    }

    let store = Store::open(&path, StoreConfig::default()).unwrap();
    assert!(
        dir.path()
            .join("fleet.db.fleet-backup-state/.bak-v9")
            .exists()
    );
    assert_eq!(row(&store, old.id), old);
    assert_eq!(row(&store, old.id).created_by, None);
    assert_eq!(column(&store, old.id), None);
}

#[tokio::test]
async fn a_label_round_trips_and_is_cleared() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(db_path(&dir), StoreConfig::default()).unwrap();
    let p = project("p");
    store
        .write(WriteCmd::UpsertProject(p.clone()))
        .await
        .unwrap();
    let w = Worktree {
        label: Some(label("Fix login")),
        created_by: Some(WorktreeCreation {
            via: CreatedVia::Mcp,
            kind: CreationKind::Attach,
            client: Some("fleet-mcp 3.4.5".into()),
            session: None,
            worktree: None,
            agent: false,
            reused_from: None,
            reused_branch: None,
        }),
        ..worktree(p.id)
    };
    store
        .write(WriteCmd::UpsertWorktree(w.clone()))
        .await
        .unwrap();
    assert_eq!(row(&store, w.id), w);
    assert_eq!(column(&store, w.id).as_deref(), Some("Fix login"));

    // Clearing drops the key from the JSON and nulls the column.
    store
        .write(WriteCmd::SetWorktreeLabel {
            id: w.id,
            label: None,
        })
        .await
        .unwrap();
    let cleared = row(&store, w.id);
    assert_eq!(
        cleared,
        Worktree {
            label: None,
            ..w.clone()
        }
    );
    assert_eq!(column(&store, w.id), None);
    let json: String = store
        .read(move |c| {
            Ok(c.query_row(
                "SELECT data FROM worktrees WHERE id = ?1",
                [w.id.as_bytes().as_slice()],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap();
    assert!(!json.contains("label"), "{json}");
    assert!(
        json.contains(r#""created_by":{"via":"mcp","kind":"attach","client":"fleet-mcp 3.4.5"}"#),
        "{json}"
    );
}

#[tokio::test]
async fn setting_a_label_leaves_the_rest_of_the_row_as_stored() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(db_path(&dir), StoreConfig::default()).unwrap();
    let p = project("p");
    store
        .write(WriteCmd::UpsertProject(p.clone()))
        .await
        .unwrap();
    let w = worktree(p.id);
    store
        .write(WriteCmd::UpsertWorktree(w.clone()))
        .await
        .unwrap();
    // The row changes state under the labeller, in the store only.
    let removing = Worktree {
        state: WorktreeState::Removing {
            op: OperationId::new(),
        },
        ..w.clone()
    };
    store
        .write(WriteCmd::UpsertWorktree(removing.clone()))
        .await
        .unwrap();
    store
        .write(WriteCmd::SetWorktreeLabel {
            id: w.id,
            label: Some(label("  Spike  ")),
        })
        .await
        .unwrap();
    assert_eq!(
        row(&store, w.id),
        Worktree {
            label: Some(label("Spike")),
            ..removing
        },
        "the label update did not put the old state back"
    );

    // A later whole-row upsert without a label clears it (the row is the
    // truth), and an unknown worktree is a no-op.
    store
        .write(WriteCmd::UpsertWorktree(w.clone()))
        .await
        .unwrap();
    assert_eq!(row(&store, w.id).label, None);
    assert_eq!(column(&store, w.id), None);
    store
        .write(WriteCmd::SetWorktreeLabel {
            id: WorktreeId::new(),
            label: Some(label("ghost")),
        })
        .await
        .unwrap();
}
