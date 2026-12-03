//! Migration 0009 (where an attached worktree keeps its git state): the new
//! columns on old rows, and the write/read round trip.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]

#[allow(
    dead_code,
    reason = "each test binary uses a different subset of the fixtures"
)]
use crate::common;

use common::*;
use fleet_core::WorktreeId;
use fleet_core::model::{Worktree, WorktreeOrigin};
use fleet_store::worktrees::GitAttachment;
use fleet_store::{Store, StoreConfig, WriteCmd, worktrees};

fn attached(project: fleet_core::ProjectId) -> Worktree {
    Worktree {
        origin: WorktreeOrigin::Attached,
        ..worktree(project)
    }
}

#[test]
fn migration_0009_leaves_old_rows_without_a_recorded_location() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let p = project("p");
    let old = attached(p.id);
    {
        // A database as schema v8 left it, with an attached worktree in it.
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
        ] {
            conn.execute_batch(sql).unwrap();
        }
        conn.pragma_update(None, "user_version", 8).unwrap();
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
        conn.execute(
            "INSERT INTO worktrees (id, project_id, slug, state, origin, data, created_at) \
             VALUES (?1, ?2, ?3, 'ready', 'attached', ?4, ?5)",
            rusqlite::params![
                old.id.as_bytes().as_slice(),
                p.id.as_bytes().as_slice(),
                old.slug.as_str(),
                serde_json::to_string(&old).unwrap(),
                old.created_at.as_millis()
            ],
        )
        .unwrap();
    }

    let store = Store::open(&path, StoreConfig::default()).unwrap();
    assert!(
        dir.path()
            .join("fleet.db.fleet-backup-state/.bak-v8")
            .exists()
    );
    let (pid, wid) = (p.id, old.id);
    // The row is intact; it just has no recorded location, so the daemon
    // resolves it once, with git, and records it.
    let got = store
        .read_blocking(move |c| worktrees::get(c, wid))
        .unwrap()
        .unwrap();
    assert_eq!(got.origin, WorktreeOrigin::Attached);
    let found = store
        .read_blocking(move |c| worktrees::git_attachments(c, pid))
        .unwrap();
    assert!(found.is_empty(), "{found:?}");
}

#[tokio::test]
async fn the_location_is_written_with_the_row_and_survives_later_upserts() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(db_path(&dir), StoreConfig::default()).unwrap();
    let p = project("p");
    store
        .write(WriteCmd::UpsertProject(p.clone()))
        .await
        .unwrap();
    let linked = attached(p.id);
    let main = attached(p.id);
    let legacy = attached(p.id);
    let owned = worktree(p.id);

    // The row and its location are one atomic write.
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertWorktree(linked.clone()),
            WriteCmd::SetWorktreeGit {
                id: linked.id,
                common: "/work/repo/.git".into(),
                admin: "feature".into(),
            },
        ]))
        .await
        .unwrap();
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertWorktree(main.clone()),
            WriteCmd::SetWorktreeGit {
                id: main.id,
                common: "/work/repo/.git".into(),
                admin: ".".into(),
            },
        ]))
        .await
        .unwrap();
    store
        .write(WriteCmd::UpsertWorktree(legacy.clone()))
        .await
        .unwrap();
    store
        .write(WriteCmd::UpsertWorktree(owned.clone()))
        .await
        .unwrap();
    // A later upsert of the row (a state change) keeps the location.
    store
        .write(WriteCmd::UpsertWorktree(linked.clone()))
        .await
        .unwrap();
    // Recording a location for a row that does not exist changes nothing.
    store
        .write(WriteCmd::SetWorktreeGit {
            id: WorktreeId::new(),
            common: "/nowhere/.git".into(),
            admin: "x".into(),
        })
        .await
        .unwrap();

    let pid = p.id;
    let mut found = store
        .read(move |c| worktrees::git_attachments(c, pid))
        .await
        .unwrap();
    found.sort_by(|a, b| a.admin.cmp(&b.admin));
    let mut want = vec![
        GitAttachment {
            id: linked.id,
            common: "/work/repo/.git".into(),
            admin: "feature".into(),
        },
        GitAttachment {
            id: main.id,
            common: "/work/repo/.git".into(),
            admin: ".".into(),
        },
    ];
    want.sort_by(|a, b| a.admin.cmp(&b.admin));
    assert_eq!(found, want, "owned and unresolved rows have no location");

    // Deleting the worktree takes its location with it.
    store
        .write(WriteCmd::DeleteWorktree(linked.id))
        .await
        .unwrap();
    let after = store
        .read(move |c| worktrees::git_attachments(c, pid))
        .await
        .unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].id, main.id);
}
