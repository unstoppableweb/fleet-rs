//! Persistence contract for worktree groups (migration 0017).

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]

#[allow(
    dead_code,
    reason = "each test binary uses a different subset of the fixtures"
)]
use crate::common;

use common::*;
use fleet_core::model::{Project, Worktree};
use fleet_core::{
    GroupColor, GroupLabel, ProjectId, Timestamp, WorktreeGroup, WorktreeGroupId, WorktreeId,
};
use fleet_store::{Store, StoreConfig, StoreError, WriteCmd, worktree_groups, worktrees};
use std::path::Path;

fn group(project_id: ProjectId, label: &str, rank: Option<i64>) -> WorktreeGroup {
    WorktreeGroup {
        id: WorktreeGroupId::new(),
        project_id,
        label: GroupLabel::parse(label).unwrap(),
        color: GroupColor::Neutral,
        retain: false,
        rank,
        created_at: Timestamp::now(),
    }
}

fn open_v16(path: &Path, project: &Project, worktree: &Worktree) {
    let conn = rusqlite::Connection::open(path).unwrap();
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
    ] {
        conn.execute_batch(migration).unwrap();
    }
    conn.pragma_update(None, "user_version", 16).unwrap();
    conn.execute(
        "INSERT INTO projects (id, slug, name, data, created_at, local_repo) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        rusqlite::params![
            project.id.as_bytes().as_slice(),
            project.slug.as_str(),
            project.name.as_str(),
            serde_json::to_string(project).unwrap(),
            project.created_at.as_millis(),
            Option::<String>::None,
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO worktrees \
         (id, project_id, slug, state, origin, label, data, created_at) \
         VALUES (?1, ?2, ?3, 'ready', 'owned', NULL, ?4, ?5)",
        rusqlite::params![
            worktree.id.as_bytes().as_slice(),
            project.id.as_bytes().as_slice(),
            worktree.slug.as_str(),
            serde_json::to_string(worktree).unwrap(),
            worktree.created_at.as_millis(),
        ],
    )
    .unwrap();
}

fn group_column(store: &Store, id: WorktreeId) -> Option<String> {
    store
        .read_blocking(move |conn| {
            Ok(conn.query_row(
                "SELECT group_id FROM worktrees WHERE id = ?1",
                [id.as_bytes().as_slice()],
                |row| row.get::<_, Option<String>>(0),
            )?)
        })
        .unwrap()
}

fn read_worktree(store: &Store, id: WorktreeId) -> Worktree {
    store
        .read_blocking(move |conn| worktrees::get(conn, id))
        .unwrap()
        .unwrap()
}

#[test]
fn migration_0017_preserves_v16_worktrees_and_adds_group_schema() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let project = project("groups");
    let old = worktree(project.id);
    open_v16(&path, &project, &old);

    let store = Store::open(&path, StoreConfig::default()).unwrap();
    assert!(
        dir.path()
            .join("fleet.db.fleet-backup-state/.bak-v16")
            .exists()
    );
    assert_eq!(read_worktree(&store, old.id), old);
    assert_eq!(group_column(&store, old.id), None);

    let (version, objects): (u32, Vec<String>) = store
        .read_blocking(|conn| {
            Ok((
                conn.pragma_query_value(None, "user_version", |row| row.get(0))?,
                conn.prepare(
                    "SELECT name FROM sqlite_master WHERE name IN \
                     ('worktree_groups', 'worktree_groups_label', 'worktree_groups_order', 'worktrees_group') \
                     ORDER BY name",
                )?
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?,
            ))
        })
        .unwrap();
    assert_eq!(version, fleet_store::SCHEMA_VERSION);
    assert_eq!(
        objects,
        [
            "worktree_groups".to_owned(),
            "worktree_groups_label".to_owned(),
            "worktree_groups_order".to_owned(),
            "worktrees_group".to_owned(),
        ]
    );
}

#[tokio::test]
async fn apply_groups_orders_members_and_full_row_upserts_keep_membership_and_rank() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let project = project("groups");
    store
        .write(WriteCmd::UpsertProject(project.clone()))
        .await
        .unwrap();
    let original = worktree(project.id);
    store
        .write(WriteCmd::UpsertWorktree(original.clone()))
        .await
        .unwrap();

    let later = group(project.id, "Later", Some(30));
    let earlier = group(project.id, "Earlier", Some(10));
    store
        .write(WriteCmd::ApplyWorktreeGroups {
            upsert: vec![later.clone(), earlier.clone()],
            members: vec![(original.id, Some(later.id))],
            worktree_ranks: vec![(original.id, 42)],
            delete: Vec::new(),
        })
        .await
        .unwrap();

    let project_id = project.id;
    let listed = store
        .read_blocking(move |conn| worktree_groups::list(conn, project_id))
        .unwrap();
    assert_eq!(listed, [earlier.clone(), later.clone()]);
    let group_id = later.id;
    assert_eq!(
        store
            .read_blocking(move |conn| worktree_groups::get(conn, group_id))
            .unwrap(),
        Some(later.clone())
    );
    let all = store.read_blocking(worktree_groups::list_all).unwrap();
    assert_eq!(all, [earlier.clone(), later.clone()]);
    let grouped = read_worktree(&store, original.id);
    assert_eq!(grouped.group, Some(later.id));
    assert_eq!(grouped.rank, Some(42));
    let later_id = later.id.to_string();
    assert_eq!(
        group_column(&store, original.id).as_deref(),
        Some(later_id.as_str())
    );

    // New rows can be created in a group. This fixture also represents a
    // full-row update captured before the membership and rank changes above.
    let mut inserted = worktree(project.id);
    inserted.group = Some(earlier.id);
    store
        .write(WriteCmd::UpsertWorktree(inserted.clone()))
        .await
        .unwrap();
    assert_eq!(read_worktree(&store, inserted.id), inserted);
    let earlier_id = earlier.id.to_string();
    assert_eq!(
        group_column(&store, inserted.id).as_deref(),
        Some(earlier_id.as_str())
    );

    let mut stale = original.clone();
    stale.branch = "updated-branch".into();
    store.write(WriteCmd::UpsertWorktree(stale)).await.unwrap();
    let kept = read_worktree(&store, original.id);
    assert_eq!(kept.group, Some(later.id));
    assert_eq!(kept.rank, Some(42));
    let (json_group, json_rank, sort_key): (Option<String>, Option<i64>, i64) = store
        .read_blocking(move |conn| {
            conn.query_row(
                "SELECT json_extract(data, '$.group'), json_extract(data, '$.rank'), sort_key \
                 FROM worktrees WHERE id = ?1",
                [original.id.as_bytes().as_slice()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .map_err(Into::into)
        })
        .unwrap();
    assert_eq!(json_group.as_deref(), Some(later_id.as_str()));
    assert_eq!(json_rank, Some(42));
    assert_eq!(sort_key, 42);
    assert_eq!(
        group_column(&store, original.id).as_deref(),
        Some(later_id.as_str())
    );

    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::ApplyWorktreeGroups {
                upsert: Vec::new(),
                members: vec![(original.id, None)],
                worktree_ranks: Vec::new(),
                delete: vec![later.id],
            },
            WriteCmd::DeleteWorktree(inserted.id),
        ]))
        .await
        .unwrap();
    assert_eq!(group_column(&store, original.id), None);
    assert_eq!(read_worktree(&store, original.id).group, None);
    let group_id = later.id;
    assert!(
        store
            .read_blocking(move |conn| worktree_groups::get(conn, group_id))
            .unwrap()
            .is_none()
    );

    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::DeleteWorktree(original.id),
            WriteCmd::DeleteProject(project.id),
        ]))
        .await
        .unwrap();
    let remaining: i64 = store
        .read_blocking(|conn| {
            Ok(conn.query_row(
                "SELECT count(*) FROM worktree_groups WHERE project_id = ?1",
                [project.id.as_bytes().as_slice()],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(remaining, 0);
}

#[tokio::test]
async fn group_label_conflict_rolls_back_prior_upserts_and_membership_change() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let project = project("groups");
    store
        .write(WriteCmd::UpsertProject(project.clone()))
        .await
        .unwrap();
    let worktree = worktree(project.id);
    store
        .write(WriteCmd::UpsertWorktree(worktree.clone()))
        .await
        .unwrap();
    let existing = group(project.id, "Planning", Some(1));
    store
        .write(WriteCmd::ApplyWorktreeGroups {
            upsert: vec![existing.clone()],
            members: vec![(worktree.id, Some(existing.id))],
            worktree_ranks: Vec::new(),
            delete: Vec::new(),
        })
        .await
        .unwrap();

    let inserted_before_failure = group(project.id, "Before collision", Some(2));
    let collision = group(project.id, "planning", Some(3));
    let result = store
        .write(WriteCmd::ApplyWorktreeGroups {
            upsert: vec![inserted_before_failure.clone(), collision],
            members: vec![(worktree.id, Some(inserted_before_failure.id))],
            worktree_ranks: Vec::new(),
            delete: Vec::new(),
        })
        .await;
    assert!(
        matches!(result, Err(StoreError::Constraint(_))),
        "{result:?}"
    );

    let project_id = project.id;
    let groups = store
        .read_blocking(move |conn| worktree_groups::list(conn, project_id))
        .unwrap();
    assert_eq!(groups.as_slice(), std::slice::from_ref(&existing));
    assert_eq!(read_worktree(&store, worktree.id).group, Some(existing.id));
    let existing_id = existing.id.to_string();
    assert_eq!(
        group_column(&store, worktree.id).as_deref(),
        Some(existing_id.as_str())
    );
}
