//! Worktree reuse's atomic row swap and persisted metadata.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]

#[allow(
    dead_code,
    reason = "each test binary uses a different subset of the fixtures"
)]
use crate::common;

use common::*;
use fleet_core::model::{
    CreatedVia, CreationKind, Project, Worktree, WorktreeCreation, WorktreeReuse,
};
use fleet_core::{Slug, Timestamp, WorktreeId};
use fleet_store::{Store, StoreConfig, StoreError, WriteCmd, projects, worktrees};

fn row(store: &Store, id: WorktreeId) -> Option<Worktree> {
    store
        .read_blocking(move |conn| worktrees::get(conn, id))
        .unwrap()
}

#[tokio::test]
async fn reuse_swap_is_atomic_and_a_failed_swap_restores_the_old_row() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let project = project("reuse swap");
    let old = worktree(project.id);
    let occupied = Worktree {
        slug: Slug::parse("occupied").unwrap(),
        ..worktree(project.id)
    };
    store
        .write(WriteCmd::UpsertProject(project.clone()))
        .await
        .unwrap();
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertWorktree(old.clone()),
            WriteCmd::UpsertWorktree(occupied.clone()),
        ]))
        .await
        .unwrap();

    let replacement = Worktree {
        id: WorktreeId::new(),
        branch: "next-task".into(),
        ..old.clone()
    };
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::DeleteWorktree(old.id),
            WriteCmd::UpsertWorktree(replacement.clone()),
        ]))
        .await
        .unwrap();
    assert_eq!(row(&store, old.id), None);
    assert_eq!(row(&store, replacement.id), Some(replacement.clone()));
    assert_eq!(
        store
            .read_blocking(|conn| worktrees::get_by_slug(
                conn,
                project.id,
                replacement.slug.as_str()
            ))
            .unwrap(),
        Some(replacement.clone())
    );

    let attempted = Worktree {
        id: WorktreeId::new(),
        branch: "failed-task".into(),
        ..replacement.clone()
    };
    let conflicting = Worktree {
        id: WorktreeId::new(),
        ..occupied.clone()
    };
    let result = store
        .write(WriteCmd::Batch(vec![
            WriteCmd::DeleteWorktree(replacement.id),
            WriteCmd::UpsertWorktree(attempted.clone()),
            WriteCmd::UpsertWorktree(conflicting),
        ]))
        .await;
    assert!(
        matches!(result, Err(StoreError::Constraint(_))),
        "{result:?}"
    );
    assert_eq!(row(&store, replacement.id), Some(replacement));
    assert_eq!(row(&store, attempted.id), None);
    assert_eq!(row(&store, occupied.id), Some(occupied));
}

#[tokio::test]
async fn reuse_policy_and_worktree_metadata_survive_store_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let policy = WorktreeReuse {
        warm_pool: Some(4),
        keep: vec!["references".into(), "node_modules".into()],
    };
    let project = Project {
        reuse: policy,
        ..project("reuse metadata")
    };
    let retired = WorktreeId::new();
    let recycled = Worktree {
        recyclable_since: Some(Timestamp::now()),
        ..worktree(project.id)
    };
    let reused = Worktree {
        created_by: Some(WorktreeCreation {
            via: CreatedVia::Cli,
            kind: CreationKind::Reuse,
            client: Some("fleet 1.2.3".into()),
            session: None,
            worktree: None,
            reused_from: Some(retired),
            reused_branch: None,
            agent: false,
        }),
        ..worktree(project.id)
    };
    {
        let store = Store::open(&path, StoreConfig::default()).unwrap();
        store
            .write(WriteCmd::UpsertProject(project.clone()))
            .await
            .unwrap();
        store
            .write(WriteCmd::Batch(vec![
                WriteCmd::UpsertWorktree(recycled.clone()),
                WriteCmd::UpsertWorktree(reused.clone()),
            ]))
            .await
            .unwrap();
    }

    let store = Store::open(&path, StoreConfig::default()).unwrap();
    assert_eq!(
        store
            .read_blocking(move |conn| projects::get(conn, project.id))
            .unwrap(),
        Some(project)
    );
    assert_eq!(row(&store, recycled.id), Some(recycled));
    assert_eq!(row(&store, reused.id), Some(reused));
}
