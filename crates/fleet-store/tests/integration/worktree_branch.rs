//! `SetWorktreeBranch`: the row follows the branch its checkout is on, and
//! the update never rewrites anything else of the row.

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

fn row(store: &Store, id: WorktreeId) -> Worktree {
    store
        .read_blocking(move |c| worktrees::get(c, id))
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn setting_the_branch_leaves_the_rest_of_the_row_as_stored() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let p = project("p");
    let w = Worktree {
        label: WorktreeLabel::parse("Fix login").unwrap(),
        created_by: Some(WorktreeCreation {
            via: CreatedVia::Cli,
            kind: CreationKind::Create,
            client: Some("fleet 1.2.3".into()),
            session: None,
            worktree: None,
            agent: false,
            reused_from: None,
            reused_branch: None,
        }),
        ..worktree(p.id)
    };
    {
        let store = Store::open(&path, StoreConfig::default()).unwrap();
        store
            .write(WriteCmd::UpsertProject(p.clone()))
            .await
            .unwrap();
        store
            .write(WriteCmd::UpsertWorktree(w.clone()))
            .await
            .unwrap();
        // The row changes state under the follower, in the store only.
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
            .write(WriteCmd::SetWorktreeBranch {
                id: w.id,
                branch: "permission-mode-switching".into(),
            })
            .await
            .unwrap();
        let updated = Worktree {
            branch: "permission-mode-switching".into(),
            ..removing
        };
        assert_eq!(
            row(&store, w.id),
            updated,
            "only the branch changed: the state, label, and creator are as stored"
        );
        // An unknown worktree is a no-op.
        store
            .write(WriteCmd::SetWorktreeBranch {
                id: WorktreeId::new(),
                branch: "ghost".into(),
            })
            .await
            .unwrap();
    }
    // Durable: a reopened store reads the new branch.
    let store = Store::open(&path, StoreConfig::default()).unwrap();
    let reopened = row(&store, w.id);
    assert_eq!(reopened.branch, "permission-mode-switching");
    assert_eq!(reopened.created_by, w.created_by);
}

#[tokio::test]
async fn tracked_base_survives_store_reopen_and_partial_updates() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let p = project("base");
    let original = worktree(p.id);
    let mut json = serde_json::to_value(&original).unwrap();
    json["base_branch"] = serde_json::json!("feature/phase-one");
    let tracked: Worktree = serde_json::from_value(json).unwrap();
    {
        let store = Store::open(&path, StoreConfig::default()).unwrap();
        store.write(WriteCmd::UpsertProject(p)).await.unwrap();
        store
            .write(WriteCmd::UpsertWorktree(tracked))
            .await
            .unwrap();
        store
            .write(WriteCmd::SetWorktreeBranch {
                id: original.id,
                branch: "feature/phase-two".into(),
            })
            .await
            .unwrap();
    }
    let store = Store::open(&path, StoreConfig::default()).unwrap();
    let saved = serde_json::to_value(row(&store, original.id)).unwrap();
    assert_eq!(
        saved.get("base_branch"),
        Some(&serde_json::json!("feature/phase-one"))
    );
    assert_eq!(saved["base_ref"], serde_json::json!(original.base_ref));
    store
        .write(WriteCmd::SetWorktreeBase {
            id: original.id,
            base_branch: Some("refs/heads/feature/rebased".into()),
        })
        .await
        .unwrap();
    let changed = row(&store, original.id);
    assert_eq!(
        changed.base_branch.as_deref(),
        Some("refs/heads/feature/rebased")
    );
    assert_eq!(changed.branch, "feature/phase-two");
    assert_eq!(changed.base_ref, original.base_ref);
    store
        .write(WriteCmd::SetWorktreeBase {
            id: original.id,
            base_branch: None,
        })
        .await
        .unwrap();
    assert!(row(&store, original.id).base_branch.is_none());
    drop(store);
    let store = Store::open(&path, StoreConfig::default()).unwrap();
    assert!(row(&store, original.id).base_branch.is_none());
    assert!(
        serde_json::to_value(row(&store, original.id))
            .unwrap()
            .get("base_branch")
            .is_none()
    );
}
