//! Migration 0005 (plugins): the catalog and the session / project plugin
//! selections.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]

#[allow(
    dead_code,
    reason = "each test binary uses a different subset of the fixtures"
)]
use crate::common;

use common::*;
use fleet_core::Timestamp;
use fleet_core::plugins::{
    PluginEntry, PluginInventory, PluginLayoutKind, PluginSelection, PluginSource, SelectionRecord,
    SkillRef,
};
use fleet_store::{SelectionScope, StoreError, WriteCmd, plugins, sessions};

fn entry(name: &str) -> PluginEntry {
    PluginEntry {
        builtin: false,
        name: name.into(),
        version: Some("1.0.0".into()),
        description: None,
        source: PluginSource::Path {
            path: format!("/src/{name}").into(),
            root: None,
        },
        root: "ab".repeat(32),
        layouts: vec![PluginLayoutKind::Claude],
        agy_layout: false,
        inventory: PluginInventory::default(),
        warnings: Vec::new(),
        added_at: Timestamp(1),
    }
}

fn record(enabled: &[&str], generation: u64) -> SelectionRecord {
    SelectionRecord {
        selection: PluginSelection {
            enabled: enabled.iter().map(|p| (*p).into()).collect(),
            disabled_skills: vec![SkillRef::new("a", "s")],
            ..PluginSelection::default()
        },
        generation,
    }
}

#[tokio::test]
async fn catalog_round_trips_and_is_ordered_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    for name in ["zeta", "alpha", "mid"] {
        store
            .write(WriteCmd::UpsertPlugin(entry(name)))
            .await
            .unwrap();
    }
    let listed = store.read(plugins::list).await.unwrap();
    let names: Vec<_> = listed.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(names, ["alpha", "mid", "zeta"]);

    // Same name: replaced, not duplicated.
    let mut again = entry("mid");
    again.version = Some("2.0.0".into());
    store
        .write(WriteCmd::UpsertPlugin(again.clone()))
        .await
        .unwrap();
    let got = store.read(|c| plugins::get(c, "mid")).await.unwrap();
    assert_eq!(got, Some(again));
    assert_eq!(store.read(plugins::list).await.unwrap().len(), 3);

    store
        .write(WriteCmd::DeletePlugin("mid".into()))
        .await
        .unwrap();
    assert!(
        store
            .read(|c| plugins::get(c, "mid"))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn selections_are_per_scope_and_follow_their_owner() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let p = project("alpha");
    store
        .write(WriteCmd::UpsertProject(p.clone()))
        .await
        .unwrap();
    let s = session();
    store
        .write(WriteCmd::UpsertSession(s.clone()))
        .await
        .unwrap();

    let (sess_scope, proj_scope) = (SelectionScope::Session(s.id), SelectionScope::Project(p.id));
    assert!(
        store
            .read(move |c| plugins::selection(c, sess_scope))
            .await
            .unwrap()
            .is_none()
    );
    store
        .write(WriteCmd::PutPluginSelection {
            scope: sess_scope,
            record: record(&["a"], 3),
        })
        .await
        .unwrap();
    store
        .write(WriteCmd::PutPluginSelection {
            scope: proj_scope,
            record: record(&["a", "b"], 1),
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .read(move |c| plugins::selection(c, sess_scope))
            .await
            .unwrap(),
        Some(record(&["a"], 3))
    );
    assert_eq!(
        store
            .read(move |c| plugins::selection(c, proj_scope))
            .await
            .unwrap(),
        Some(record(&["a", "b"], 1))
    );
    // An update replaces it.
    store
        .write(WriteCmd::PutPluginSelection {
            scope: sess_scope,
            record: record(&[], 4),
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .read(move |c| plugins::selection(c, sess_scope))
            .await
            .unwrap()
            .unwrap()
            .generation,
        4
    );
    assert_eq!(store.read(plugins::selections).await.unwrap().len(), 2);

    // Deleting the session takes its selection with it; the project's stays.
    store.write(WriteCmd::DeleteSession(s.id)).await.unwrap();
    assert!(
        store
            .read(move |c| plugins::selection(c, sess_scope))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .read(move |c| plugins::selection(c, proj_scope))
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .read(move |c| sessions::get(c, s.id))
            .await
            .unwrap()
            .is_none()
    );

    // Deleting the project takes its default.
    store.write(WriteCmd::DeleteProject(p.id)).await.unwrap();
    assert!(
        store
            .read(move |c| plugins::selection(c, proj_scope))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn a_refused_project_delete_keeps_its_selection() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let p = project("alpha");
    store
        .write(WriteCmd::UpsertProject(p.clone()))
        .await
        .unwrap();
    store
        .write(WriteCmd::UpsertWorktree(worktree(p.id)))
        .await
        .unwrap();
    let scope = SelectionScope::Project(p.id);
    store
        .write(WriteCmd::PutPluginSelection {
            scope,
            record: record(&["a"], 1),
        })
        .await
        .unwrap();
    // The worktree blocks the delete; the savepoint must undo the selection delete too.
    let err = store
        .write(WriteCmd::DeleteProject(p.id))
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::Constraint(_)), "{err:?}");
    assert!(
        store
            .read(move |c| plugins::selection(c, scope))
            .await
            .unwrap()
            .is_some()
    );
}
