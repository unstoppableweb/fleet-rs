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
async fn extension_state_starts_empty() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    assert_eq!(
        store
            .read(|conn| Ok(conn
                .query_row("SELECT count(*) FROM extension_state", [], |row| row
                    .get::<_, u32>(0))?))
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn extension_state_delete_and_backup() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut rows = vec![WriteCmd::UpsertPlugin(entry("notes"))];
    for _ in 0..1000 {
        let owner = session();
        let id = owner.id;
        rows.push(WriteCmd::UpsertSession(owner));
        rows.push(WriteCmd::SaveExtensionState(
            id,
            "notes".into(),
            plugins::ExtensionState {
                revision: 0,
                data: vec![1; 1024],
            },
        ));
    }
    store.write(WriteCmd::Batch(rows)).await.unwrap();
    store.close().await.unwrap();
    let conn = rusqlite::Connection::open(db_path(&dir)).unwrap();
    let copy = dir.path().join("snapshot.db");
    conn.execute("VACUUM INTO ?1", [copy.to_str().unwrap()])
        .unwrap();
    drop(conn);
    let store = open(&dir);
    let refusal = store
        .write(WriteCmd::DeletePlugin("notes".into()))
        .await
        .unwrap_err()
        .to_string();
    assert!(refusal.contains("1000 saved lists"));
    assert!(refusal.contains("`fleet plugin rm notes --delete-lists`"));
    assert!(
        store
            .write(WriteCmd::BatchOneRowEach(vec![
                WriteCmd::DeletePluginAndLists("notes".into()),
                WriteCmd::DeletePlugin("absent".into()),
            ]))
            .await
            .is_err()
    );
    assert!(matches!(
        store
            .read(|conn| plugins::check_plugin_removal(conn, "notes"))
            .await,
        Err(StoreError::SavedLists { count: 1000, .. })
    ));
    store
        .write(WriteCmd::DeletePluginAndLists("notes".into()))
        .await
        .unwrap();
    let count = |conn: &rusqlite::Connection| {
        conn.query_row("SELECT count(*) FROM extension_state", [], |row| {
            row.get::<_, u32>(0)
        })
        .map_err(StoreError::from)
    };
    assert_eq!(store.read(count).await.unwrap(), 0);
    assert_eq!(
        count(&rusqlite::Connection::open(copy).unwrap()).unwrap(),
        1000
    );
}

#[tokio::test]
async fn extension_state_rejects_stale_damaged_or_orphaned_edits() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let owner = session();
    let id = owner.id;
    let save = |revision, size| {
        WriteCmd::SaveExtensionState(
            id,
            "notes".into(),
            plugins::ExtensionState {
                revision,
                data: vec![2; size],
            },
        )
    };
    let read = move |conn: &rusqlite::Connection| plugins::extension_state(conn, id, "notes");
    store.write(WriteCmd::UpsertSession(owner)).await.unwrap();
    store
        .write(WriteCmd::UpsertPlugin(entry("notes")))
        .await
        .unwrap();
    store
        .read(|conn| plugins::check_plugin_removal(conn, "notes"))
        .await
        .unwrap();
    store.write(save(0, 0)).await.unwrap();
    assert!(matches!(
        store.write(WriteCmd::DeletePlugin("notes".into())).await,
        Err(StoreError::SavedLists { count: 1, .. })
    ));
    assert_eq!(
        store.read(read).await.unwrap().unwrap().data,
        Vec::<u8>::new()
    );
    assert!(store.write(save(0, 10)).await.is_err());
    store.write(save(1, 1_048_576)).await.unwrap();
    assert!(store.write(save(1, 100)).await.is_err());
    assert!(store.write(save(2, 1_048_577)).await.is_err());
    assert!(store.write_if(save(2, 5), || false).await.is_err());
    let row = store.read(read).await.unwrap().unwrap();
    assert_eq!((row.revision, row.data.len()), (2, 1_048_576));
    store.close().await.unwrap();
    rusqlite::Connection::open(db_path(&dir))
        .unwrap()
        .execute("UPDATE extension_state SET data=x'00'", [])
        .unwrap();
    let store = open(&dir);
    assert!(matches!(
        store.read(read).await,
        Err(StoreError::Corrupt(_))
    ));
    store.write(WriteCmd::DeleteSession(id)).await.unwrap();
    assert!(store.read(read).await.unwrap().is_none());
    assert!(store.write(save(0, 5)).await.is_err());
}

#[tokio::test]
async fn checked_batch_counts_nested_writes_separately() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let nested = WriteCmd::Batch(vec![
        WriteCmd::DeletePlugin("absent".into()),
        WriteCmd::UpsertPlugin(entry("new")),
    ]);
    let result = store.write(WriteCmd::BatchOneRowEach(vec![nested])).await;
    assert!(matches!(result, Err(StoreError::Constraint(_))));
    assert_eq!(
        store.read(|conn| plugins::get(conn, "new")).await.unwrap(),
        None
    );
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
async fn ordinary_selection_edits_round_trip_newer_rows() {
    use serde_json::{Value, json};

    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let owner = session();
    let scope = SelectionScope::Session(owner.id);
    store.write(WriteCmd::UpsertSession(owner)).await.unwrap();
    store.close().await.unwrap();
    let approvals = json!([
        {"id":"a", "mode":"declared", "digest":"ab".repeat(32), "grants":[],
         "restriction":{"targets":["one"], "other":null}},
        {"id":"b", "mode":"future", "digest":"cd".repeat(32), "grants":[]}
    ]);
    let data = json!({"selection":{"enabled":["a"], "extensions":approvals}});
    rusqlite::Connection::open(db_path(&dir))
        .unwrap()
        .execute(
            "INSERT INTO plugin_selections(scope, scope_id, data, updated_at) VALUES ('session', ?1, ?2, 0)",
            rusqlite::params![scope.id_bytes(), data.to_string()],
        )
        .unwrap();
    let store = open(&dir);
    let mut saved = store
        .read(move |conn| plugins::selection(conn, scope))
        .await
        .unwrap()
        .unwrap();
    saved.selection.enabled.push("b".into());
    saved.generation += 1;
    store
        .write(WriteCmd::PutPluginSelection {
            scope,
            record: saved,
        })
        .await
        .unwrap();
    store.close().await.unwrap();
    let raw: String = rusqlite::Connection::open(db_path(&dir))
        .unwrap()
        .query_row("SELECT data FROM plugin_selections", [], |row| row.get(0))
        .unwrap();
    let restored: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(restored["selection"]["extensions"], approvals);
    assert_eq!(restored["selection"]["enabled"], json!(["a", "b"]));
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
    let insert = WriteCmd::InsertPluginSelection {
        scope: sess_scope,
        record: record(&["a"], 4),
    };
    assert!(matches!(
        store.write(insert).await,
        Err(StoreError::Constraint(_))
    ));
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
