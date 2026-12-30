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
                id: None,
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
async fn extension_state_rejects_an_edit_from_the_previous_install() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let owner = session();
    let id = owner.id;
    store.write(WriteCmd::UpsertSession(owner)).await.unwrap();
    let install = || async {
        store
            .write(WriteCmd::UpsertPlugin(entry("notes")))
            .await
            .unwrap();
        store
            .write(WriteCmd::SaveExtensionState(
                id,
                "notes".into(),
                plugins::ExtensionState {
                    id: None,
                    revision: 0,
                    data: vec![1],
                },
            ))
            .await
            .unwrap();
    };
    let read = || async {
        store
            .read(move |conn| plugins::extension_state(conn, id, "notes"))
            .await
            .unwrap()
            .unwrap()
    };
    install().await;
    let mut edit = read().await;
    store
        .write(WriteCmd::DeletePluginAndLists("notes".into()))
        .await
        .unwrap();
    install().await;
    assert_eq!(read().await.revision, edit.revision);
    edit.data = vec![2];
    assert!(matches!(
        store
            .write(WriteCmd::SaveExtensionState(id, "notes".into(), edit))
            .await,
        Err(StoreError::GuardRefused)
    ));
    assert_eq!(read().await.data, [1]);
}

#[tokio::test]
async fn extension_state_keeps_its_source_across_updates() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let owner = session();
    let id = owner.id;
    let mut plugin = entry("notes");
    store
        .write(WriteCmd::Batch(vec![
            WriteCmd::UpsertSession(owner),
            WriteCmd::UpsertPlugin(plugin.clone()),
            WriteCmd::SaveExtensionState(
                id,
                "notes".into(),
                plugins::ExtensionState {
                    id: None,
                    revision: 0,
                    data: vec![3],
                },
            ),
        ]))
        .await
        .unwrap();
    plugin.root = "cd".repeat(32);
    store
        .write(WriteCmd::UpsertPlugin(plugin.clone()))
        .await
        .unwrap();
    let mut replacement = plugin.clone();
    replacement.source = entry("other").source;
    assert!(
        store
            .write(WriteCmd::UpsertPlugin(replacement))
            .await
            .is_err()
    );
    assert_eq!(
        store
            .read(|conn| plugins::get(conn, "notes"))
            .await
            .unwrap(),
        Some(plugin)
    );
    assert_eq!(
        store
            .read(move |conn| plugins::extension_state(conn, id, "notes"))
            .await
            .unwrap()
            .unwrap()
            .data,
        [3]
    );
}

#[tokio::test]
async fn extension_state_rejects_stale_damaged_or_orphaned_edits() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let owner = session();
    let id = owner.id;
    let save = |mark, revision, size| {
        WriteCmd::SaveExtensionState(
            id,
            "notes".into(),
            plugins::ExtensionState {
                id: mark,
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
    store.write(save(None, 0, 0)).await.unwrap();
    assert!(matches!(
        store.write(WriteCmd::DeletePlugin("notes".into())).await,
        Err(StoreError::SavedLists { count: 1, .. })
    ));
    assert_eq!(
        store.read(read).await.unwrap().unwrap().data,
        Vec::<u8>::new()
    );
    let mark = store.read(read).await.unwrap().unwrap().id;
    assert!(store.write(save(None, 0, 10)).await.is_err());
    store.write(save(mark, 1, 1_048_576)).await.unwrap();
    assert!(store.write(save(mark, 1, 100)).await.is_err());
    assert!(store.write(save(mark, 2, 1_048_577)).await.is_err());
    assert!(store.write_if(save(mark, 2, 5), || false).await.is_err());
    let row = store.read(read).await.unwrap().unwrap();
    assert_eq!((row.revision, row.data.len()), (2, 1_048_576));
    store.close().await.unwrap();
    rusqlite::Connection::open(db_path(&dir))
        .unwrap()
        .execute("UPDATE extension_state SET data=?1", [b"private list"])
        .unwrap();
    let store = open(&dir);
    let error = store.read(read).await.unwrap_err();
    assert!(matches!(error, StoreError::Corrupt(_)));
    assert_eq!(error.to_string(), "corrupt row: invalid extension state");
    assert!(matches!(
        store.write(save(mark, row.revision, 5)).await,
        Err(StoreError::Corrupt(_))
    ));
    let kept = store
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT revision = 2 AND data = ?1 FROM extension_state",
                [b"private list"],
                |row| row.get::<_, bool>(0),
            )?)
        })
        .await
        .unwrap();
    assert!(kept);
    store.write(WriteCmd::DeleteSession(id)).await.unwrap();
    assert!(store.read(read).await.unwrap().is_none());
    assert!(store.write(save(None, 0, 5)).await.is_err());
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
async fn plugin_catalog_reads_report_a_fixed_message_and_code() {
    let dir = tempfile::tempdir().unwrap();
    open(&dir).close().await.unwrap();
    let conn = rusqlite::Connection::open(db_path(&dir)).unwrap();
    conn.execute(
        "INSERT INTO plugins VALUES ('alpha', ?1, 0)",
        [r#"{"name":"alpha","root":false}"#],
    )
    .unwrap();
    let error = plugins::get(&conn, "alpha").unwrap_err();
    assert!(matches!(error, StoreError::Serde(_)));
    assert_eq!(
        error.to_string(),
        "serialization error: cannot decode the plugin catalog entry (internal)"
    );
    let (entries, unreadable) = plugins::catalog(&conn).unwrap();
    assert_eq!(entries, []);
    assert_eq!(unreadable.into_iter().collect::<Vec<_>>(), ["alpha"]);
}

#[tokio::test]
async fn session_selection_reads_report_a_fixed_message_and_code() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let owner = session();
    let scope = SelectionScope::Session(owner.id);
    store.write(WriteCmd::UpsertSession(owner)).await.unwrap();
    store.close().await.unwrap();
    let conn = rusqlite::Connection::open(db_path(&dir)).unwrap();
    let data = r#"{"generation":"sample","selection":{"extensions":[{}]}}"#;
    conn.execute(
        "INSERT INTO plugin_selections VALUES ('session', ?1, ?2, 0)",
        rusqlite::params![scope.id_bytes(), data],
    )
    .unwrap();
    for error in [
        plugins::selection(&conn, scope).unwrap_err(),
        plugins::selections(&conn).unwrap_err(),
        plugins::session_approval_counts(&conn).unwrap_err(),
    ] {
        assert!(matches!(error, StoreError::Serde(_)));
        assert_eq!(
            error.to_string(),
            "serialization error: cannot decode the plugin selection (internal)"
        );
    }
}

#[tokio::test]
async fn restart_discards_only_decodable_pending_copies() {
    check_pending_copies(false).await;
}

#[tokio::test]
async fn withdrawal_checks_the_project_and_revokes_both_readable_copies() {
    check_pending_copies(true).await;
}

async fn check_pending_copies(withdraw: bool) {
    use serde_json::json;
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let project = project("alpha").id;
    let valid = session().id;
    let approvals =
        ["a", "b"].map(|id| json!({"id":id, "mode":"declared", "digest":"ab", "grants":[]}));
    let mut data = json!({"selection":{"extensions":approvals}});
    let conn = rusqlite::Connection::open(db_path(&dir)).unwrap();
    let insert = |scope: &str, id: &[u8], text: &str| {
        let sql = "INSERT OR REPLACE INTO plugin_selections VALUES (?1, ?2, ?3, 0)";
        conn.execute(sql, (scope, id, text)).unwrap();
    };
    let original = data.to_string();
    for index in 0..2 {
        data["selection"]["extensions"][index]["pending_from"] = json!(project);
    }
    let copy = data.to_string();
    insert("session", valid.as_bytes(), &copy);
    data["selection"]["enabled"] = json!(false);
    let nested = format!("{}0{}", "[".repeat(1001), "]".repeat(1001));
    let preserved = [
        data.to_string(),
        format!(r#"{{"pending_from":{nested}}}"#),
        json!({"selection":{"extensions":["pending_from"]}}).to_string(),
        "{pending_from".to_owned(),
    ];
    let rows = preserved.map(|text| (session().id, text));
    for (id, text) in &rows {
        insert("session", id.as_bytes(), text);
    }
    let read = |id: &[u8]| {
        let sql = "SELECT data FROM plugin_selections WHERE scope_id=?1";
        conn.query_row(sql, [id], |row| row.get::<_, String>(0))
            .unwrap()
    };
    let record = record(&[], 2);
    if withdraw {
        let unreadable = r#"{"selection":{"enabled":false}}"#;
        insert("project", project.as_bytes(), unreadable);
        let update = WriteCmd::UpdatePluginSelection {
            scope: SelectionScope::Project(project),
            record: record.clone(),
            required: true,
        };
        let batch = WriteCmd::Batch(vec![WriteCmd::DiscardPendingCopies, update]);
        let error = store.write(batch).await.unwrap_err();
        assert!(matches!(error, StoreError::Serde(_)));
        assert_eq!(read(project.as_bytes()), unreadable);
        assert_eq!(read(valid.as_bytes()), copy);
        insert("project", project.as_bytes(), &original);
        let affected = store
            .update_project_selection(project, &record)
            .await
            .unwrap();
        assert_eq!(affected, [valid]);
    } else {
        store.write(WriteCmd::DiscardPendingCopies).await.unwrap();
    }
    store.close().await.unwrap();
    let saved: SelectionRecord = serde_json::from_str(&read(valid.as_bytes())).unwrap();
    assert_eq!(saved.generation, if withdraw { 2 } else { 1 });
    assert_eq!(saved.selection, PluginSelection::default());
    for (id, text) in rows {
        assert_eq!(read(id.as_bytes()), text);
    }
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
