#![allow(clippy::unwrap_used, clippy::expect_used, reason = "integration tests")]

#[allow(
    dead_code,
    reason = "each test binary uses a different subset of the shared fixtures"
)]
use crate::common;

use common::{db_path, open};
use fleet_core::Timestamp;
use fleet_core::mcp_servers::{
    McpAuth, McpServerConfig, McpServerEntry, McpServerName, McpServerSource, McpServerStatus,
    McpServerTransport, SecretSlot,
};
use fleet_store::{Store, StoreConfig, WriteCmd, mcp_servers};

fn entry(name: &str, revision: u64) -> McpServerEntry {
    McpServerEntry {
        config: McpServerConfig {
            name: McpServerName::new(name).unwrap(),
            description: None,
            transport: McpServerTransport::Stdio {
                command: "mcp-server".into(),
                args: Vec::new(),
                env: vec![("API_KEY".into(), SecretSlot::Unset)],
            },
            auth: McpAuth::None,
            source: McpServerSource::User,
        },
        revision,
        created_at: Timestamp(10),
        updated_at: Timestamp(20),
        // The repository derives this field from config when reading.
        status: McpServerStatus::Ready,
        auth_state: fleet_core::mcp_servers::McpAuthState::None,
    }
}

fn put(entry: McpServerEntry, expected_revision: Option<u64>) -> WriteCmd {
    WriteCmd::PutMcpServer {
        entry,
        expected_revision,
    }
}

#[tokio::test]
async fn catalog_reads_config_with_column_metadata_and_derives_status() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let zeta = entry("zeta", 1);
    let alpha = entry("alpha", 4);
    store.write(put(zeta.clone(), None)).await.unwrap();
    store.write(put(alpha.clone(), None)).await.unwrap();

    let listed = store.read(mcp_servers::list).await.unwrap();
    assert_eq!(
        listed
            .iter()
            .map(|entry| entry.config.name.as_str())
            .collect::<Vec<_>>(),
        ["alpha", "zeta"]
    );
    assert_eq!(listed[0].revision, alpha.revision);
    assert_eq!(listed[0].created_at, alpha.created_at);
    assert_eq!(listed[0].updated_at, alpha.updated_at);
    assert_eq!(
        listed[0].status,
        McpServerStatus::NeedsValue {
            keys: vec!["env/API_KEY".into()]
        }
    );

    let name = McpServerName::new("alpha").unwrap();
    let fetched = store
        .read(move |conn| mcp_servers::get(conn, &name))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fetched, listed[0]);

    let (data, revision, created_at, updated_at) = store
        .read(|conn| {
            Ok(conn.query_row(
                "SELECT data, revision, created_at, updated_at FROM mcp_servers WHERE name = 'alpha'",
                [],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                    ))
                },
            )?)
        })
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_str(&data).unwrap();
    assert!(json.get("status").is_none());
    assert!(json.get("revision").is_none());
    assert!(json.get("created_at").is_none());
    assert!(json.get("updated_at").is_none());
    assert_eq!(revision, 4);
    assert_eq!(created_at, 10);
    assert_eq!(updated_at, 20);
}

#[tokio::test]
async fn managed_server_reads_report_a_fixed_message_and_code() {
    let dir = tempfile::tempdir().unwrap();
    open(&dir).close().await.unwrap();
    let conn = rusqlite::Connection::open(db_path(&dir)).unwrap();
    conn.execute(
        "INSERT INTO mcp_servers VALUES ('alpha', ?1, 1, 0, 0)",
        [r#"{"name":"alpha","description":false}"#],
    )
    .unwrap();
    let name = McpServerName::new("alpha").unwrap();
    for error in [
        mcp_servers::get(&conn, &name).unwrap_err(),
        mcp_servers::list(&conn).unwrap_err(),
    ] {
        assert!(matches!(error, fleet_store::StoreError::Serde(_)));
        assert_eq!(
            error.to_string(),
            "serialization error: cannot read the MCP server (internal)"
        );
    }
}

#[tokio::test]
async fn put_is_insert_only_or_revision_conditional_and_reports_rows() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    assert_eq!(
        store
            .write(put(entry("alpha", 1), None))
            .await
            .unwrap()
            .rows,
        1
    );
    assert_eq!(
        store
            .write(put(entry("alpha", 7), None))
            .await
            .unwrap()
            .rows,
        0
    );
    assert_eq!(
        store
            .write(put(entry("alpha", 2), Some(9)))
            .await
            .unwrap()
            .rows,
        0
    );

    let mut replacement = entry("alpha", 2);
    replacement.updated_at = Timestamp(30);
    replacement.created_at = Timestamp(99);
    assert_eq!(
        store.write(put(replacement, Some(1))).await.unwrap().rows,
        1
    );
    assert_eq!(
        store
            .write(put(entry("alpha", 3), Some(1)))
            .await
            .unwrap()
            .rows,
        0
    );

    let name = McpServerName::new("alpha").unwrap();
    let fetched = store
        .read(move |conn| mcp_servers::get(conn, &name))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fetched.revision, 2);
    assert_eq!(fetched.created_at, Timestamp(10));
    assert_eq!(fetched.updated_at, Timestamp(30));
}

#[tokio::test]
async fn delete_reports_affected_rows_and_removes_the_entry() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    store.write(put(entry("alpha", 1), None)).await.unwrap();
    let name = McpServerName::new("alpha").unwrap();
    assert_eq!(
        store
            .write(WriteCmd::DeleteMcpServer(name.clone()))
            .await
            .unwrap()
            .rows,
        1
    );
    assert_eq!(
        store
            .write(WriteCmd::DeleteMcpServer(name.clone()))
            .await
            .unwrap()
            .rows,
        0
    );
    assert!(
        store
            .read(move |conn| mcp_servers::get(conn, &name))
            .await
            .unwrap()
            .is_none()
    );
}

#[test]
fn version_11_database_receives_the_mcp_catalog_and_session_index() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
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
    ] {
        conn.execute_batch(migration).unwrap();
    }
    conn.pragma_update(None, "user_version", 11).unwrap();
    drop(conn);

    let store = Store::open(&path, StoreConfig::default()).unwrap();
    let (version, table_count): (i64, i64) = store
        .read_blocking(|conn| {
            let version =
                conn.pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))?;
            let table_count = conn.query_row(
                "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'mcp_servers'",
                [],
                |row| row.get::<_, i64>(0),
            )?;
            Ok((version, table_count))
        })
        .unwrap();
    assert_eq!(version, i64::from(fleet_store::SCHEMA_VERSION));
    assert_eq!(table_count, 1);
}

#[tokio::test]
async fn rows_saved_before_the_write_only_rules_still_load() {
    // An encoded dot in the path and an OAuth client secret without a client
    // id were accepted before; they are refused on write now, never on read.
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut old = entry("legacy", 1);
    old.config.transport = McpServerTransport::Http {
        url: "https://example.com/%2efile/mcp".into(),
        headers: Vec::new(),
    };
    old.config.auth = McpAuth::OAuth {
        scopes: Vec::new(),
        client_id: None,
        client_secret: SecretSlot::Ref(fleet_core::endpoint::SecretRef(
            "env:LEGACY_CLIENT_SECRET".into(),
        )),
        callback: None,
    };
    assert!(old.config.validate_for_write().is_err());
    store.write(put(old, None)).await.unwrap();

    let listed = store.read(mcp_servers::list).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].config.name.as_str(), "legacy");
}
