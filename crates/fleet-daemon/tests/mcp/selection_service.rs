//! Managed MCP injection and selection-scrub service contracts.
#![expect(
    clippy::unwrap_used,
    reason = "tests fail at the first broken setup or contract assertion"
)]

use std::sync::Arc;
use std::time::Duration;

use compact_str::CompactString;
use fleet_core::endpoint::SecretRef;
use fleet_core::event::Severity;
use fleet_core::mcp_servers::{
    McpAuth, McpSecretSlotId, McpServerConfig, McpServerName, McpServerSource, McpServerTransport,
    SecretSlot,
};
use fleet_core::plugins::{PluginSelection, SelectionRecord};
use fleet_core::{ProjectId, SessionId};
use fleet_daemon::bus::{BusConfig, EventBus};
use fleet_daemon::catalog_events::CatalogEvents;
use fleet_daemon::mcp_servers::McpServerService;
use fleet_daemon::secrets::SecretStore;
use fleet_daemon::secrets::vault::FileVault;
use fleet_harness::endpoint::Secret;
use fleet_harness::{McpServerSpec, McpTransport};
use fleet_protocol::event::Epoch;
use fleet_store::{SelectionScope, Store, StoreConfig, WriteCmd};
use tempfile::TempDir;

struct Rig {
    dir: TempDir,
    db: Store,
    service: McpServerService,
}

impl Rig {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db = Store::open(dir.path().join("fleet.db"), StoreConfig::default()).unwrap();
        let vault_dir = dir.path().join("secrets");
        let vault = Arc::new(FileVault::open(&vault_dir).unwrap());
        let secrets = Arc::new(SecretStore::new().with_vault_dir(vault_dir));
        let bus = EventBus::new(Epoch(1), BusConfig::default());
        let catalogs = CatalogEvents::new(bus, Duration::ZERO, Duration::ZERO);
        let service = McpServerService::new_with_selection(
            db.clone(),
            vault,
            catalogs,
            secrets,
            Arc::new(tokio::sync::Mutex::new(())),
        );
        Self { dir, db, service }
    }
}

fn server_name(name: &str) -> McpServerName {
    McpServerName::new(name).unwrap()
}

fn file_slot(path: &std::path::Path) -> SecretSlot {
    SecretSlot::Ref(SecretRef(format!("file:{}", path.display()).into()))
}

fn http_config(name: &str, headers: Vec<(String, SecretSlot)>, auth: McpAuth) -> McpServerConfig {
    McpServerConfig {
        name: server_name(name),
        description: None,
        transport: McpServerTransport::Http {
            url: format!("https://{name}.example.com/mcp"),
            headers,
        },
        auth,
        source: McpServerSource::User,
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn specs_resolve_reference_slots_and_stored_bearer() {
    use std::os::unix::fs::PermissionsExt as _;

    let rig = Rig::new();
    let env_path = rig.dir.path().join("stdio-secret");
    let header_path = rig.dir.path().join("header-secret");
    std::fs::write(&env_path, "stdio-value\n").unwrap();
    std::fs::write(&header_path, "header-value\n").unwrap();
    std::fs::set_permissions(&env_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::fs::set_permissions(&header_path, std::fs::Permissions::from_mode(0o600)).unwrap();

    rig.service
        .put(
            McpServerConfig {
                name: server_name("stdio"),
                description: None,
                transport: McpServerTransport::Stdio {
                    command: "node".into(),
                    args: vec!["server.js".into()],
                    env: vec![("API_TOKEN".into(), file_slot(&env_path))],
                },
                auth: McpAuth::None,
                source: McpServerSource::User,
            },
            None,
        )
        .await
        .unwrap();
    rig.service
        .put(
            http_config(
                "header",
                vec![("X-API-Key".into(), file_slot(&header_path))],
                McpAuth::None,
            ),
            None,
        )
        .await
        .unwrap();
    let bearer = rig
        .service
        .put(
            http_config(
                "bearer",
                Vec::new(),
                McpAuth::Bearer {
                    secret: SecretSlot::Unset,
                },
            ),
            None,
        )
        .await
        .unwrap();
    rig.service
        .set_secret(
            server_name("bearer"),
            McpSecretSlotId::Bearer,
            Secret::new("bearer-value"),
            bearer.revision,
        )
        .await
        .unwrap();

    let names = [
        CompactString::from("stdio"),
        CompactString::from("header"),
        CompactString::from("bearer"),
    ];
    let resolved = rig.service.specs_for(&names).await.unwrap();

    assert_eq!(resolved.specs.len(), 3);
    assert_eq!(resolved.revisions.len(), 3);
    assert_eq!(resolved.notices.len(), 0);
    assert_eq!(
        resolved.specs[0],
        McpServerSpec {
            name: "stdio".into(),
            transport: McpTransport::Stdio {
                command: "node".into(),
                args: vec!["server.js".into()],
                env: vec![("API_TOKEN".into(), "stdio-value".into())],
            },
        }
    );
    assert_eq!(
        resolved.specs[1].transport,
        McpTransport::Http {
            url: "https://header.example.com/mcp".into(),
            headers: vec![("X-API-Key".into(), "header-value".into())],
        }
    );
    assert_eq!(
        resolved.specs[2].transport,
        McpTransport::Http {
            url: "https://bearer.example.com/mcp".into(),
            headers: vec![("Authorization".into(), "Bearer bearer-value".into())],
        }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unreadable_secret_and_missing_entry_produce_redacted_notices() {
    let rig = Rig::new();
    let missing_path = rig.dir.path().join("missing-secret");
    rig.service
        .put(
            http_config(
                "broken",
                vec![("X-Key".into(), file_slot(&missing_path))],
                McpAuth::None,
            ),
            None,
        )
        .await
        .unwrap();
    rig.service
        .put(
            http_config(
                "unfilled",
                vec![("X-Key".into(), SecretSlot::Unset)],
                McpAuth::None,
            ),
            None,
        )
        .await
        .unwrap();

    let names = [
        CompactString::from("broken"),
        CompactString::from("unfilled"),
        CompactString::from("removed"),
    ];
    let resolved = rig.service.specs_for(&names).await.unwrap();

    assert_eq!(resolved.specs.len(), 0);
    assert_eq!(resolved.revisions.len(), 2);
    assert_eq!(resolved.notices.len(), 3);
    for notice in &resolved.notices {
        assert_eq!(notice.code, "mcp_server_skipped");
        assert_eq!(notice.severity, Severity::Warning);
        assert!(!notice.message.contains(&missing_path.display().to_string()));
    }
    assert!(resolved.notices[0].message.contains("unreadable secret"));
    assert!(resolved.notices[1].message.contains("unfilled slot"));
    assert!(resolved.notices[2].message.contains("removed"));
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stored_values_need_the_keychain_and_references_do_not() {
    use std::os::unix::fs::PermissionsExt as _;

    use fleet_daemon::secrets::sealed::{MemoryKeyStore, SealedVault};
    use fleet_daemon::secrets::vault::Vault as _;

    let dir = tempfile::tempdir().unwrap();
    let db = Store::open(dir.path().join("fleet.db"), StoreConfig::default()).unwrap();
    let vault_dir = dir.path().join("secrets");
    let keys = Arc::new(MemoryKeyStore::default());
    // Each call is a daemon start, whose vault reads the key slot again.
    let start = || {
        let vault = SealedVault::new(FileVault::open(&vault_dir).unwrap(), keys.clone());
        let bus = EventBus::new(Epoch(1), BusConfig::default());
        McpServerService::new_with_selection(
            db.clone(),
            Arc::new(vault),
            CatalogEvents::new(bus, Duration::ZERO, Duration::ZERO),
            Arc::new(SecretStore::new().with_vault_dir(&vault_dir)),
            Arc::new(tokio::sync::Mutex::new(())),
        )
    };
    let slot = || McpSecretSlotId::Header {
        name: "X-Key".into(),
    };
    let service = start();
    let entry = service
        .put(
            http_config(
                "stored",
                vec![("X-Key".into(), SecretSlot::Unset)],
                McpAuth::None,
            ),
            None,
        )
        .await
        .unwrap();
    service
        .set_secret(
            server_name("stored"),
            slot(),
            Secret::new("sealed-value"),
            entry.revision,
        )
        .await
        .unwrap();
    let ref_path = dir.path().join("ref-secret");
    std::fs::write(&ref_path, "ref-value\n").unwrap();
    std::fs::set_permissions(&ref_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    service
        .put(
            http_config(
                "byref",
                vec![("X-Key".into(), file_slot(&ref_path))],
                McpAuth::None,
            ),
            None,
        )
        .await
        .unwrap();
    // An older daemon (after a downgrade) set the value again, in plaintext.
    let legacy = "mcp/stored/header/x-key";
    FileVault::open(&vault_dir)
        .unwrap()
        .put(legacy, &Secret::new("legacy-value"))
        .unwrap();

    keys.set_unavailable(Some("keychain locked"));
    let names = [CompactString::from("stored"), CompactString::from("byref")];
    let service = start();
    let resolved = service.specs_for(&names).await.unwrap();
    assert_eq!(resolved.specs.len(), 1, "the reference still resolves");
    assert_eq!(resolved.specs[0].name, "byref");
    assert_eq!(resolved.notices.len(), 1);
    assert_eq!(resolved.notices[0].code, "mcp_server_skipped");
    assert!(
        resolved.notices[0]
            .message
            .contains("the OS keychain is unavailable or locked"),
        "{}",
        resolved.notices[0].message
    );
    let kept = FileVault::open(&vault_dir).unwrap().get(legacy).unwrap();
    assert_eq!(
        kept.unwrap().expose(),
        "legacy-value",
        "the legacy file is kept"
    );
    let revision = service.get(&server_name("stored")).await.unwrap().revision;
    let refused = service
        .set_secret(server_name("stored"), slot(), Secret::new("new"), revision)
        .await
        .unwrap_err();
    assert!(
        refused.message.contains("OS keychain"),
        "{}",
        refused.message
    );

    keys.set_unavailable(None);
    let resolved = start().specs_for(&names).await.unwrap();
    assert_eq!(resolved.notices.len(), 0);
    assert_eq!(
        resolved.specs[0].transport,
        McpTransport::Http {
            url: "https://stored.example.com/mcp".into(),
            headers: vec![("X-Key".into(), "legacy-value".into())],
        }
    );
    assert!(
        FileVault::open(&vault_dir)
            .unwrap()
            .get(legacy)
            .unwrap()
            .is_none()
    );

    // A sealed value that no longer opens is skipped, and `secret set`
    // repairs it rather than failing on the value it would restore.
    let sealed = "mcp-value/stored/header/x-key";
    FileVault::open(&vault_dir)
        .unwrap()
        .put(sealed, &Secret::new("fleet-sealed:v2:AAAA"))
        .unwrap();
    let service = start();
    let resolved = service.specs_for(&names).await.unwrap();
    assert!(resolved.notices[0].message.contains("unreadable secret"));
    let revision = service.get(&server_name("stored")).await.unwrap().revision;
    service
        .set_secret(
            server_name("stored"),
            slot(),
            Secret::new("repaired"),
            revision,
        )
        .await
        .unwrap();
    let resolved = service.specs_for(&names).await.unwrap();
    assert_eq!(
        resolved.specs[0].transport,
        McpTransport::Http {
            url: "https://stored.example.com/mcp".into(),
            headers: vec![("X-Key".into(), "repaired".into())],
        }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remove_atomically_scrubs_session_and_project_selections() {
    let rig = Rig::new();
    rig.service
        .put(http_config("demo", Vec::new(), McpAuth::None), None)
        .await
        .unwrap();
    let session = SessionId::new();
    let project = ProjectId::new();
    let selection = PluginSelection {
        mcp_servers: vec![CompactString::from("demo")],
        ..PluginSelection::default()
    };
    rig.db
        .write(WriteCmd::Batch(vec![
            WriteCmd::PutPluginSelection {
                scope: SelectionScope::Session(session),
                record: SelectionRecord {
                    selection: selection.clone(),
                    generation: 4,
                },
            },
            WriteCmd::PutPluginSelection {
                scope: SelectionScope::Project(project),
                record: SelectionRecord {
                    selection,
                    generation: 8,
                },
            },
        ]))
        .await
        .unwrap();

    let conn = rusqlite::Connection::open(rig.dir.path().join("fleet.db")).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER remove_selection AFTER DELETE ON mcp_servers BEGIN
         DELETE FROM plugin_selections WHERE scope = 'project'; END;",
    )
    .unwrap();
    let error = rig.service.remove(server_name("demo")).await.unwrap_err();
    assert_eq!(error.code, fleet_protocol::ErrorCode::Conflict);
    assert_eq!(rig.service.list().await.unwrap().len(), 1);
    conn.execute_batch("DROP TRIGGER remove_selection").unwrap();
    drop(conn);
    rig.service.remove(server_name("demo")).await.unwrap();

    let session_record = rig
        .db
        .read(move |conn| fleet_store::plugins::selection(conn, SelectionScope::Session(session)))
        .await
        .unwrap()
        .unwrap();
    let project_record = rig
        .db
        .read(move |conn| fleet_store::plugins::selection(conn, SelectionScope::Project(project)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(session_record.selection.mcp_servers.len(), 0);
    assert_eq!(session_record.generation, 5);
    assert_eq!(project_record.selection.mcp_servers.len(), 0);
    assert_eq!(project_record.generation, 9);

    let readded = rig
        .service
        .put(http_config("demo", Vec::new(), McpAuth::None), None)
        .await
        .unwrap();
    assert_eq!(readded.revision, 2);
    let session_record = rig
        .db
        .read(move |conn| fleet_store::plugins::selection(conn, SelectionScope::Session(session)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(session_record.selection.mcp_servers.len(), 0);
}
