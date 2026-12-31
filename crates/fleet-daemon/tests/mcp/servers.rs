//! Catalog, vault isolation, revision races and the public client round trip.
#![expect(
    clippy::unwrap_used,
    reason = "tests fail at the first broken setup or contract assertion"
)]

use crate::test_tempdir as tempfile;

use std::collections::BTreeMap;
#[cfg(unix)]
use std::os::unix::fs::symlink;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use fleet_core::EndpointId;
use fleet_core::endpoint::{
    EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia, SecretRef,
};
use fleet_core::mcp_servers::{
    McpAuth, McpSecretSlotId, McpServerConfig, McpServerName, McpServerSource, McpServerStatus,
    McpServerTransport, SecretSlot,
};
use fleet_daemon::bus::{BusConfig, Delivery, EventBus};
use fleet_daemon::catalog_events::CatalogEvents;
use fleet_daemon::endpoints::{EndpointService, RoutingConfig};
use fleet_daemon::mcp_servers::McpServerService;
use fleet_daemon::secrets::SecretStore;
use fleet_daemon::secrets::vault::{FileVault, Vault};
use fleet_daemon::{DaemonConfig, DriverRegistry, Paths};
use fleet_harness::endpoint::Secret;
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{Catalog, Epoch, EventBody, SubscriptionFilter};
use fleet_protocol::routing::TestFailure;
use fleet_store::{Store, StoreConfig};
use tempfile::TempDir;

struct Rig {
    home: TempDir,
    dir: PathBuf,
    db: Store,
    vault: Arc<FileVault>,
    bus: EventBus,
    catalogs: CatalogEvents,
    service: McpServerService,
}
impl Rig {
    fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let dir = home.path().join("secrets");
        let db = Store::open(home.path().join("fleet.db"), StoreConfig::default()).unwrap();
        let vault = Arc::new(FileVault::open(&dir).unwrap());
        let bus = EventBus::new(Epoch(1), BusConfig::default());
        let catalogs = CatalogEvents::new(bus.clone(), Duration::ZERO, Duration::ZERO);
        let service = McpServerService::new(db.clone(), vault.clone(), catalogs.clone());
        Self {
            home,
            dir,
            db,
            vault,
            bus,
            catalogs,
            service,
        }
    }
    fn files(&self) -> usize {
        std::fs::read_dir(&self.dir).unwrap().count()
    }
}
fn name() -> McpServerName {
    "demo".parse().unwrap()
}
fn header() -> McpSecretSlotId {
    McpSecretSlotId::Header {
        name: "X-Key".into(),
    }
}
fn config() -> McpServerConfig {
    McpServerConfig {
        name: name(),
        description: None,
        transport: McpServerTransport::Http {
            url: "https://example.com/mcp".into(),
            headers: vec![("X-Key".into(), SecretSlot::Unset)],
        },
        auth: McpAuth::None,
        source: McpServerSource::User,
    }
}
fn changed_url(config: &mut McpServerConfig) {
    let McpServerTransport::Http { url, .. } = &mut config.transport else {
        panic!("HTTP config")
    };
    *url = "https://example.com/other-path".into();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn put_replace_conflicts_and_stored_claims_are_enforced() {
    let rig = Rig::new();
    let mut forged = config();
    *forged.slot_mut(&header()).unwrap() = SecretSlot::Stored;
    assert_eq!(
        rig.service.put(forged, None).await.unwrap_err().code,
        ErrorCode::InvalidRequest
    );
    assert_eq!(rig.service.list().await.unwrap(), []);
    let first = rig.service.put(config(), None).await.unwrap();
    assert_eq!(first.revision, 1);
    assert!(matches!(first.status, McpServerStatus::NeedsValue { .. }));
    assert_eq!(
        rig.service.put(config(), None).await.unwrap_err().code,
        ErrorCode::Conflict
    );
    assert_eq!(
        rig.service.put(config(), Some(42)).await.unwrap_err().code,
        ErrorCode::Conflict
    );
    let mut edit = first.config;
    edit.description = Some("edited".into());
    let second = rig.service.put(edit, Some(1)).await.unwrap();
    assert_eq!(second.revision, 2);
    assert_eq!(second.created_at, first.created_at);
    let mut edit = second.config;
    *edit.slot_mut(&header()).unwrap() = SecretSlot::Stored;
    assert_eq!(
        rig.service.put(edit, Some(2)).await.unwrap_err().code,
        ErrorCode::InvalidRequest
    );
    assert_eq!(rig.files(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn edit_shaped_target_change_clears_stored_values_and_stale_set_writes_nothing() {
    let rig = Rig::new();
    let first = rig.service.put(config(), None).await.unwrap();
    let stored = rig
        .service
        .set_secret(
            name(),
            header(),
            Secret::new("old-target-value"),
            first.revision,
        )
        .await
        .unwrap();
    assert_eq!(stored.revision, 2);
    assert_eq!(stored.status, McpServerStatus::Ready);
    assert_eq!(rig.files(), 1);
    let mut edit = stored.config;
    changed_url(&mut edit);
    let replaced = rig.service.put(edit, Some(stored.revision)).await.unwrap();
    assert!(matches!(replaced.config.slots()[0].1, SecretSlot::Unset));
    assert_eq!(rig.files(), 0);
    assert_eq!(
        rig.service
            .set_secret(
                name(),
                header(),
                Secret::new("stale-secret"),
                stored.revision
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    assert_eq!(rig.files(), 0);
    let current = rig
        .service
        .set_secret(
            name(),
            header(),
            Secret::new("new-target-value"),
            replaced.revision,
        )
        .await
        .unwrap();
    let replaced_secret = rig
        .service
        .set_secret(name(), header(), Secret::new("rotated"), current.revision)
        .await
        .unwrap();
    assert_eq!(replaced_secret.revision, current.revision + 1);
    assert_eq!(rig.files(), 1);
    rig.service.remove(name()).await.unwrap();
    assert_eq!(rig.files(), 0);
    assert_eq!(
        rig.service.get(&name()).await.unwrap_err().code,
        ErrorCode::NotFound
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stdio_command_and_argument_edits_clear_values_but_metadata_edits_keep_them() {
    for change_command in [true, false] {
        let rig = Rig::new();
        let mut cfg = config();
        cfg.transport = McpServerTransport::Stdio {
            command: "npx".into(),
            args: vec!["one".into()],
            env: vec![("KEY".into(), SecretSlot::Unset)],
        };
        let id = McpSecretSlotId::Env { key: "KEY".into() };
        let entry = rig.service.put(cfg, None).await.unwrap();
        let entry = rig
            .service
            .set_secret(
                name(),
                id.clone(),
                Secret::new("stdio-value"),
                entry.revision,
            )
            .await
            .unwrap();
        let mut edit = entry.config;
        edit.description = Some("metadata".into());
        let entry = rig.service.put(edit, Some(entry.revision)).await.unwrap();
        assert_eq!(rig.files(), 1);
        let mut edit = entry.config;
        let McpServerTransport::Stdio { command, args, .. } = &mut edit.transport else {
            panic!("stdio")
        };
        if change_command {
            *command = "other".into();
        } else {
            args.push("two".into());
        }
        let mut entry = rig.service.put(edit, Some(entry.revision)).await.unwrap();
        assert_eq!(entry.config.slot_mut(&id), Some(&mut SecretSlot::Unset));
        assert_eq!(rig.files(), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn secret_mutations_serialize_and_clear_requires_the_current_revision() {
    let rig = Rig::new();
    let entry = rig.service.put(config(), None).await.unwrap();
    let (a, b) = tokio::join!(
        rig.service
            .set_secret(name(), header(), Secret::new("first"), entry.revision),
        rig.service
            .set_secret(name(), header(), Secret::new("second"), entry.revision)
    );
    assert_ne!(a.is_ok(), b.is_ok());
    let (ok, error) = if let Ok(ok) = a {
        (ok, b.unwrap_err())
    } else {
        (b.unwrap(), a.unwrap_err())
    };
    assert_eq!(error.code, ErrorCode::Conflict);
    assert_eq!(rig.files(), 1);
    assert_eq!(
        rig.service
            .clear_secret(name(), header(), entry.revision)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    assert_eq!(rig.files(), 1);
    let cleared = rig
        .service
        .clear_secret(name(), header(), ok.revision)
        .await
        .unwrap();
    assert_eq!(cleared.revision, ok.revision + 1);
    assert!(matches!(cleared.status, McpServerStatus::NeedsValue { .. }));
    assert_eq!(rig.files(), 0);
    // A dropped slot cannot leave an orphan behind for a later remove.
    let entry = rig
        .service
        .set_secret(name(), header(), Secret::new("dropped"), cleared.revision)
        .await
        .unwrap();
    let mut edit = entry.config;
    let McpServerTransport::Http { headers, .. } = &mut edit.transport else {
        panic!("HTTP")
    };
    headers.clear();
    rig.service.put(edit, Some(entry.revision)).await.unwrap();
    assert_eq!(rig.files(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_refs_into_vault_are_refused_for_mcp_and_endpoint_consumers() {
    let rig = Rig::new();
    rig.vault
        .put("mcp/demo/header/x-key", &Secret::new("private-value"))
        .unwrap();
    let path = rig.dir.join(FileVault::filename("mcp/demo/header/x-key"));
    let root = rig.home.path();
    let alias = root.join("alias");
    #[cfg(unix)]
    symlink(&rig.dir, &alias).unwrap();
    #[cfg(windows)]
    fleet_core::win_fs::create_ntfs_junction(&alias, &rig.dir).unwrap();
    let link = root.join("entry-link");
    // Skip file symlink only on Windows ERROR_PRIVILEGE_NOT_HELD (1314).
    #[cfg(unix)]
    let r = symlink(&path, &link);
    #[cfg(windows)]
    let r = std::os::windows::fs::symlink_file(&path, &link);
    assert!(r.is_ok() || (cfg!(windows) && r.as_ref().unwrap_err().raw_os_error() == Some(1314)));
    std::fs::create_dir(root.join("other")).unwrap();
    // A hard link outside the vault is the same file: matched by inode.
    let hard = root.join("hard-link");
    std::fs::hard_link(&path, &hard).unwrap();
    let paths = [
        hard,
        path.clone(),
        alias.join(path.file_name().unwrap()),
        link,
        root.join("other/../secrets")
            .join(path.file_name().unwrap()),
    ];
    let resolver = Arc::new(SecretStore::new().with_vault_dir(&rig.dir));
    let endpoints = Arc::new(
        EndpointService::new(
            rig.db.clone(),
            resolver.clone(),
            RoutingConfig::default(),
            rig.catalogs.clone(),
        )
        .await
        .unwrap(),
    );
    for path in paths {
        if r.is_err() && path.ends_with("entry-link") {
            continue;
        }
        let reference = SecretRef(format!("file:{}", path.display()).into());
        let mut cfg = config();
        *cfg.slot_mut(&header()).unwrap() = SecretSlot::Ref(reference.clone());
        // Configs can hold refs, but the shared resolver never exposes vault values.
        cfg.validate().unwrap();
        assert!(resolver.resolve(&reference).await.is_err());
        let id = EndpointId::new();
        endpoints
            .put(EndpointProfile {
                id,
                name: id.to_string().into(),
                api: EndpointApi::Anthropic,
                base_url: "http://127.0.0.1:9".into(),
                auth: EndpointAuth::Bearer { secret: reference },
                headers: BTreeMap::new(),
                model_map: BTreeMap::new(),
                compat: EndpointCompat::default(),
                via: EndpointVia::Gateway,
            })
            .await
            .unwrap();
        let probe = endpoints.test(id).await.unwrap();
        assert_eq!(probe.failure, Some(TestFailure::Credentials));
        assert!(probe.status.is_none(), "no request was sent");
        assert!(!format!("{probe:?}").contains("private-value"));
        if path.ends_with("hard-link") {
            std::fs::remove_file(&path).unwrap();
        }
    }
    endpoints.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_secret_reaches_database_kv_events_debug_or_tracing() {
    let logs = crate::logs();
    let rig = Rig::new();
    let mut sub = rig
        .bus
        .subscribe(
            SubscriptionFilter {
                include_catalogs: true,
                ..SubscriptionFilter::default()
            },
            None,
        )
        .unwrap();
    let value = "mcp-secret-scan-7c046a9f";
    let entry = rig.service.put(config(), None).await.unwrap();
    let entry = rig
        .service
        .set_secret(name(), header(), Secret::new(value), entry.revision)
        .await
        .unwrap();
    assert_eq!(
        rig.vault
            .get("mcp-value/demo/header/x-key")
            .unwrap()
            .unwrap()
            .expose(),
        value,
        "non-vacuous: value was stored"
    );
    assert!(!serde_json::to_string(&entry).unwrap().contains(value));
    assert!(!format!("{entry:?} {:?}", rig.service).contains(value));
    rig.service.remove(name()).await.unwrap();
    let mut events = Vec::new();
    loop {
        let delivery = tokio::time::timeout(Duration::from_secs(5), sub.next())
            .await
            .unwrap()
            .unwrap();
        if let Delivery::Event(event) = delivery {
            events.push(format!("{:?}", event.body));
            if matches!(&*event.body, EventBody::CatalogChanged(Catalog::McpServers)) {
                break;
            }
        }
    }
    assert!(events.iter().all(|text| !text.contains(value)));
    let kv: Vec<Vec<u8>> = rig
        .db
        .read(|conn| {
            let mut stmt = conn.prepare("SELECT value FROM kv")?;
            Ok(stmt
                .query_map([], |row| row.get(0))?
                .collect::<Result<_, _>>()?)
        })
        .await
        .unwrap();
    assert!(kv.iter().all(|bytes| {
        !bytes
            .windows(value.len())
            .any(|window| window == value.as_bytes())
    }));
    for file in ["fleet.db", "fleet.db-wal", "fleet.db-shm"] {
        if let Ok(bytes) = std::fs::read(rig.home.path().join(file)) {
            assert!(
                !bytes
                    .windows(value.len())
                    .any(|window| window == value.as_bytes()),
                "secret in {file}"
            );
        }
    }
    tracing::trace!("MCP secret capture is active");
    let captured = String::from_utf8(logs.0.lock().clone()).unwrap();
    assert!(captured.contains("MCP secret capture is active"));
    assert!(!captured.contains(value));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_catalog_roundtrip_against_test_daemon() {
    use fleet_client::{Client, Paths as ClientPaths};
    use fleet_daemon::server::{Server, ServerOptions};
    let home = tempfile::tempdir().unwrap();
    let paths = Paths::new(home.path());
    let kernel = fleet_daemon::test_support::open(
        paths,
        DaemonConfig::default(),
        DriverRegistry::new(),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let server = Server::bind(kernel.clone(), ServerOptions::default())
        .await
        .unwrap();
    let stop = server.stop_token();
    let task = tokio::spawn(server.run());
    let client = Client::connect(&ClientPaths::new(home.path()))
        .await
        .unwrap();
    assert_eq!(client.list_mcp_servers().await.unwrap(), []);
    let first = client.put_mcp_server(config(), None).await.unwrap();
    assert_eq!(client.get_mcp_server(name()).await.unwrap(), first);
    let entry = client
        .set_mcp_server_secret(name(), header(), "client-value", first.revision)
        .await
        .unwrap();
    assert_eq!(entry.revision, first.revision + 1);
    assert_eq!(
        client.list_mcp_servers().await.unwrap(),
        std::slice::from_ref(&entry)
    );
    let entry = client
        .clear_mcp_server_secret(name(), header(), entry.revision)
        .await
        .unwrap();
    assert!(matches!(entry.status, McpServerStatus::NeedsValue { .. }));
    client.remove_mcp_server(name()).await.unwrap();
    assert_eq!(client.list_mcp_servers().await.unwrap(), []);
    drop(client);
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    drop(kernel);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removing_and_recreating_a_name_never_reuses_a_secret_revision() {
    let rig = Rig::new();
    let old = rig.service.put(config(), None).await.unwrap();
    rig.service.remove(name()).await.unwrap();
    // A new service uses durable metadata, not an in-memory generation cache.
    let service = McpServerService::new(rig.db.clone(), rig.vault.clone(), rig.catalogs.clone());
    let mut replacement = config();
    changed_url(&mut replacement);
    let replacement = service.put(replacement, None).await.unwrap();
    assert!(
        replacement.revision > old.revision,
        "a removed name must not reuse its old revision"
    );
    assert_eq!(
        service
            .set_secret(
                name(),
                header(),
                Secret::new("old-target-secret"),
                old.revision
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    assert_eq!(rig.files(), 0);
}

/// A vault whose deletes fail: the catalog write must still commit, and the
/// slot must read `unset` (never `stored` without its value).
#[derive(Debug)]
struct FailingDeletes(Arc<FileVault>);
impl Vault for FailingDeletes {
    fn put(&self, id: &str, value: &Secret) -> Result<(), fleet_daemon::secrets::SecretError> {
        self.0.put(id, value)
    }
    fn get(&self, id: &str) -> Result<Option<Secret>, fleet_daemon::secrets::SecretError> {
        self.0.get(id)
    }
    fn delete(&self, _id: &str) -> Result<(), fleet_daemon::secrets::SecretError> {
        Err(fleet_daemon::secrets::SecretError::Unavailable(
            "injected".into(),
        ))
    }
}

#[tokio::test]
async fn credential_io_releases_selection_lock_and_restores_on_scan_error() {
    use fleet_core::plugins::SelectionRecord;
    use fleet_daemon::secrets::SecretError;
    use fleet_store::{SelectionScope, WriteCmd};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug, Default)]
    struct Probe {
        lock: Arc<tokio::sync::Mutex<()>>,
        writes: AtomicUsize,
    }
    impl Vault for Probe {
        fn get(&self, _: &str) -> Result<Option<Secret>, SecretError> {
            assert!(self.lock.try_lock().is_ok());
            Ok(None)
        }
        fn put(&self, _: &str, _: &Secret) -> Result<(), SecretError> {
            assert!(self.lock.try_lock().is_ok());
            self.writes.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
        fn delete(&self, _: &str) -> Result<(), SecretError> {
            assert!(self.lock.try_lock().is_ok());
            assert_eq!(self.writes.fetch_add(1, Ordering::Relaxed), 1);
            Ok(())
        }
    }

    let rig = Rig::new();
    let vault = Arc::new(Probe::default());
    let service = McpServerService::new_with_selection(
        rig.db.clone(),
        vault.clone(),
        rig.catalogs.clone(),
        Arc::new(SecretStore::new()),
        Arc::clone(&vault.lock),
    );
    let entry = service.put(config(), None).await.unwrap();
    let mut record = SelectionRecord {
        generation: u64::MAX,
        ..Default::default()
    };
    record.selection.mcp_servers.push("demo".into());
    let scope = SelectionScope::Session(fleet_core::SessionId::new());
    rig.db
        .write(WriteCmd::PutPluginSelection { scope, record })
        .await
        .unwrap();
    let set = service.set_secret(name(), header(), Secret::new("fixture"), entry.revision);
    assert_eq!(set.await.unwrap_err().code, ErrorCode::Conflict);
    assert_eq!(vault.writes.load(Ordering::Relaxed), 2);
    assert_eq!(service.list().await.unwrap()[0].revision, entry.revision);
}

#[tokio::test]
async fn vault_deletes_run_after_the_row_commits() {
    let rig = Rig::new();
    let service = McpServerService::new(
        rig.db.clone(),
        Arc::new(FailingDeletes(rig.vault.clone())),
        rig.catalogs.clone(),
    );
    let set = |service: McpServerService, revision| async move {
        service
            .set_secret(name(), header(), Secret::new("value-1"), revision)
            .await
            .unwrap()
    };
    let entry = service.put(config(), None).await.unwrap();
    let entry = set(service.clone(), entry.revision).await;

    // clear: committed although the delete failed.
    let cleared = service
        .clear_secret(name(), header(), entry.revision)
        .await
        .unwrap();
    assert!(matches!(
        cleared
            .config
            .slots()
            .into_iter()
            .find(|(id, _)| *id == header()),
        Some((_, SecretSlot::Unset))
    ));
    assert_eq!(
        service.get(&name()).await.unwrap().revision,
        cleared.revision
    );

    // target-changing put: committed, slot unset.
    let entry = set(service.clone(), cleared.revision).await;
    let mut moved = entry.config.clone();
    changed_url(&mut moved);
    let moved = service.put(moved, Some(entry.revision)).await.unwrap();
    assert!(matches!(
        moved
            .config
            .slots()
            .into_iter()
            .find(|(id, _)| *id == header()),
        Some((_, SecretSlot::Unset))
    ));

    // remove: committed although the delete failed.
    service.remove(name()).await.unwrap();
    assert!(service.get(&name()).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_secret_without_client_id_is_rejected_before_vault_write() {
    let rig = Rig::new();
    let mut oauth = config();
    oauth.auth = McpAuth::OAuth {
        scopes: vec![],
        client_id: None,
        client_secret: SecretSlot::Unset,
        callback: None,
    };
    let original = rig.service.put(oauth, None).await.unwrap();
    let error = rig
        .service
        .set_secret(
            name(),
            McpSecretSlotId::ClientSecret,
            Secret::new("client-secret-must-not-be-written"),
            original.revision,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidRequest);
    assert!(
        error
            .message
            .contains("OAuth client secret requires a client id")
    );
    assert_eq!(rig.files(), 0);
    assert_eq!(rig.service.get(&name()).await.unwrap(), original);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_oauth_url_the_auth_route_cannot_carry_is_refused_on_write() {
    let rig = Rig::new();
    for url in [
        "https://example.com/mcp;v=1",
        "https://example.com/mcp%2Ftools",
    ] {
        let mut oauth = config();
        oauth.transport = McpServerTransport::Http {
            url: url.into(),
            headers: vec![],
        };
        oauth.auth = McpAuth::OAuth {
            scopes: vec![],
            client_id: None,
            client_secret: SecretSlot::Unset,
            callback: None,
        };
        let error = rig.service.put(oauth.clone(), None).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidRequest, "{url}");
        assert!(
            error.message.contains("auth route"),
            "{url}: {}",
            error.message
        );
        // The same URL without OAuth is reached directly and stays allowed.
        oauth.auth = McpAuth::None;
        rig.service.put(oauth, None).await.unwrap();
        rig.service.remove(name()).await.unwrap();
    }
}
