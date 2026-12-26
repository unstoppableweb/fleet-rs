//! Atomic migration of importer-owned Canopy MCP wrappers.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use fleet_core::ProjectId;
use fleet_core::event::TurnInput;
use fleet_core::import::{
    ImportItemId, ImportOptions, ImportOutcome, ImportPlan, ImportSourceKind, ImportState,
};
use fleet_core::mcp_servers::{
    McpAuth, McpServerConfig, McpServerEntry, McpServerName, McpServerSource, McpServerStatus,
    McpServerTransport, SecretSlot,
};
use fleet_core::model::{HarnessKind, HarnessRef, SessionState};
use fleet_core::plugins::{PluginSelection, PluginSource, SkillRef};
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::plugins::SelectionChange;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_harness::{EventSink, HarnessDriver, HarnessError, HarnessSession, SessionSpec};
use fleet_proc::Supervisor;
use fleet_protocol::request::CreateSession;
use rusqlite::Connection;
use serde_json::{Value, json};
use tempfile::TempDir;

const CANOPY: ImportSourceKind = ImportSourceKind::Canopy;
const PLUGIN: &str = "canopy-mcp-search";
const SEARCH_ITEM: &str = "mcp:search-tool/default";
const MIGRATION_ID: &str = "mcp_migration:canopy-mcp-search";
const SOURCE_SECRET: &str = "fixture-only-mcp-source-value-27bd";

#[derive(Debug)]
struct FakeMcpDriver(FakeDriver);

#[async_trait::async_trait]
impl HarnessDriver for FakeMcpDriver {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn capabilities(&self, agent: Option<&str>) -> fleet_core::Capabilities {
        let mut capabilities = self.0.capabilities(agent);
        capabilities.mcp_stdio = true;
        capabilities.mcp_http = true;
        capabilities
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        self.0.open(spec, sink).await
    }
}

struct Rig {
    _temp: TempDir,
    root: PathBuf,
    canopy: PathBuf,
    kernel: Arc<Kernel>,
}

impl Rig {
    async fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let canopy = root.join("canopy-fixture");
        write_canopy(&canopy);
        // Keep the configured spelling: on macOS the temporary root's
        // `/var` prefix differs from its canonical `/private/var` spelling.
        let fleet_home = temp.path().join("fleet");
        let drivers = DriverRegistry::new().with(Arc::new(FakeMcpDriver(FakeDriver::new(
            FakeConfig::default(),
        ))));
        let kernel = fleet_daemon::test_support::open(
            Paths::new(fleet_home),
            DaemonConfig {
                fetch_interval: Duration::from_hours(24),
                canopy_roots: Some(Vec::new()),
                ..DaemonConfig::default()
            },
            drivers,
            Supervisor::new(),
        )
        .await
        .unwrap();
        Self {
            _temp: temp,
            root,
            canopy,
            kernel,
        }
    }

    fn staging(&self) -> PathBuf {
        self.kernel.deps.paths.home.join("imports/canopy")
    }

    async fn scan(&self) -> ImportPlan {
        self.kernel
            .imports
            .scan(CANOPY, &self.canopy)
            .await
            .unwrap()
    }

    async fn apply(&self, id: &str, options: ImportOptions) -> fleet_core::import::ImportReport {
        self.kernel
            .imports
            .apply(
                &RequestCtx::internal(),
                CANOPY,
                &self.canopy,
                vec![ImportItemId::new(id)],
                options,
            )
            .await
            .unwrap()
    }

    async fn stage(&self, plugin: &str, source_item: &str, wrapper_mcp: Value) -> PathBuf {
        let wrapper = self.staging().join(plugin);
        let tree = wrapper.join("plugin");
        std::fs::create_dir_all(tree.join(".claude-plugin")).unwrap();
        std::fs::create_dir_all(tree.join("skills/legacy-skill")).unwrap();
        std::fs::write(
            tree.join(".claude-plugin/plugin.json"),
            serde_json::to_vec(&json!({"name": plugin, "description": "legacy wrapper"})).unwrap(),
        )
        .unwrap();
        std::fs::write(
            tree.join("skills/legacy-skill/SKILL.md"),
            "---\nname: legacy-skill\n---\nfixture wrapper skill\n",
        )
        .unwrap();
        std::fs::write(
            tree.join(".mcp.json"),
            serde_json::to_vec_pretty(&wrapper_mcp).unwrap(),
        )
        .unwrap();
        std::fs::write(
            wrapper.join("import.json"),
            serde_json::to_vec_pretty(&json!({
                "version": 1,
                "source": "canopy",
                "items": [source_item],
            }))
            .unwrap(),
        )
        .unwrap();
        self.kernel
            .deps
            .plugins
            .add(PluginSource::Path {
                path: tree.clone(),
                root: None,
            })
            .await
            .unwrap();
        tree
    }

    async fn select_project(&self, project: ProjectId, plugin: &str) {
        self.kernel
            .deps
            .plugins
            .change_project_selection(project, SelectionChange::Replace(selection(plugin)))
            .await
            .unwrap();
    }

    async fn create_session(&self, plugin: &str) -> fleet_core::model::Session {
        let cwd = self.root.join("work");
        std::fs::create_dir_all(&cwd).unwrap();
        self.kernel
            .sessions
            .create(
                &RequestCtx::internal(),
                CreateSession {
                    labels: fleet_core::session_labels::SessionLabels::default(),
                    select: None,
                    speed: None,
                    mcp_servers: None,
                    harness: HarnessRef {
                        kind: HarnessKind::Fake,
                        agent: Some("fake".into()),
                    },
                    worktree: None,
                    cwd: Some(cwd),
                    model: None,
                    reasoning_effort: None,
                    permission_mode: None,
                    endpoint: None,
                    title: Some("migration fixture".into()),
                    initial_prompt: None,
                    no_endpoint: false,
                    plugins: Some(vec![plugin.into()]),
                    disabled_skills: vec![SkillRef {
                        plugin: plugin.into(),
                        skill: "legacy-skill".into(),
                    }],
                },
            )
            .await
            .unwrap()
    }

    async fn add_foreign_plugin(&self, plugin: &str) {
        let tree = self.root.join("foreign").join(plugin);
        std::fs::create_dir_all(tree.join(".claude-plugin")).unwrap();
        std::fs::write(
            tree.join(".claude-plugin/plugin.json"),
            serde_json::to_vec(&json!({"name": plugin, "description": "made by hand"})).unwrap(),
        )
        .unwrap();
        self.kernel
            .deps
            .plugins
            .add(fleet_core::plugins::PluginSource::Path {
                path: tree,
                root: None,
            })
            .await
            .unwrap();
    }
}

fn selection(plugin: &str) -> PluginSelection {
    let mut selection = PluginSelection {
        enabled: vec![plugin.into()],
        disabled_skills: vec![SkillRef {
            plugin: plugin.into(),
            skill: "legacy-skill".into(),
        }],
        ..PluginSelection::default()
    };
    selection.normalize();
    selection
}

fn write_canopy(root: &Path) {
    let servers = root.join("mcp-servers");
    std::fs::create_dir_all(&servers).unwrap();
    let index = json!({
        "version": 1,
        "servers": [{"id": "search-tool"}, {"id": "oauth"}],
    });
    std::fs::write(
        servers.join("index.json"),
        serde_json::to_vec_pretty(&index).unwrap(),
    )
    .unwrap();
    let search = json!({
        "version": 1,
        "server": {
            "definition": {
                "id": "search-tool", "name": "Search", "description": "Search fixture",
                "type": "command", "command": "npx", "args": ["-y", "search-mcp"]
            },
            "configs": [{
                "id": "default", "name": "default", "enabled": true,
                "envVars": {"API_KEY": SOURCE_SECRET}, "extraArgs": [], "extraHeaders": {}
            }]
        }
    });
    std::fs::write(
        servers.join("server-search-tool.json"),
        serde_json::to_vec_pretty(&search).unwrap(),
    )
    .unwrap();
    let oauth = json!({
        "version": 1,
        "server": {
            "definition": {
                "id": "oauth", "name": "OAuth Search", "description": "OAuth fixture",
                "type": "http", "url": "https://oauth.example.test/mcp",
                "oauth": {
                    "clientId": "public-client-id", "clientSecret": "fixture-only-oauth-secret",
                    "scopes": ["tools.read", "tools.write"],
                    "vendorRegisteredRedirect": true, "callbackPort": 3118
                }
            },
            "configs": [{
                "id": "default", "name": "default", "enabled": true,
                "envVars": {}, "extraArgs": [], "extraHeaders": {"X-Trace": "fixture-only-header"}
            }]
        }
    });
    std::fs::write(
        servers.join("server-oauth.json"),
        serde_json::to_vec_pretty(&oauth).unwrap(),
    )
    .unwrap();
}

fn valid_stdio_wrapper() -> Value {
    json!({"mcpServers": {"search": {
        "command": "npx", "args": ["-y", "search-mcp"],
        "env": {"API_KEY": "${FLEET_MCP_SEARCH_API_KEY}"}
    }}})
}

fn search_server_config() -> McpServerConfig {
    McpServerConfig {
        name: McpServerName::new("search").unwrap(),
        description: Some("user-owned server".into()),
        transport: McpServerTransport::Stdio {
            command: "user-search".into(),
            args: Vec::new(),
            env: Vec::new(),
        },
        auth: McpAuth::None,
        source: McpServerSource::User,
    }
}

fn item<'a>(plan: &'a ImportPlan, id: &str) -> &'a fleet_core::import::ImportItem {
    plan.item(&ImportItemId::new(id)).unwrap_or_else(|| {
        panic!(
            "no item {id}; found {:?}",
            plan.items
                .iter()
                .map(|item| item.id.as_str())
                .collect::<Vec<_>>()
        )
    })
}

fn tree_snapshot(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn visit(root: &Path, current: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in std::fs::read_dir(current).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                visit(root, &path, out);
            } else {
                out.insert(
                    path.strip_prefix(root).unwrap().to_owned(),
                    std::fs::read(path).unwrap(),
                );
            }
        }
    }
    let mut out = BTreeMap::new();
    visit(root, root, &mut out);
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn migration_rewrites_project_and_two_session_selections_and_settles_live_fake_next_turn() {
    let logs = super::logs();
    let rig = Rig::new().await;
    rig.stage(PLUGIN, SEARCH_ITEM, valid_stdio_wrapper()).await;
    let project = fleet_daemon::test_support::selection_project(&rig.kernel)
        .await
        .unwrap();
    rig.select_project(project, PLUGIN).await;
    let before_project = rig
        .kernel
        .deps
        .plugins
        .project_selection(project)
        .await
        .unwrap();
    let live = rig.create_session(PLUGIN).await;
    let stopped = rig.create_session(PLUGIN).await;
    rig.kernel.sessions.stop(stopped.id).await.unwrap();
    let before_live = rig
        .kernel
        .deps
        .plugins
        .session_selection(live.id)
        .await
        .unwrap()
        .unwrap();
    let before_stopped = rig
        .kernel
        .deps
        .plugins
        .session_selection(stopped.id)
        .await
        .unwrap()
        .unwrap();
    super::until_real(
        "live fake session to settle its initial selection",
        async || {
            rig.kernel
                .sessions
                .get(live.id)
                .await
                .is_ok_and(|session| session.state == SessionState::Idle)
                && !rig.kernel.sessions.plugins(live.id).await.unwrap().pending
        },
    )
    .await;
    let source_before = tree_snapshot(&rig.canopy);
    let plan = rig.scan().await;
    assert_eq!(item(&plan, MIGRATION_ID).state, ImportState::New);
    assert_eq!(
        item(&plan, MIGRATION_ID).fleet_ref.as_deref(),
        Some("search")
    );
    let visible_plan = format!("{plan:?}");
    for secret in [
        SOURCE_SECRET,
        "fixture-only-oauth-secret",
        "fixture-only-header",
    ] {
        assert!(!visible_plan.contains(secret), "secret in plan: {secret}");
    }

    let report = rig.apply(MIGRATION_ID, ImportOptions::default()).await;
    assert_eq!(report.results[0].outcome, ImportOutcome::Imported);
    assert_eq!(report.results[0].fleet_ref.as_deref(), Some("search"));
    assert!(rig.kernel.deps.plugins.get(PLUGIN).await.is_err());
    let entry = rig
        .kernel
        .deps
        .mcp_servers
        .get(&McpServerName::new("search").unwrap())
        .await
        .unwrap();
    assert!(matches!(entry.status, McpServerStatus::Ready));
    let visible_entry = serde_json::to_string(&entry).unwrap();
    for secret in [
        SOURCE_SECRET,
        "fixture-only-oauth-secret",
        "fixture-only-header",
    ] {
        assert!(!visible_entry.contains(secret), "secret in entry: {secret}");
        for suffix in ["", "-wal", "-shm"] {
            let database = PathBuf::from(format!("{}{suffix}", rig.kernel.deps.paths.db.display()));
            if let Ok(bytes) = std::fs::read(&database) {
                assert!(
                    !bytes
                        .windows(secret.len())
                        .any(|window| window == secret.as_bytes()),
                    "secret in {}",
                    database.display()
                );
            }
        }
    }
    assert!(matches!(
        &entry.config.source,
        McpServerSource::Import { tool, item } if tool == "canopy" && item == SEARCH_ITEM
    ));
    let project_after = rig
        .kernel
        .deps
        .plugins
        .project_selection(project)
        .await
        .unwrap();
    assert_eq!(project_after.generation, before_project.generation + 1);
    assert_eq!(
        project_after.selection.enabled,
        Vec::<compact_str::CompactString>::new()
    );
    assert_eq!(project_after.selection.mcp_servers, ["search"]);
    assert_eq!(
        project_after.selection.disabled_skills,
        Vec::<SkillRef>::new()
    );
    for session in [live.id, stopped.id] {
        let after = rig
            .kernel
            .deps
            .plugins
            .session_selection(session)
            .await
            .unwrap()
            .unwrap();
        let before = if session == live.id {
            &before_live
        } else {
            &before_stopped
        };
        assert_eq!(after.generation, before.generation + 1);
        assert_eq!(
            after.selection.enabled,
            Vec::<compact_str::CompactString>::new()
        );
        assert_eq!(after.selection.mcp_servers, ["search"]);
        assert_eq!(after.selection.disabled_skills, Vec::<SkillRef>::new());
    }
    assert!(rig.kernel.sessions.plugins(live.id).await.unwrap().pending);
    assert_eq!(tree_snapshot(&rig.canopy), source_before);
    let captured_logs = String::from_utf8(logs.0.lock().clone()).unwrap();
    for secret in [
        SOURCE_SECRET,
        "fixture-only-oauth-secret",
        "fixture-only-header",
    ] {
        assert!(!captured_logs.contains(secret), "secret in logs: {secret}");
    }

    let turn = rig
        .kernel
        .sessions
        .send_turn(
            &RequestCtx::internal(),
            live.id,
            TurnInput::text("settle the migrated selection"),
        )
        .await
        .unwrap();
    super::wait::turn_ended(&rig.kernel, live.id, turn).await;
    super::until_real("live fake session to settle the migration", async || {
        !rig.kernel.sessions.plugins(live.id).await.unwrap().pending
    })
    .await;
    assert_eq!(
        rig.kernel
            .sessions
            .plugins(live.id)
            .await
            .unwrap()
            .selection
            .mcp_servers,
        ["search"]
    );

    // The original ledger remains and still classifies a retry as imported.
    let again = rig.apply(MIGRATION_ID, ImportOptions::default()).await;
    assert_eq!(again.results[0].outcome, ImportOutcome::AlreadyImported);
    assert_eq!(again.results[0].fleet_ref.as_deref(), Some("search"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn migration_rolls_back_a_late_sql_failure_and_retry_commits_everything() {
    let rig = Rig::new().await;
    rig.stage(PLUGIN, SEARCH_ITEM, valid_stdio_wrapper()).await;
    let project = fleet_daemon::test_support::selection_project(&rig.kernel)
        .await
        .unwrap();
    rig.select_project(project, PLUGIN).await;
    let session = rig.create_session(PLUGIN).await;
    let project_before = rig
        .kernel
        .deps
        .plugins
        .project_selection(project)
        .await
        .unwrap();
    let session_before = rig
        .kernel
        .deps
        .plugins
        .session_selection(session.id)
        .await
        .unwrap()
        .unwrap();

    sqlite(
        &rig.kernel.deps.paths.db,
        "CREATE TRIGGER fail_mcp_migration BEFORE DELETE ON plugins WHEN OLD.name = 'canopy-mcp-search' BEGIN SELECT RAISE(ABORT, 'injected migration failure'); END;",
    );
    let failed = rig.apply(MIGRATION_ID, ImportOptions::default()).await;
    assert_eq!(failed.results[0].outcome, ImportOutcome::Failed);
    assert!(
        failed.results[0]
            .message
            .as_deref()
            .unwrap_or_default()
            .contains("injected migration failure")
    );
    assert_eq!(
        rig.kernel.deps.mcp_servers.list().await.unwrap(),
        Vec::<McpServerEntry>::new()
    );
    assert!(rig.kernel.deps.plugins.get(PLUGIN).await.is_ok());
    assert_eq!(
        rig.kernel
            .deps
            .plugins
            .project_selection(project)
            .await
            .unwrap(),
        project_before
    );
    assert_eq!(
        rig.kernel
            .deps
            .plugins
            .session_selection(session.id)
            .await
            .unwrap()
            .unwrap(),
        session_before
    );

    sqlite(
        &rig.kernel.deps.paths.db,
        "DROP TRIGGER fail_mcp_migration;",
    );
    for step in [
        "AFTER INSERT ON mcp_servers BEGIN DELETE FROM plugin_selections WHERE scope = 'session'; END",
        "BEFORE INSERT ON mcp_servers BEGIN SELECT RAISE(IGNORE); END",
        "BEFORE UPDATE ON plugin_selections WHEN OLD.scope = 'session' BEGIN SELECT RAISE(IGNORE); END",
        "BEFORE DELETE ON plugins BEGIN SELECT RAISE(IGNORE); END",
    ] {
        sqlite(
            &rig.kernel.deps.paths.db,
            &format!("CREATE TRIGGER omit_step {step};"),
        );
        let incomplete = rig.apply(MIGRATION_ID, ImportOptions::default()).await;
        if step.starts_with("AFTER") {
            assert_eq!(
                incomplete.results[0].message.as_deref(),
                Some(
                    "a project or session changed during the migration; nothing was changed, try again"
                )
            );
        }
        assert_eq!(
            incomplete.results[0].outcome,
            ImportOutcome::Failed,
            "{step}"
        );
        assert_eq!(
            rig.kernel.deps.mcp_servers.list().await.unwrap(),
            [] as [McpServerEntry; 0],
            "{step}"
        );
        let plugins = &rig.kernel.deps.plugins;
        assert!(plugins.get(PLUGIN).await.is_ok(), "{step}");
        assert_eq!(
            plugins.project_selection(project).await.unwrap(),
            project_before
        );
        assert_eq!(
            plugins
                .session_selection(session.id)
                .await
                .unwrap()
                .unwrap(),
            session_before
        );
        sqlite(&rig.kernel.deps.paths.db, "DROP TRIGGER omit_step;");
    }
    let retried = rig.apply(MIGRATION_ID, ImportOptions::default()).await;
    assert_eq!(retried.results[0].outcome, ImportOutcome::Imported);
    assert_eq!(rig.kernel.deps.mcp_servers.list().await.unwrap().len(), 1);
    assert!(rig.kernel.deps.plugins.get(PLUGIN).await.is_err());
    let after = rig
        .kernel
        .deps
        .plugins
        .project_selection(project)
        .await
        .unwrap();
    assert_eq!(after.generation, project_before.generation + 1);
    assert_eq!(after.selection.mcp_servers, ["search"]);
    assert_eq!(
        rig.apply(MIGRATION_ID, ImportOptions::default())
            .await
            .results[0]
            .outcome,
        ImportOutcome::AlreadyImported
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn migration_dry_run_leaves_catalog_selections_and_canopy_fixture_unchanged() {
    let rig = Rig::new().await;
    rig.stage(PLUGIN, SEARCH_ITEM, valid_stdio_wrapper()).await;
    let project = fleet_daemon::test_support::selection_project(&rig.kernel)
        .await
        .unwrap();
    rig.select_project(project, PLUGIN).await;
    let before = rig
        .kernel
        .deps
        .plugins
        .project_selection(project)
        .await
        .unwrap();
    let source_before = tree_snapshot(&rig.canopy);

    let report = rig
        .apply(
            MIGRATION_ID,
            ImportOptions {
                dry_run: true,
                ..ImportOptions::default()
            },
        )
        .await;
    assert_eq!(report.results[0].outcome, ImportOutcome::WouldImport);
    assert_eq!(
        rig.kernel.deps.mcp_servers.list().await.unwrap(),
        Vec::<McpServerEntry>::new()
    );
    assert!(rig.kernel.deps.plugins.get(PLUGIN).await.is_ok());
    assert_eq!(
        rig.kernel
            .deps
            .plugins
            .project_selection(project)
            .await
            .unwrap(),
        before
    );
    assert_eq!(tree_snapshot(&rig.canopy), source_before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn migration_uses_scanned_oauth_settings() {
    let rig = Rig::new().await;
    let plugin = "canopy-mcp-oauth-search";
    rig.stage(
        plugin,
        "mcp:oauth/default",
        json!({"mcpServers": {"oauth-search": {
            "type": "http", "url": "https://oauth.example.test/mcp",
            "headers": {
                "Authorization": "Bearer ${FLEET_MCP_OAUTH_TOKEN}",
                "X-Trace": "${FLEET_MCP_OAUTH_X_TRACE}"
            }
        }}}),
    )
    .await;
    let plan = rig.scan().await;
    let migration = item(&plan, "mcp_migration:canopy-mcp-oauth-search");
    assert_eq!(migration.state, ImportState::New);
    let imported = rig
        .apply(
            "mcp_migration:canopy-mcp-oauth-search",
            ImportOptions::default(),
        )
        .await;
    assert_eq!(imported.results[0].outcome, ImportOutcome::Imported);
    let entry = rig
        .kernel
        .deps
        .mcp_servers
        .get(&McpServerName::new("oauth-search").unwrap())
        .await
        .unwrap();
    assert_eq!(entry.status, McpServerStatus::NeedsSignIn);
    let McpAuth::OAuth {
        client_id,
        scopes,
        client_secret,
        ..
    } = &entry.config.auth
    else {
        panic!("OAuth settings from the scan were lost")
    };
    assert_eq!(client_id.as_deref(), Some("public-client-id"));
    assert_eq!(
        scopes.iter().map(String::as_str).collect::<Vec<_>>(),
        ["tools.read", "tools.write"]
    );
    assert_eq!(client_secret, &SecretSlot::Unset);
    let McpServerTransport::Http { headers, .. } = &entry.config.transport else {
        panic!("expected HTTP transport")
    };
    assert!(
        !headers
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("Authorization"))
    );
    assert_eq!(headers[0].0, "X-Trace");
    assert!(matches!(&headers[0].1, SecretSlot::Ref(_)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_oauth_source_is_unavailable_and_leaves_plugin_selections_unchanged() {
    let rig = Rig::new().await;
    let plugin = "canopy-mcp-oauth-search";
    rig.stage(
        plugin,
        "mcp:oauth/default",
        json!({"mcpServers": {"oauth-search": {
            "type": "http", "url": "https://oauth.example.test/mcp",
            "headers": {"Authorization": "Bearer ${FLEET_MCP_OAUTH_TOKEN}"}
        }}}),
    )
    .await;
    let project = fleet_daemon::test_support::selection_project(&rig.kernel)
        .await
        .unwrap();
    rig.select_project(project, plugin).await;
    let session = rig.create_session(plugin).await;
    let project_before = rig
        .kernel
        .deps
        .plugins
        .project_selection(project)
        .await
        .unwrap();
    let session_before = rig
        .kernel
        .deps
        .plugins
        .session_selection(session.id)
        .await
        .unwrap()
        .unwrap();
    std::fs::remove_file(rig.canopy.join("mcp-servers/server-oauth.json")).unwrap();
    let source_before = tree_snapshot(&rig.canopy);
    let missing = rig.scan().await;
    let unavailable = item(&missing, "mcp_migration:canopy-mcp-oauth-search");
    assert_eq!(unavailable.state, ImportState::Unavailable);
    assert!(
        unavailable
            .reason
            .as_deref()
            .unwrap()
            .contains("authentication is unknown")
    );
    let report = rig
        .apply(
            "mcp_migration:canopy-mcp-oauth-search",
            ImportOptions::default(),
        )
        .await;
    assert_eq!(report.results[0].outcome, ImportOutcome::Skipped);
    assert_eq!(
        rig.kernel
            .deps
            .plugins
            .project_selection(project)
            .await
            .unwrap(),
        project_before
    );
    assert_eq!(
        rig.kernel
            .deps
            .plugins
            .session_selection(session.id)
            .await
            .unwrap()
            .unwrap(),
        session_before
    );
    assert!(rig.kernel.deps.plugins.get(plugin).await.is_ok());
    assert_eq!(
        rig.kernel.deps.mcp_servers.list().await.unwrap(),
        Vec::<McpServerEntry>::new()
    );
    assert_eq!(tree_snapshot(&rig.canopy), source_before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn malformed_wrapper_placeholders_leave_plugin_selections_intact() {
    let rig = Rig::new().await;
    let search_plugin = "canopy-mcp-search";
    let oauth_plugin = "canopy-mcp-oauth";
    rig.stage(
        search_plugin,
        SEARCH_ITEM,
        json!({"mcpServers": {"search": {
            "command": "npx", "args": ["--token", "${FLEET_MCP_TOKEN}"]
        }}}),
    )
    .await;
    rig.stage(
        oauth_plugin,
        "mcp:oauth/default",
        json!({"mcpServers": {"oauth": {
            "type": "http", "url": "https://oauth.example.test/mcp",
            "headers": {"Authorization": "Basic ${FLEET_MCP_BASIC}"}
        }}}),
    )
    .await;
    let project = fleet_daemon::test_support::selection_project(&rig.kernel)
        .await
        .unwrap();
    let mut selected = PluginSelection {
        enabled: vec![search_plugin.into(), oauth_plugin.into()],
        ..PluginSelection::default()
    };
    selected.normalize();
    rig.kernel
        .deps
        .plugins
        .change_project_selection(project, SelectionChange::Replace(selected.clone()))
        .await
        .unwrap();
    let before = rig
        .kernel
        .deps
        .plugins
        .project_selection(project)
        .await
        .unwrap();
    let plan = rig.scan().await;
    let argument = item(&plan, "mcp_migration:canopy-mcp-search");
    let basic = item(&plan, "mcp_migration:canopy-mcp-oauth");
    assert_eq!(argument.state, ImportState::Unavailable);
    assert!(
        argument
            .reason
            .as_deref()
            .unwrap()
            .contains("command argument")
    );
    assert_eq!(basic.state, ImportState::Unavailable);
    assert!(basic.reason.as_deref().unwrap().contains("embedded"));
    assert_eq!(
        rig.apply("mcp_migration:canopy-mcp-search", ImportOptions::default())
            .await
            .results[0]
            .outcome,
        ImportOutcome::Skipped
    );
    assert_eq!(
        rig.kernel
            .deps
            .plugins
            .project_selection(project)
            .await
            .unwrap(),
        before
    );
    assert!(rig.kernel.deps.plugins.get(search_plugin).await.is_ok());
    assert!(rig.kernel.deps.plugins.get(oauth_plugin).await.is_ok());
    assert_eq!(
        rig.kernel.deps.mcp_servers.list().await.unwrap(),
        Vec::<McpServerEntry>::new()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foreign_wrapper_and_late_user_server_conflicts_are_skipped_without_replacement() {
    let foreign = Rig::new().await;
    foreign
        .stage(PLUGIN, SEARCH_ITEM, valid_stdio_wrapper())
        .await;
    foreign.add_foreign_plugin(PLUGIN).await;
    let plan = foreign.scan().await;
    assert_eq!(item(&plan, MIGRATION_ID).state, ImportState::Conflict);
    assert_eq!(
        foreign
            .apply(MIGRATION_ID, ImportOptions::default())
            .await
            .results[0]
            .outcome,
        ImportOutcome::Skipped
    );
    assert_eq!(
        foreign
            .kernel
            .deps
            .plugins
            .get(PLUGIN)
            .await
            .unwrap()
            .description
            .as_deref(),
        Some("made by hand")
    );
    assert_eq!(
        foreign.kernel.deps.mcp_servers.list().await.unwrap(),
        Vec::<McpServerEntry>::new()
    );

    let user_server = Rig::new().await;
    user_server
        .stage(PLUGIN, SEARCH_ITEM, valid_stdio_wrapper())
        .await;
    assert_eq!(
        item(&user_server.scan().await, MIGRATION_ID).state,
        ImportState::New
    );
    let original = user_server
        .kernel
        .deps
        .mcp_servers
        .put(search_server_config(), None)
        .await
        .unwrap();
    let skipped = user_server
        .apply(MIGRATION_ID, ImportOptions::default())
        .await;
    assert_eq!(skipped.results[0].outcome, ImportOutcome::Skipped);
    assert!(
        skipped.results[0]
            .message
            .as_deref()
            .unwrap_or_default()
            .contains("was not replaced")
    );
    assert_eq!(
        user_server
            .kernel
            .deps
            .mcp_servers
            .get(&McpServerName::new("search").unwrap())
            .await
            .unwrap(),
        original
    );
    assert!(user_server.kernel.deps.plugins.get(PLUGIN).await.is_ok());
}

fn sqlite(database: &Path, sql: &str) {
    Connection::open(database)
        .unwrap()
        .execute_batch(sql)
        .unwrap();
}
