//! Catalog changes are announced (`catalog_changed`, ARCHITECTURE section 4):
//! every request that changes the plugin catalog, a project's default
//! plugins, the endpoint profiles or Claude's setting sources, and a harness
//! reporting a new model list, publishes one invalidation per catalog it
//! changed (once the coalescing window has gone quiet), and only to
//! subscriptions that opted in. A request that changes nothing announces
//! nothing.

#![expect(
    clippy::unwrap_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use fleet_core::capabilities::ModelInfo;
use fleet_core::endpoint::{
    EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia,
};
use fleet_core::model::{HarnessKind, ProjectSource};
use fleet_core::plugins::{PluginPatch, PluginSelection, PluginSource};
use fleet_core::setting_sources::SettingSources;
use fleet_core::{Capabilities, EndpointId, ProjectId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths};
use fleet_harness::fake::FakeDriver;
use fleet_harness::{
    EventSink, HarnessDriver, HarnessError, HarnessSession, ListChanged, ModelsSaved, SessionSpec,
};
use fleet_proc::Supervisor;
use fleet_protocol::event::{Catalog, EventBody, SubscriptionFilter};
use fleet_protocol::request::RequestBody as R;
use futures::FutureExt as _;
use parking_lot::Mutex;
use tempfile::TempDir;

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../fleet-plugins/tests/fixtures/agent-plugins")
}

fn git(dir: &Path, args: &[&str]) {
    let status = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@example.com")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@example.com")
        .status()
        .unwrap();
    assert!(status.success(), "git {args:?}");
}

/// The fake harness, keeping the daemon's "a model list was learned"
/// callback so the test can play a harness that reports a new list.
#[derive(Default)]
struct Learning {
    inner: FakeDriver,
    saved: Mutex<Option<ModelsSaved>>,
    changed: Mutex<Option<ListChanged>>,
}

#[async_trait]
impl HarnessDriver for Learning {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Fake
    }

    fn capabilities(&self, agent: Option<&str>) -> Capabilities {
        self.inner.capabilities(agent)
    }

    async fn open(
        &self,
        spec: SessionSpec,
        sink: EventSink,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        self.inner.open(spec, sink).await
    }

    fn save_models_with(&self, saved: ModelsSaved) {
        *self.saved.lock() = Some(saved);
    }

    fn on_list_changed(&self, changed: ListChanged) {
        *self.changed.lock() = Some(changed);
    }
}

struct Rig {
    kernel: Arc<Kernel>,
    driver: Arc<Learning>,
    project: ProjectId,
    /// Opted in, everything.
    all: Subscription,
    /// Opted in, scoped to another project.
    elsewhere: Subscription,
    /// A filter from before the opt-in existed (what an older client sends).
    older: Subscription,
    _tmp: TempDir,
}

async fn rig() -> Rig {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let source = root.join("src");
    std::fs::create_dir_all(&source).unwrap();
    git(&source, &["init", "-q", "-b", "main"]);
    std::fs::write(source.join("README"), "hello\n").unwrap();
    git(&source, &["add", "."]);
    git(&source, &["commit", "-q", "-m", "initial"]);

    let driver = Arc::new(Learning::default());
    let kernel = fleet_daemon::test_support::open(
        Paths::new(root.join("fleet")),
        DaemonConfig {
            fetch_interval: Duration::from_hours(24),
            limits: Limits {
                catalog_quiet: QUIET,
                catalog_cap: QUIET,
                ..Limits::default()
            }
            .into(),
            ..DaemonConfig::default()
        },
        DriverRegistry::new().with(Arc::clone(&driver) as Arc<dyn HarnessDriver>),
        Supervisor::new(),
    )
    .await
    .unwrap();
    let project = kernel
        .projects
        .add(
            &RequestCtx::internal(),
            None,
            ProjectSource::Local { path: source },
            None,
        )
        .await
        .unwrap()
        .id;
    let bus = kernel.bus();
    let opted = |projects: Vec<ProjectId>| SubscriptionFilter {
        projects,
        include_catalogs: true,
        ..SubscriptionFilter::default()
    };
    let all = bus.subscribe(opted(Vec::new()), None).unwrap();
    let elsewhere = bus.subscribe(opted(vec![ProjectId::new()]), None).unwrap();
    let older: SubscriptionFilter = serde_json::from_str("{}").unwrap();
    let older = bus.subscribe(older, None).unwrap();
    Rig {
        kernel,
        driver,
        project,
        all,
        elsewhere,
        older,
        _tmp: tmp,
    }
}

/// The coalescing window the rig runs with: short, so each request's
/// announcement is out well before the next request.
const QUIET: Duration = Duration::from_millis(30);
/// How long to keep listening for an announcement that should not come: well
/// past the window, so a stray one is seen here and not blamed on the next
/// request.
const GRACE: Duration = Duration::from_millis(400);

/// The catalog changes a subscription holds right now.
fn catalogs(sub: &mut Subscription) -> Vec<Catalog> {
    let mut out = Vec::new();
    while let Some(Some(delivery)) = sub.next().now_or_never() {
        if let Delivery::Event(entry) = delivery
            && let EventBody::CatalogChanged(catalog) = &*entry.body
        {
            out.push(*catalog);
        }
    }
    out
}

/// Waits for `count` catalog changes on `sub` (they come one window after the
/// change), then for [`GRACE`] more, and returns everything that came.
async fn wait_catalogs(sub: &mut Subscription, count: usize) -> Vec<Catalog> {
    let mut out = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while out.len() < count && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
        out.extend(catalogs(sub));
    }
    tokio::time::sleep(GRACE).await;
    out.extend(catalogs(sub));
    out
}

impl Rig {
    async fn handle(&self, body: R) {
        self.kernel
            .handle(&RequestCtx::internal(), body)
            .await
            .unwrap_or_else(|e| panic!("request failed: {e}"));
    }

    /// Runs `body` and checks what each subscription was told: `want` for
    /// the unscoped one, the daemon-wide part of it for the one scoped to
    /// another project, nothing for the older client. A flush reaches every
    /// subscription at once, so once the first has it the others do.
    async fn expect(&mut self, body: R, want: &[Catalog]) {
        let what = body.method();
        self.handle(body).await;
        assert_eq!(
            wait_catalogs(&mut self.all, want.len()).await,
            want,
            "{what}"
        );
        let global: Vec<Catalog> = want
            .iter()
            .copied()
            .filter(|c| c.project().is_none())
            .collect();
        assert_eq!(catalogs(&mut self.elsewhere), global, "{what}, scoped");
        assert_eq!(catalogs(&mut self.older), [], "{what}, older client");
    }
}

fn path(name: &str) -> PluginSource {
    PluginSource::Path {
        path: fixtures().join("plugins").join(name),
        root: None,
    }
}

fn profile(id: EndpointId, url: &str) -> EndpointProfile {
    EndpointProfile {
        id,
        name: "proxy".into(),
        api: EndpointApi::Anthropic,
        base_url: url.into(),
        auth: EndpointAuth::None,
        headers: BTreeMap::default(),
        model_map: BTreeMap::default(),
        compat: EndpointCompat::default(),
        via: EndpointVia::Gateway,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn project_removal_checks_approvals_at_write_time() {
    use fleet_core::plugins::SelectionRecord;
    use fleet_daemon::ctx::{Caller, Evidence, SessionCaller};
    use fleet_store::forks::{CommitFence, CommitPause, CommitStage};
    use fleet_store::{SelectionScope, WriteCmd};

    let rig = rig().await;
    let kernel = &rig.kernel;
    let (id, force) = (rig.project, false);
    let mut ctx = RequestCtx::internal();
    ctx.caller = Caller::Session(SessionCaller {
        session: Some(fleet_core::SessionId::new()),
        harness: None,
        evidence: Evidence::Tree,
    });
    let mut record = SelectionRecord::default();
    let patch = crate::plugins::notes_patch(&"1".repeat(64), "declared");
    record.selection.apply(&patch);
    let store = &kernel.deps.store;
    let limit = Duration::from_secs(10);
    let fence = Arc::new(CommitFence::new(tokio::time::Instant::now() + limit));
    let (pause, (entered, release)) = CommitPause::new(CommitStage::BeforeClaim);
    fence.set_pause(pause);
    let approve = WriteCmd::PutPluginSelection {
        scope: SelectionScope::Project(id),
        record: record.clone(),
    };
    let remove = async {
        tokio::time::timeout(limit, entered).await.unwrap().unwrap();
        let queued = async {
            crate::wait::wait_for_within("project removal", limit, || async {
                (store.stats().queue_depth > 0).then_some(())
            })
            .await;
            release.send(()).unwrap();
        };
        tokio::join!(kernel.handle(&ctx, R::RemoveProject { id, force }), queued).0
    };
    let (saved, result) = tokio::join!(store.write_fork(approve, fence, None), remove);
    saved.unwrap();
    let denied = fleet_protocol::ErrorCode::Unauthorized;
    assert_eq!(result.unwrap_err().code, denied);
    let retry = kernel.handle(&ctx, R::RemoveProject { id, force }).await;
    assert_eq!(retry.unwrap_err().code, denied);
    let plugins = &kernel.deps.plugins;
    assert_eq!(plugins.project_selection(id).await.unwrap(), record);
    ctx.caller = Caller::Person;
    kernel
        .handle(&ctx, R::RemoveProject { id, force })
        .await
        .unwrap();
    let empty = SelectionRecord::default();
    assert_eq!(plugins.project_selection(id).await.unwrap(), empty);
}

async fn delete_project_before_write<T>(rig: &Rig, write: impl Future<Output = T>) -> T {
    use fleet_store::forks::{CommitFence, CommitPause, CommitStage};
    use fleet_store::{SelectionScope, WriteCmd};

    let store = &rig.kernel.deps.store;
    let limit = Duration::from_secs(10);
    let fence = Arc::new(CommitFence::new(tokio::time::Instant::now() + limit));
    let (pause, (entered, release)) = CommitPause::new(CommitStage::BeforeClaim);
    fence.set_pause(pause);
    let delete = store.write_fork(WriteCmd::DeleteProject(rig.project), fence, None);
    let update = async {
        tokio::time::timeout(limit, entered).await.unwrap().unwrap();
        let queued = async {
            crate::wait::wait_for_within("selection write", limit, || async {
                (store.stats().queue_depth > 0).then_some(())
            })
            .await;
            release.send(()).unwrap();
        };
        tokio::join!(write, queued).0
    };
    let (deleted, result) = tokio::join!(delete, update);
    deleted.unwrap();
    let scope = SelectionScope::Project(rig.project);
    assert_eq!(
        store
            .read(move |conn| fleet_store::plugins::selection(conn, scope))
            .await
            .unwrap(),
        None
    );
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unchanged_project_selection_requires_a_current_owner() {
    use fleet_core::plugins::{ExtensionChange, SelectionRecord};
    use fleet_daemon::plugins::SelectionChange;
    use fleet_store::WriteCmd;

    let rig = rig().await;
    let project = rig.project;
    let plugins = &rig.kernel.deps.plugins;
    let changes = [
        SelectionChange::Replace(PluginSelection::default()),
        SelectionChange::Patch(PluginPatch {
            extensions: vec![ExtensionChange::Disable { id: "notes".into() }],
            ..Default::default()
        }),
    ];
    for change in changes.clone() {
        let saved = plugins
            .change_project_selection(project, change)
            .await
            .unwrap();
        assert_eq!(saved, SelectionRecord::default());
    }
    rig.kernel
        .deps
        .store
        .write(WriteCmd::DeleteProject(project))
        .await
        .unwrap();
    for change in changes {
        let result = plugins.change_project_selection(project, change).await;
        assert_eq!(
            result.unwrap_err().code,
            fleet_protocol::ErrorCode::Conflict
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn project_selection_requires_a_current_owner() {
    use crate::plugins::{install_notes, notes_patch};
    use fleet_daemon::plugins::SelectionChange;

    for existing in [false, true] {
        let rig = rig().await;
        let project = rig.project;
        let source = TempDir::new().unwrap();
        let digest = install_notes(&rig.kernel, &source.path().join("notes")).await;
        let plugins = &rig.kernel.deps.plugins;
        let change = |mode| SelectionChange::Patch(notes_patch(&digest, mode));
        if existing {
            plugins
                .change_project_selection(project, change("declared"))
                .await
                .unwrap();
        }
        let write = plugins.change_project_selection(project, change("tools_only"));
        let result = delete_project_before_write(&rig, write).await;
        assert_eq!(
            result.unwrap_err().code,
            fleet_protocol::ErrorCode::Conflict
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_removal_skips_a_deleted_project_selection() {
    use fleet_core::mcp_servers::{McpAuth, McpServerConfig, McpServerSource, McpServerTransport};
    use fleet_daemon::plugins::SelectionChange;

    let rig = rig().await;
    let servers = &rig.kernel.deps.mcp_servers;
    let server = McpServerConfig {
        name: "docs".parse().unwrap(),
        description: None,
        transport: McpServerTransport::Http {
            url: "https://example.test/mcp".into(),
            headers: Vec::new(),
        },
        auth: McpAuth::None,
        source: McpServerSource::User,
    };
    let name = server.name.clone();
    servers.put(server, None).await.unwrap();
    let survivor = fleet_daemon::test_support::selection_project(&rig.kernel)
        .await
        .unwrap();
    let plugins = &rig.kernel.deps.plugins;
    for project in [rig.project, survivor] {
        let change = SelectionChange::Patch(PluginPatch {
            enable_mcp: vec!["docs".into()],
            ..PluginPatch::default()
        });
        plugins
            .change_project_selection(project, change)
            .await
            .unwrap();
    }
    delete_project_before_write(&rig, servers.remove(name))
        .await
        .unwrap();
    assert_eq!(servers.list().await.unwrap().len(), 0);
    let saved = plugins.project_selection(survivor).await.unwrap();
    assert_eq!(saved.selection.mcp_servers.len(), 0);
    assert_eq!(saved.generation, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn catalog_update_keeps_deleted_project_selection_absent() {
    use crate::plugins::{install_notes, notes_patch};
    use fleet_daemon::plugins::SelectionChange;
    use fleet_store::forks::{CommitFence, CommitPause, CommitStage};
    use fleet_store::{SelectionScope, WriteCmd};

    let rig = rig().await;
    let project = rig.project;
    let source = TempDir::new().unwrap();
    let dir = source.path().join("notes");
    let digest = install_notes(&rig.kernel, &dir).await;
    let plugins = &rig.kernel.deps.plugins;
    let change = SelectionChange::Patch(notes_patch(&digest, "declared"));
    plugins
        .change_project_selection(project, change)
        .await
        .unwrap();
    std::fs::write(dir.join("README"), "new root").unwrap();

    let store = &rig.kernel.deps.store;
    let limit = Duration::from_secs(10);
    let fence = Arc::new(CommitFence::new(tokio::time::Instant::now() + limit));
    let (pause, (entered, release)) = CommitPause::new(CommitStage::BeforeClaim);
    fence.set_pause(pause);
    let delete = store.write_fork(WriteCmd::DeleteProject(project), fence, None);
    let update = async {
        tokio::time::timeout(limit, entered).await.unwrap().unwrap();
        let queued = async {
            crate::wait::wait_for_within("catalog batch", limit, || async {
                (store.stats().queue_depth > 0).then_some(())
            })
            .await;
            release.send(()).unwrap();
        };
        let (updated, ()) = tokio::join!(plugins.update("notes"), queued);
        assert!(updated.unwrap().0.changed);
    };
    let (deleted, ()) = tokio::join!(delete, update);
    assert_eq!(deleted.unwrap().rows, 2);
    let scope = SelectionScope::Project(project);
    let saved = store
        .read(move |conn| fleet_store::plugins::selection(conn, scope))
        .await
        .unwrap();
    assert!(saved.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn consent_events() {
    use crate::plugins::{install_notes, notes_patch};
    use serde_json::json;

    let mut rig = rig().await;
    let project = rig.project;
    let mine = Catalog::ProjectPlugins { project };
    let source = TempDir::new().unwrap();
    let dir = source.path().join("notes");
    let digest = install_notes(&rig.kernel, &dir).await;
    assert_eq!(wait_catalogs(&mut rig.all, 1).await, [Catalog::Plugins]);
    let mut person = RequestCtx::internal();
    person.caller = fleet_daemon::ctx::Caller::Person;
    let patch = notes_patch(&digest, "declared");
    let kernel = &rig.kernel;
    let service = &kernel.deps.plugins;
    let mut project_patch = patch.clone();
    project_patch.enable.push("notes".into());
    let approve = R::UpdateProjectPlugins {
        project,
        patch: project_patch,
    };
    kernel.handle(&person, approve.clone()).await.unwrap();
    let initial = service.project_selection(project).await.unwrap();
    kernel.handle(&person, approve).await.unwrap();
    assert_eq!(wait_catalogs(&mut rig.all, 1).await, [mine]);
    let req = serde_json::from_value(json!({"harness":{"kind":"fake"},"cwd":dir})).unwrap();
    let session = kernel.sessions.create(&person, req).await.unwrap().id;
    let mut events = kernel
        .bus()
        .subscribe(SubscriptionFilter::default(), None)
        .unwrap();
    let enable = R::UpdateSessionPlugins { session, patch };
    kernel.handle(&person, enable.clone()).await.unwrap();
    kernel.handle(&person, enable).await.unwrap();
    std::fs::write(dir.join("README"), "new root").unwrap();
    rig.handle(R::UpdatePlugin {
        name: "notes".into(),
    })
    .await;
    let stale = service.project_selection(project).await.unwrap();
    assert_eq!(stale.generation, initial.generation + 1);
    assert_eq!(json!(stale.selection)["extensions"][0]["stale"], true);
    let changes = wait_catalogs(&mut rig.all, 2).await;
    assert_eq!(changes.len(), 2);
    assert!(changes.contains(&mine) && changes.contains(&Catalog::Plugins));
    rig.handle(R::RemovePlugin {
        delete_lists: false,
        name: "notes".into(),
    })
    .await;
    assert_eq!(
        service.project_selection(project).await.unwrap().generation,
        stale.generation + 1
    );
    let mut seen = Vec::new();
    while let Some(Some(delivery)) = events.next().now_or_never() {
        if let Delivery::Event(event) = delivery
            && let EventBody::SessionPlugins(info) = &*event.body
            && info.session == session
        {
            seen.push((info.generation, json!(info.selection)["extensions"].clone()));
        }
    }
    assert_eq!(seen.len(), 3);
    assert_eq!(seen[0].0, 1);
    assert_eq!(seen[1].0, 2);
    assert_eq!(seen[1].1[0]["stale"], true);
    assert_eq!(seen[2], (3, json!(null)));
    let removed = wait_catalogs(&mut rig.all, 2).await;
    assert_eq!(removed.len(), 2);
    assert!(removed.contains(&mine) && removed.contains(&Catalog::Plugins));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plugin_catalog_and_project_default_changes_are_announced_once_each() {
    let mut rig = rig().await;
    let project = rig.project;
    let mine = Catalog::ProjectPlugins { project };

    rig.expect(
        R::AddPlugin {
            source: path("ud-perf"),
        },
        &[Catalog::Plugins],
    )
    .await;
    rig.expect(
        R::UpdatePlugin {
            name: "ud-perf".into(),
        },
        &[Catalog::Plugins],
    )
    .await;
    // Three plugins in one request: one announcement.
    rig.expect(
        R::AddMarketplace {
            source: PluginSource::Path {
                path: fixtures(),
                root: None,
            },
            only: Vec::new(),
        },
        &[Catalog::Plugins],
    )
    .await;

    // A project's defaults, replaced then patched; the same again is quiet.
    let selection = PluginSelection {
        extensions: Vec::new(),
        mcp_servers: Vec::new(),
        enabled: vec!["ud-perf".into()],
        disabled_skills: Vec::new(),
    };
    rig.expect(
        R::SetProjectPlugins {
            mcp_servers: None,
            project,
            selection: selection.clone(),
        },
        &[mine],
    )
    .await;
    rig.expect(
        R::SetProjectPlugins {
            mcp_servers: None,
            project,
            selection,
        },
        &[],
    )
    .await;
    let enable = |name: &str| PluginPatch {
        enable: vec![name.into()],
        ..PluginPatch::default()
    };
    rig.expect(
        R::UpdateProjectPlugins {
            project,
            patch: enable("ud-canopy-data"),
        },
        &[mine],
    )
    .await;
    rig.expect(
        R::UpdateProjectPlugins {
            project,
            patch: enable("ud-canopy-data"),
        },
        &[],
    )
    .await;

    // Removing a plugin the project's defaults enable changes both.
    rig.expect(
        R::RemovePlugin {
            delete_lists: false,
            name: "ud-perf".into(),
        },
        &[mine, Catalog::Plugins],
    )
    .await;
    // One no project uses changes the catalog only.
    rig.expect(
        R::RemovePlugin {
            delete_lists: false,
            name: "ud-internal-mcps".into(),
        },
        &[Catalog::Plugins],
    )
    .await;

    // Reads announce nothing.
    for read in [
        R::ListPlugins,
        R::ListPluginUsage,
        R::GetProjectPlugins { project },
        R::PreviewMarketplace {
            source: PluginSource::Path {
                path: fixtures(),
                root: None,
            },
        },
    ] {
        rig.expect(read, &[]).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn endpoint_and_setting_source_changes_are_announced() {
    let mut rig = rig().await;
    let id = EndpointId::new();
    // Endpoint changes also invalidate the learned harness catalogs.
    let changed = [Catalog::Endpoints, Catalog::Harnesses];
    rig.expect(
        R::PutEndpoint {
            profile: profile(id, "http://127.0.0.1:1"),
        },
        &changed,
    )
    .await;
    rig.expect(
        R::PutEndpoint {
            profile: profile(id, "http://127.0.0.1:2"),
        },
        &changed,
    )
    .await;
    // Saving the same profile again changes nothing.
    rig.expect(
        R::PutEndpoint {
            profile: profile(id, "http://127.0.0.1:2"),
        },
        &[],
    )
    .await;
    // A test changes nothing stored.
    rig.expect(R::TestEndpoint { id }, &[]).await;
    rig.expect(R::ListEndpoints, &[]).await;
    rig.expect(R::RemoveEndpoint { id }, &changed).await;

    let user: SettingSources = "user".parse().unwrap();
    rig.expect(
        R::SetClaudeSettingSources {
            sources: Some(user),
        },
        &[Catalog::ClaudeSettingSources],
    )
    .await;
    rig.expect(
        R::SetClaudeSettingSources {
            sources: Some(user),
        },
        &[],
    )
    .await;
    rig.expect(R::GetClaudeSettingSources, &[]).await;
    rig.expect(
        R::SetClaudeSettingSources { sources: None },
        &[Catalog::ClaudeSettingSources],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_limits_change_is_announced_and_a_refused_or_idle_one_is_not() {
    use fleet_protocol::LimitChange;
    let change = |key: &str, value: Option<u64>| R::SetLimits {
        changes: vec![LimitChange {
            key: key.into(),
            value,
        }],
    };
    let mut rig = rig().await;
    rig.expect(change("max_tree_concurrency", Some(32)), &[Catalog::Limits])
        .await;
    // The same value again stores nothing new.
    rig.expect(change("max_tree_concurrency", Some(32)), &[])
        .await;
    rig.expect(R::GetLimits, &[]).await;
    // A refusal changes nothing, so it announces nothing.
    let refused = rig
        .kernel
        .handle(
            &RequestCtx::internal(),
            change("max_tree_concurrency", Some(1025)),
        )
        .await;
    assert!(refused.is_err());
    assert_eq!(wait_catalogs(&mut rig.all, 0).await, []);
    rig.expect(change("max_tree_concurrency", None), &[Catalog::Limits])
        .await;
    // Forgetting a value that is not stored changes nothing either.
    rig.expect(change("max_tree_concurrency", None), &[]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_model_list_a_harness_learned_is_announced() {
    let mut rig = rig().await;
    let saved = rig
        .driver
        .saved
        .lock()
        .clone()
        .expect("the daemon registers its callback at boot");
    let model = ModelInfo::new("fake-large", "Fake large");
    // What a harness does from whatever task learned the list.
    tokio::task::spawn_blocking(move || saved(None, &[model]))
        .await
        .unwrap();
    assert_eq!(wait_catalogs(&mut rig.all, 1).await, [Catalog::Harnesses]);
    assert_eq!(catalogs(&mut rig.elsewhere), [Catalog::Harnesses]);
    assert_eq!(catalogs(&mut rig.older), []);
    rig.expect(R::ListHarnesses, &[]).await;

    // Any other change to what `list_harnesses` answers (an ACP agent's
    // learned capabilities, Codex's refreshed models), through the generic
    // hook; a burst of them is one announcement.
    let changed = rig
        .driver
        .changed
        .lock()
        .clone()
        .expect("the daemon registers its list-changed callback at boot");
    std::thread::spawn(move || {
        for _ in 0..20 {
            changed();
        }
    })
    .join()
    .unwrap();
    assert_eq!(wait_catalogs(&mut rig.all, 1).await, [Catalog::Harnesses]);
}
